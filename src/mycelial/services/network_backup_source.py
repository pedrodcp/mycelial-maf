"""Obtain fresh original-owner permission for network configuration backups.

Only the operator's read-only exporter and separately protected claim-only service
profile are used. Metadata connections are closed before every token/HTTP request;
no runtime database credential or network publisher key is accepted or forwarded.
"""

from __future__ import annotations

import base64
import hashlib
import ssl
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import ServiceTokenClient
from mycelial.identity._wire import load_object
from mycelial.identity.models import VerifiedTrust
from mycelial.services.agent_configuration import load_token_client
from mycelial.services.backup_intents import BackupApprovalRequired, BackupIntent
from mycelial.services.configuration_claim_client import ConfigurationClaimClient
from mycelial.services.database import SCHEMA_REVISION, create_pool
from mycelial.services.membership_publisher import load_publisher_profile
from mycelial.services.settings import DatabaseSettings, ServiceFault
from mycelial.services.transport import issued_token_trust

MAX_COPIES = 65536
_CANDIDATES = (
    "body_id,agent_id,name,version,sha256,source_owner_id,recipient_principal_id,"
    "publisher_principal_id,source_collected_at,source_original_delete_by,"
    "collected_at,original_delete_by,effective_delete_by,delete_by"
)


@dataclass(frozen=True)
class _CopyPermission:
    """Bind one body/action pair to unchanged receiver and source clocks."""

    metadata: dict[str, Any]
    action: UUID
    origin: str
    claim: dict[str, Any]
    trust: VerifiedTrust
    delete_by: datetime


class NetworkBackupSource:
    """Keep a single export's exact per-body decisions outside runtime credentials."""

    def __init__(
        self,
        exporter: DatabaseSettings,
        *,
        profile_file: Path,
        intent: BackupIntent | None = None,
        recovery_journal_profile: Path | None = None,
    ) -> None:
        """Load independent operator-selected credentials, never archive-selected paths."""
        self.exporter = DatabaseSettings.model_validate(exporter.model_dump())
        self.recovery_journal_profile = recovery_journal_profile
        if not profile_file.is_absolute():
            raise ServiceFault("invalid_publisher_configuration")
        self.profile = load_publisher_profile(profile_file)
        self._profile_file = profile_file.resolve()
        self.tls = ssl.create_default_context(cafile=self.profile.ca_file)
        # Profile metadata is public configuration. Private key reads are
        # deferred until readonly metadata proves this is the narrow, separate
        # backup principal, so a primary/runtime profile is rejected first.
        self.session: ServiceTokenClient | None = None
        self._copies: dict[str, _CopyPermission] = {}
        self._planned_candidates: list[dict[str, Any]] = []
        self._identity: dict[str, Any] | None = None
        self._prepared = False
        self._closed = False
        self._deadline = 0.0
        self._local_seconds = 0
        self.intent = (
            BackupIntent.model_validate(intent.model_dump()) if intent is not None else None
        )

    @property
    def profile_file(self) -> Path:
        """Identify the protected operator selection without reopening private keys."""
        return self._profile_file

    def __enter__(self) -> NetworkBackupSource:
        """Use explicit lifetime ownership without opening a persistent DB connection."""
        if self._closed:
            raise ServiceFault("backup_network_configuration_unavailable")
        return self

    def close(self) -> None:
        """Release token transport and prevent reuse as another archive's copy grant."""
        if not self._closed:
            if self.session is not None:
                self.session.close()
            self._closed = True

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Do not retain credentials after this operator attempt ends."""
        self.close()

    def _live(self) -> None:
        if self._closed or time.monotonic() >= self._deadline:
            raise ServiceFault("backup_network_configuration_unavailable")

    def _state(self, connection: Connection, *, allow_expired: bool = False) -> dict[str, Any]:
        """Require an exact narrow identity distinct from network administration/publication."""
        header = (
            connection.execute(
                text(
                    "SELECT instance_id,kind,network_id,configuration_seconds,schema_revision "
                    "FROM backup.snapshot_header"
                )
            )
            .mappings()
            .one()
        )
        if (
            header["schema_revision"] != SCHEMA_REVISION
            or header["kind"] != "network"
            or str(header["instance_id"]) != str(self.profile.network_id)
            or str(header["network_id"]) != str(self.profile.network_id)
        ):
            raise ServiceFault("backup_network_identity_mismatch")
        seconds = header["configuration_seconds"]
        if seconds is None:
            if not allow_expired:
                raise ServiceFault("configuration_retention_unconfigured")
        elif type(seconds) is not int or seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        elif self._local_seconds < seconds and not allow_expired:
            raise ServiceFault("configuration_policy_sync_required")
        principal = (
            connection.execute(
                text(
                    "SELECT p.principal_id,p.issuer,p.subject,p.client_id,p.scopes,p.enabled,"
                    "p.kind,p.owner_id,p.agent_id,p.network_id FROM backup.principals p "
                    "CROSS JOIN backup.network_authority a WHERE p.principal_id=:principal "
                    "AND p.principal_id<>a.service_id AND p.principal_id<>a.administrator_id"
                ),
                {"principal": self.profile.principal_id},
            )
            .mappings()
            .one_or_none()
        )
        if (
            principal is None
            or not principal["enabled"]
            or principal["kind"] != "network_service"
            or principal["owner_id"] is not None
            or principal["agent_id"] is not None
            or principal["scopes"] != ["network:configuration:claim"]
            or principal["issuer"] != self.profile.issuer
            or principal["client_id"] != self.profile.client_id
            or str(principal["network_id"]) != str(self.profile.network_id)
        ):
            raise ServiceFault("backup_network_identity_mismatch")
        identity = {
            key: principal[key] for key in ("principal_id", "issuer", "subject", "client_id")
        }
        if self.intent is not None and (
            self.intent.networkId != str(self.profile.network_id)
            or self.intent.principalId != str(identity["principal_id"])
            or self.intent.issuer != identity["issuer"]
            or self.intent.subject != identity["subject"]
            or self.intent.clientId != identity["client_id"]
        ):
            raise ServiceFault("backup_network_identity_mismatch")
        if self._identity is not None and identity != self._identity:
            raise ServiceFault("backup_network_identity_mismatch")
        return identity

    def _origin(
        self, connection: Connection, candidate: dict[str, Any], *, cleanup: bool = False
    ) -> str:
        row = (
            connection.execute(
                text(
                    "SELECT r.control_origin,m.owner_id,m.state FROM backup.membership_receivers r "
                    "JOIN backup.memberships m USING(agent_id) WHERE r.agent_id=:agent"
                ),
                {"agent": candidate["agent_id"]},
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or (not cleanup and row["state"] != "approved")
            or row["owner_id"] != candidate["source_owner_id"]
        ):
            raise ServiceFault("backup_network_authority_unavailable")
        return str(row["control_origin"])

    def _read(
        self,
        *,
        candidate: dict[str, Any] | None = None,
        trust: VerifiedTrust | None = None,
        token_subject: str | None = None,
        cleanup: bool = False,
        retained: bool = False,
        allow_expired: bool = False,
    ) -> tuple[dict[str, Any], list[dict[str, Any]], str | None]:
        """Dispose the metadata engine before returning to any HTTP operation."""
        self._live()
        engine = create_pool(self.exporter, 1, control=False)
        try:
            with engine.connect() as connection:
                with connection.begin():
                    connection.execute(text("SET TRANSACTION READ ONLY"))
                    role = connection.execute(
                        text(
                            "SELECT NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole "
                            "AND NOT r.rolreplication AND NOT r.rolbypassrls AND NOT r.rolinherit "
                            "AND NOT EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid) "
                            "AND NOT has_database_privilege(current_user,current_database(),"
                            "'CREATE,TEMPORARY') "
                            "AND NOT EXISTS(SELECT 1 FROM pg_namespace n WHERE "
                            "n.nspname IN ('control','payload','public','backup') "
                            "AND has_schema_privilege(current_user,n.oid,'CREATE')) "
                            "AND NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n "
                            "ON n.oid=c.relnamespace WHERE n.nspname IN ('control','payload') "
                            "AND c.relkind IN ('r','p','v','m','f') AND "
                            "(has_any_column_privilege(current_user,c.oid,'SELECT') OR "
                            "has_table_privilege(current_user,c.oid,"
                            "'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'))) "
                            "FROM pg_roles r WHERE r.rolname=current_user"
                        )
                    ).scalar_one()
                    if role is not True:
                        raise ServiceFault("backup_exporter_overprivileged")
                    identity = self._state(connection, allow_expired=allow_expired)
                    if token_subject is not None and token_subject != identity["subject"]:
                        raise ServiceFault("backup_network_identity_mismatch")
                    if trust is not None:
                        if self.session is None:
                            raise ServiceFault("backup_network_identity_mismatch")
                        revoked = connection.execute(
                            text(
                                "SELECT 1 FROM backup.identity_revocations WHERE issuer=:issuer "
                                "AND ((kind='issuer' AND reference=:kid) OR "
                                "(kind='client' AND reference=:client) OR "
                                "(kind='proof' AND reference=:proof) OR "
                                "(kind='client_key' AND reference=:assertion)) LIMIT 1"
                            ),
                            {
                                "issuer": trust.issuer,
                                "kid": trust.issuer_kid,
                                "client": trust.client_id,
                                "proof": trust.proof_thumbprint,
                                "assertion": self.session.assertion_key.thumbprint(),
                            },
                        ).scalar_one_or_none()
                        if revoked is not None:
                            raise ServiceFault("identity_revoked", 401)
                    origin = (
                        self._origin(connection, candidate, cleanup=cleanup)
                        if candidate is not None
                        else None
                    )
                    rows = (
                        []
                        if candidate is not None
                        else self._retained(connection)
                        if retained
                        else self._candidates(connection)
                    )
                    if not allow_expired:
                        from mycelial.services.backup_retention_capture import (
                            require_export_capture,
                        )

                        for retained_copy in [candidate] if candidate is not None else rows:
                            require_export_capture(
                                connection,
                                self.recovery_journal_profile,
                                "network_configuration",
                                UUID(str(retained_copy["body_id"])),
                            )
                    return identity, rows, origin
        except SQLAlchemyError:
            raise ServiceFault("backup_network_configuration_unavailable") from None
        finally:
            engine.dispose()

    def _candidates(self, connection: Connection) -> list[dict[str, Any]]:
        # The projection is a private literal catalogue, never caller-selected SQL.
        rows = connection.execution_options(yield_per=64).execute(
            text(f"SELECT {_CANDIDATES} FROM backup.network_configuration_bodies ORDER BY body_id")  # noqa: S608
        )
        try:
            values: list[dict[str, Any]] = []
            for row in rows.mappings():
                self._live()
                if len(values) >= MAX_COPIES:
                    raise ServiceFault("backup_export_limit")
                values.append(dict(row))
            return values
        finally:
            rows.close()

    def _retained(self, connection: Connection) -> list[dict[str, Any]]:
        """Read deletion metadata even after the body itself has been removed."""
        rows = connection.execution_options(yield_per=64).execute(
            text(
                "SELECT r.body_id,r.agent_id,r.name,r.version,r.sha256,r.source_owner_id,"
                "r.recipient_principal_id,r.publisher_principal_id,r.source_collected_at,"
                "r.source_original_delete_by,r.collected_at,r.original_delete_by,"
                "r.effective_delete_by,h.configuration_seconds,"
                "EXISTS(SELECT 1 FROM backup.retention_quarantine q WHERE "
                "q.kind='network_configuration' AND q.record_key=r.body_id::text) "
                "AS quarantined FROM backup.network_configuration_retention r "
                "CROSS JOIN backup.snapshot_header h ORDER BY r.body_id"
            )
        )
        try:
            result: list[dict[str, Any]] = []
            for row in rows.mappings():
                self._live()
                if len(result) >= MAX_COPIES:
                    raise ServiceFault("backup_configuration_limit")
                result.append(dict(row))
            return result
        finally:
            rows.close()

    def _claim(
        self, candidate: dict[str, Any], action: UUID, *, allow_pending: bool = False
    ) -> tuple[dict[str, Any], VerifiedTrust, str]:
        session = self.session
        if session is None:
            raise ServiceFault("backup_network_identity_mismatch")
        if self.intent is None:
            raise ServiceFault("backup_intent_unavailable")
        now = datetime.now(UTC)
        if candidate["delete_by"] <= now:
            raise ServiceFault("backup_expired", 410)
        if candidate["source_collected_at"] > now or candidate["collected_at"] > now:
            raise ServiceFault("backup_network_configuration_unavailable")
        _, _, origin = self._read(candidate=candidate)
        if origin is None:
            raise ServiceFault("backup_network_authority_unavailable")
        issued: list[VerifiedTrust] = []

        def before_send(token: str) -> None:
            # Token metadata only adds denials; the source API authenticates its
            # signature and DPoP binding. The protected issuer chooses trust.
            trust = issued_token_trust(
                token,
                self.profile.issuer,
                self.profile.client_id,
                session.proof_key.thumbprint(),
            )
            try:
                payload = token.split(".")[1]
                claims = load_object(
                    base64.b64decode(
                        payload + "=" * (-len(payload) % 4), altchars=b"-_", validate=True
                    )
                )
                subject = claims["sub"]
                if not isinstance(subject, str):
                    raise ValueError
            except ValueError, TypeError, KeyError, UnicodeError, IndexError:
                raise ServiceFault("backup_network_identity_mismatch") from None
            _, _, current_origin = self._read(
                candidate=candidate, trust=trust, token_subject=subject
            )
            if current_origin != origin:
                raise ServiceFault("backup_network_authority_unavailable")
            issued.append(trust)

        client = ConfigurationClaimClient(
            origin,
            UUID(str(candidate["agent_id"])),
            session,
            tls=self.tls,
            on_token=before_send,
        )
        try:
            result = client.claim(
                {
                    "actionId": str(action),
                    "operation": "configuration.backup",
                    "backupId": self.intent.backupId,
                    "networkId": str(self.profile.network_id),
                    "configurationRef": {
                        key: candidate[key] for key in ("name", "version", "sha256")
                    },
                },
                deadline=min(self._deadline, time.monotonic() + 10),
            )
        finally:
            client.close()
        if (
            not issued
            or result["recipientPrincipalId"] != str(self.profile.principal_id)
            or result["originalOwnerId"] != str(candidate["source_owner_id"])
            or result["state"] not in ({"claimed", "pending"} if allow_pending else {"claimed"})
            or datetime.fromisoformat(result["originalCollectedAt"])
            != candidate["source_collected_at"]
            or datetime.fromisoformat(result["originalDeleteBy"])
            != candidate["source_original_delete_by"]
        ):
            raise ServiceFault("backup_network_permission_unavailable")
        _, _, current_origin = self._read(candidate=candidate, trust=issued[-1])
        if current_origin != origin:
            raise ServiceFault("backup_network_authority_unavailable")
        return result, issued[-1], origin

    def plan(self, *, configuration_seconds: int) -> BackupIntent:
        """Plan/resume safe archive identity before any key read or remote request.

        Jobs must durably save the returned compact intent before prepare. Only
        immutable pins enter its digest; effective deadlines remain live floors
        and can legitimately decrease while an approval is pending.
        """
        if self._prepared or self._closed:
            raise ServiceFault("backup_intent_unavailable")
        if type(configuration_seconds) is not int or configuration_seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        self._deadline, self._local_seconds = time.monotonic() + 300, configuration_seconds
        identity, candidates, _ = self._read()
        self._identity = identity
        digest = hashlib.sha256(b"[")
        original_until = datetime.now(UTC) + timedelta(days=7)
        for index, row in enumerate(candidates):
            self._read(candidate=row)
            immutable = {
                key: value.isoformat()
                if isinstance(value, datetime)
                else str(value)
                if isinstance(value, UUID)
                else value
                for key, value in row.items()
                if key not in {"effective_delete_by", "delete_by"}
            }
            if index:
                digest.update(b",")
            digest.update(rfc8785.dumps(immutable))
            original_until = min(
                original_until, row["original_delete_by"], row["source_original_delete_by"]
            )
        digest.update(b"]")
        pins = dict(
            networkId=str(self.profile.network_id),
            principalId=str(identity["principal_id"]),
            issuer=identity["issuer"],
            subject=identity["subject"],
            clientId=identity["client_id"],
            metadataSha256=digest.hexdigest(),
        )
        now = datetime.now(UTC)
        if self.intent is None:
            if original_until <= now:
                raise ServiceFault("backup_expired", 410)
            self.intent = BackupIntent(
                backupId=str(uuid4()),
                createdAt=now.isoformat(),
                expiresAt=original_until.isoformat(),
                **pins,
            )
        elif any(getattr(self.intent, key) != value for key, value in pins.items()) or (
            not datetime.fromisoformat(self.intent.createdAt)
            <= now
            < datetime.fromisoformat(self.intent.expiresAt)
        ):
            raise ServiceFault("backup_intent_stale", 409)
        self._planned_candidates = candidates
        return self.intent

    def validate_intent_identity(self, *, configuration_seconds: int) -> None:
        """Check recovery's pinned recipient without requiring an extant body or new grant."""
        if self.intent is None or self._closed:
            raise ServiceFault("backup_intent_unavailable")
        if type(configuration_seconds) is not int or configuration_seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        self._deadline, self._local_seconds = time.monotonic() + 300, configuration_seconds
        self._read(retained=True)

    def prepare(self, *, configuration_seconds: int, deadline: float) -> None:
        """Obtain one unique action per body before any body-containing SELECT."""
        if self._prepared or self._closed:
            raise ServiceFault("backup_network_configuration_unavailable")
        if type(configuration_seconds) is not int or configuration_seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        intent = self.plan(configuration_seconds=configuration_seconds)
        self._deadline, self._local_seconds = deadline, configuration_seconds
        candidates = self._planned_candidates
        if self.session is None:
            self.session = load_token_client(
                self.profile.client_id,
                self.profile.token_endpoint,
                self.profile.assertion_key_file,
                self.profile.proof_key_file,
                self.tls,
            )
        pending = 0
        for candidate in candidates:
            action = intent.action_id(UUID(str(candidate["body_id"])))
            result, trust, origin = self._claim(candidate, action, allow_pending=True)
            if result["state"] == "pending":
                pending += 1
                continue
            bound = min(candidate["delete_by"], datetime.fromisoformat(result["deleteBy"]))
            if bound <= datetime.now(UTC):
                raise ServiceFault("backup_expired", 410)
            self._copies[str(candidate["body_id"])] = _CopyPermission(
                candidate, action, origin, result, trust, bound
            )
        if pending:
            raise BackupApprovalRequired(intent, pending)
        self._prepared = True

    def _match(self, candidate: dict[str, Any]) -> _CopyPermission:
        self._live()
        proof = self._copies.get(str(candidate["body_id"]))
        if proof is None or any(candidate[key] != value for key, value in proof.metadata.items()):
            raise ServiceFault("backup_network_configuration_changed")
        return proof

    def assert_snapshot(self, connection: Connection) -> None:
        """Match the complete safe metadata set before selecting any body bytes."""
        if not self._prepared:
            raise ServiceFault("backup_network_configuration_unavailable")
        self._state(connection)
        candidates = self._candidates(connection)
        if {str(row["body_id"]) for row in candidates} != set(self._copies):
            raise ServiceFault("backup_network_configuration_changed")
        for candidate in candidates:
            proof = self._match(candidate)
            if self._origin(connection, candidate) != proof.origin:
                raise ServiceFault("backup_network_authority_unavailable")

    def binding(self, candidate: dict[str, Any]) -> dict[str, Any]:
        """Return only safe source and receiver clocks for the already authorized body."""
        stored = self._copies.get(str(candidate["body_id"]))
        if stored is None:
            raise ServiceFault("backup_network_configuration_changed")
        metadata = {key: candidate[key] for key in stored.metadata}
        proof = self._match(metadata)
        return {
            "authorityRef": {"kind": "agent", "id": str(candidate["agent_id"])},
            "originalOwnerId": str(candidate["source_owner_id"]),
            "firstCollectedAt": candidate["collected_at"],
            "receiverOriginalDeleteBy": candidate["original_delete_by"],
            "originalCollectedAt": candidate["source_collected_at"],
            "originalDeleteBy": candidate["source_original_delete_by"],
            "deleteBy": proof.delete_by,
        }

    def assert_publishable(self, *, archive_deadline: datetime) -> None:
        """Recheck the same claims and current body set after the RR connection closes."""
        _, candidates, _ = self._read()
        if {str(row["body_id"]) for row in candidates} != set(self._copies):
            raise ServiceFault("backup_network_configuration_changed")
        for candidate in candidates:
            proof = self._match(candidate)
            result, _, origin = self._claim(candidate, proof.action)
            if origin != proof.origin or result["claimId"] != proof.claim["claimId"]:
                raise ServiceFault("backup_network_authority_unavailable")
            bound = min(
                proof.delete_by, candidate["delete_by"], datetime.fromisoformat(result["deleteBy"])
            )
            if bound <= datetime.now(UTC):
                raise ServiceFault("backup_expired", 410)
            if bound < archive_deadline:
                raise ServiceFault("backup_configuration_changed")

    def _retention_bound(
        self,
        row: dict[str, Any],
        binding: dict[str, Any],
        now: datetime,
        *,
        allow_expired: bool = False,
    ) -> datetime:
        """Match immutable copy pins and apply the current receiver's finite ceiling."""
        seconds = row["configuration_seconds"]
        if seconds is None:
            if not allow_expired:
                raise ServiceFault("backup_configuration_unavailable")
        elif type(seconds) is not int or seconds < 1:
            raise ServiceFault("backup_configuration_unavailable")
        elif self._local_seconds < seconds and not allow_expired:
            raise ServiceFault("configuration_policy_sync_required")
        if (
            binding["kind"] != "capability"
            or binding["authorityRef"] != {"kind": "agent", "id": str(row["agent_id"])}
            or str(row["source_owner_id"]) != binding["originalOwnerId"]
            or row["recipient_principal_id"] is None
            or row["publisher_principal_id"] is None
            or any(row[key] != binding[key] for key in ("name", "version", "sha256"))
            or any(
                row[column] != datetime.fromisoformat(binding[field])
                for column, field in (
                    ("source_collected_at", "originalCollectedAt"),
                    ("source_original_delete_by", "originalDeleteBy"),
                    ("collected_at", "firstCollectedAt"),
                    ("original_delete_by", "receiverOriginalDeleteBy"),
                )
            )
            or not isinstance(row["effective_delete_by"], datetime)
        ):
            raise ServiceFault("backup_configuration_unavailable")
        known_bounds = [
            row["source_original_delete_by"],
            row["original_delete_by"],
            row["effective_delete_by"],
            datetime.fromisoformat(binding["deleteBy"]),
        ]
        if seconds is not None:
            known_bounds.append(row["collected_at"] + timedelta(seconds=seconds))
        # Missing current policy adds no invented local-profile ceiling. The
        # persisted receiver/source floors and archive ceiling still apply.
        bound: datetime = min(known_bounds)
        if bound <= now and not allow_expired:
            raise ServiceFault("backup_expired", 410)
        if row["quarantined"]:
            raise ServiceFault("backup_configuration_unavailable")
        return bound

    def _source_retention(
        self, row: dict[str, Any], origin: str, *, allow_expired: bool = False
    ) -> dict[str, Any]:
        """Authenticate a cleanup-only request without acquiring another copy grant."""
        session = self.session
        if session is None:
            raise ServiceFault("backup_network_identity_mismatch")
        issued: list[VerifiedTrust] = []

        def before_send(token: str) -> None:
            trust = issued_token_trust(
                token, self.profile.issuer, self.profile.client_id, session.proof_key.thumbprint()
            )
            try:
                payload = token.split(".")[1]
                claims = load_object(
                    base64.b64decode(
                        payload + "=" * (-len(payload) % 4), altchars=b"-_", validate=True
                    )
                )
                subject = claims["sub"]
                if not isinstance(subject, str):
                    raise ValueError
            except ValueError, TypeError, KeyError, UnicodeError, IndexError:
                raise ServiceFault("backup_network_identity_mismatch") from None
            _, _, current = self._read(
                candidate=row,
                trust=trust,
                token_subject=subject,
                cleanup=True,
                allow_expired=allow_expired,
            )
            if current != origin:
                raise ServiceFault("backup_network_authority_unavailable")
            issued.append(trust)

        client = ConfigurationClaimClient(
            origin, UUID(str(row["agent_id"])), session, tls=self.tls, on_token=before_send
        )
        try:
            result = client.retention(
                {
                    "networkId": str(self.profile.network_id),
                    "configurationRef": {key: row[key] for key in ("name", "version", "sha256")},
                },
                deadline=min(self._deadline, time.monotonic() + 10),
            )
        finally:
            client.close()
        if not issued:
            raise ServiceFault("backup_network_identity_mismatch")
        _, _, current = self._read(
            candidate=row, trust=issued[-1], cleanup=True, allow_expired=allow_expired
        )
        if current != origin:
            raise ServiceFault("backup_network_authority_unavailable")
        return result

    def retention_deadline(
        self,
        bindings: list[dict[str, Any]],
        *,
        configuration_seconds: int,
        created: datetime,
        expires: datetime,
        now: datetime,
        allow_expired: bool = False,
    ) -> datetime:
        """Apply authenticated current source/receiver floors without copying any body.

        Cleanup remains possible after payload erasure or membership suspension.
        The immutable owner and operator-pinned origin still have to match. Every
        metadata connection closes before HTTP, and receiver floors are reread
        after the source responses so a concurrent local restriction cannot hide.
        Maintenance may authenticate an expired deadline for erasure; it still
        requires every immutable pin, current identity/origin and known source
        state. Ordinary verification retains the default expiry denial.
        """
        if self._prepared or self._closed:
            raise ServiceFault("backup_network_configuration_unavailable")
        if type(configuration_seconds) is not int or configuration_seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        if type(allow_expired) is not bool:
            raise ServiceFault("invalid_backup_configuration", 400)
        if created > now or not bindings or len(bindings) > MAX_COPIES:
            raise ServiceFault("invalid_backup_bindings", 400)
        if expires <= now and not allow_expired:
            raise ServiceFault("backup_expired", 410)
        self._local_seconds, self._deadline = configuration_seconds, time.monotonic() + 300
        wanted = {value["bodyId"]: value for value in bindings}
        if len(wanted) != len(bindings):
            raise ServiceFault("invalid_backup_bindings", 400)
        identity, rows, _ = self._read(retained=True, allow_expired=allow_expired)
        self._identity = identity
        selected = {str(row["body_id"]): row for row in rows if str(row["body_id"]) in wanted}
        if set(selected) != set(wanted):
            raise ServiceFault("backup_configuration_unavailable")
        origins: dict[str, str] = {}
        for identifier, row in selected.items():
            expires = min(
                expires,
                self._retention_bound(row, wanted[identifier], now, allow_expired=allow_expired),
            )
            _, _, origin = self._read(candidate=row, cleanup=True, allow_expired=allow_expired)
            if origin is None:
                raise ServiceFault("backup_network_authority_unavailable")
            origins[identifier] = origin
        if self.session is None:
            self.session = load_token_client(
                self.profile.client_id,
                self.profile.token_endpoint,
                self.profile.assertion_key_file,
                self.profile.proof_key_file,
                self.tls,
            )
        for identifier, row in selected.items():
            result = self._source_retention(row, origins[identifier], allow_expired=allow_expired)
            if (
                result["originalOwnerId"] != str(row["source_owner_id"])
                or result["recipientPrincipalId"] != str(self.profile.principal_id)
                or result["originalCollectedAt"] is None
                or result["originalDeleteBy"] is None
                or result["deleteBy"] is None
                or datetime.fromisoformat(result["originalCollectedAt"])
                != row["source_collected_at"]
                or datetime.fromisoformat(result["originalDeleteBy"])
                != row["source_original_delete_by"]
            ):
                raise ServiceFault("backup_configuration_unavailable")
            source_bound = datetime.fromisoformat(result["deleteBy"])
            observed_now = max(now, datetime.now(UTC))
            # Unconfigured/unsynchronised policy prevents using content, but
            # does not erase an authenticated persisted deletion floor. Only
            # maintenance may authenticate that floor for archive erasure.
            allowed_states = {"active", "expired"}
            if allow_expired:
                allowed_states.update({"unconfigured", "policy_sync_required"})
            if result["state"] not in allowed_states or (
                result["state"] == "expired" and source_bound > observed_now
            ):
                raise ServiceFault("backup_configuration_unavailable")
            if source_bound <= observed_now and not allow_expired:
                raise ServiceFault("backup_expired", 410)
            expires = min(expires, source_bound)
        _, current, _ = self._read(retained=True, allow_expired=allow_expired)
        refreshed = {str(row["body_id"]): row for row in current if str(row["body_id"]) in wanted}
        if set(refreshed) != set(wanted):
            raise ServiceFault("backup_configuration_unavailable")
        for identifier, row in refreshed.items():
            expires = min(
                expires,
                self._retention_bound(
                    row,
                    wanted[identifier],
                    max(now, datetime.now(UTC)),
                    allow_expired=allow_expired,
                ),
            )
            _, _, origin = self._read(candidate=row, cleanup=True, allow_expired=allow_expired)
            if origin != origins[identifier]:
                raise ServiceFault("backup_network_authority_unavailable")
        return expires
