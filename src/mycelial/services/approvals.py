"""Serialize owner grants, revocation and exact single-use dispatch consumption.

Only installed runtime code can propose an approval from a fresh require-approval
policy path. The HTTP API exposes review and owner commands, not proposal creation
or consumption. Bindings contain safe references/digests; raw action data remains
in the owning action's payload storage. Every caller holds the shared authority
lock, and no operation here performs external I/O.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.approvals import validate_approval, validate_binding
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.pagination import PageQuery
from mycelial.services.policy import PolicySnapshot, PolicyStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

APPROVAL_CONTROL_BYTES = 8192
APPROVAL_RECORD_BYTES = 7168


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _digest(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


class ApprovalStore:
    """Bind exact intent to one owner grant; a retained record is never a credential."""

    def __init__(self, store: ControlStore) -> None:
        """Use only this instance's stored owner relationships and current policy."""
        self.store = store
        self.policy = PolicyStore(store)
        self.agent = UUID(store.settings.instance_id)
        self.base = f"/v1/owner/agents/{self.agent}/approvals"

    def _lock(self, connection: Connection) -> None:
        require_schema(connection, runtime=True)
        self.store.check_clock(connection)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def _load(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.approvals WHERE approval_id=:id"), {"id": identifier}
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        record = validate_approval(dict(row["record"]))
        if (
            record["binding"]["agentId"] != str(self.agent)
            or record["binding"]["ownerId"] != self.store.settings.owner_id
            or _digest(record["binding"]) != row["binding_sha256"]
        ):
            raise ServiceFault("approval_unavailable")
        return {**dict(row), "record": record}

    def _save(self, connection: Connection, row: dict[str, Any]) -> None:
        record = validate_approval(row["record"])
        encoded = rfc8785.dumps(record)
        if len(encoded) > APPROVAL_RECORD_BYTES:
            raise ServiceFault("payload_too_large", 413)
        # Lifecycle growth uses the record's original fixed reservation, including
        # expiry/revocation/consumption while ordinary admission is unavailable.
        connection.execute(
            text(
                "UPDATE control.approvals SET record=CAST(:record AS jsonb),"
                "consumed_claim_id=:claim WHERE approval_id=:id"
            ),
            {
                "record": encoded.decode(),
                "claim": row["consumed_claim_id"],
                "id": row["approval_id"],
            },
        )

    def _current_epoch(self, connection: Connection, row: dict[str, Any]) -> bool:
        current = connection.execute(
            text(
                "SELECT a.record FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot='policy'"
            )
        ).scalar_one_or_none()
        return bool(
            current is not None
            and current["state"] == "active"
            and current["activationId"] == str(row["policy_activation_id"])
            and current["revision"] == row["policy_revision"]
            and current["definitionRef"] == row["record"]["binding"]["policyRef"]
        )

    def _advance(self, connection: Connection, row: dict[str, Any]) -> None:
        """Expire/revoke unconsumed authority lazily; spent records remain terminal."""
        record = row["record"]
        if record["state"] not in {"pending", "granted"}:
            return
        now = datetime.now(UTC)
        expires = datetime.fromisoformat(
            record.get("expiresAt", record["binding"]["authorityEndsAt"])
        )
        if now >= expires:
            record.update(
                state="expired", expiresAt=_timestamp(expires), reasonCode="authority_expired"
            )
        elif not self._current_epoch(connection, row):
            record.update(state="revoked", revokedAt=_timestamp(now), reasonCode="policy_changed")
        else:
            return
        record.update(revision=record["revision"] + 1, updatedAt=_timestamp(now))
        self._save(connection, row)

    def _require_publication(self, connection: Connection) -> None:
        """Fence both the grant's policy revision and its current limits."""
        self.policy.require_publication(connection, "policy")
        self.policy.require_publication(connection, "limits")

    def propose(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        snapshot: PolicySnapshot,
    ) -> None:
        """Record an installed runtime proposal, never infer a grant from policy or a model."""
        self._lock(connection)
        binding = validate_binding(binding)
        current, _ = self.policy.current(connection, "policy")
        if (
            snapshot.decision.effect != "require_approval"
            or binding["operationKind"] not in self.policy.registry.operations
            or snapshot.sha256 != binding["policyRef"]["sha256"]
            or current["activationId"] != str(snapshot.activation_id)
            or current["revision"] != snapshot.revision
            or current["definitionRef"] != binding["policyRef"]
            or binding["agentId"] != str(self.agent)
            or binding["ownerId"] != self.store.settings.owner_id
            or datetime.now(UTC) >= datetime.fromisoformat(binding["authorityEndsAt"])
        ):
            raise ServiceFault("approval_path_unavailable", 403)
        now = _timestamp(datetime.now(UTC))
        record: dict[str, Any] = {
            "approvalId": str(identifier),
            "binding": binding,
            "state": "pending",
            "revision": 1,
            "createdAt": now,
            "updatedAt": now,
        }
        validate_approval(record)
        if len(rfc8785.dumps(record)) > APPROVAL_RECORD_BYTES:
            raise ServiceFault("payload_too_large", 413)
        charge(connection, APPROVAL_CONTROL_BYTES, 0)
        connection.execute(
            text(
                "INSERT INTO control.approvals(approval_id,action_id,binding_sha256,"
                "policy_activation_id,policy_revision,record) VALUES "
                "(:id,:action,:sha,:activation,:revision,CAST(:record AS jsonb))"
            ),
            {
                "id": identifier,
                "action": UUID(binding["actionId"]),
                "sha": _digest(binding),
                "activation": snapshot.activation_id,
                "revision": snapshot.revision,
                "record": rfc8785.dumps(record).decode(),
            },
        )

    def inspect(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        """Read current approval state for an installed authority within its transaction.

        This is not a transport entry point. The owning adapter supplies its own
        stored approval reference after establishing caller/context authority.
        A returned record is not permission to dispatch or consume it.
        """
        self._lock(connection)
        row = self._load(connection, identifier)
        self._advance(connection, row)
        return dict(row["record"])

    def read(self, identity: AuthenticatedIdentity, identifier: UUID) -> dict[str, Any]:
        """Review only this owner's exact immutable binding and current lifecycle."""
        try:
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                self.store.authorize(
                    connection, identity.principal_id, "owner:records:read", identity.receiver_id
                )
                self.store.assert_identity_current(connection, identity)
                row = self._load(connection, identifier)
                self._advance(connection, row)
                return dict(row["record"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def approvals(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """List bounded owner-private records; cursors convey no approval authority."""
        try:
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                self.store.authorize(
                    connection, identity.principal_id, "owner:records:read", identity.receiver_id
                )
                self.store.assert_identity_current(connection, identity)
                after = query.after(
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    f"approvals:{self.agent}",
                )
                ids = list(
                    connection.execute(
                        text(
                            "SELECT approval_id FROM control.approvals WHERE approval_id>:after "
                            "ORDER BY approval_id LIMIT :limit"
                        ),
                        {"after": after, "limit": query.page.limit + 1},
                    ).scalars()
                )
                items = []
                for identifier in ids[: query.page.limit]:
                    row = self._load(connection, identifier)
                    self._advance(connection, row)
                    items.append(row["record"])
                result: dict[str, Any] = {"items": items}
                if len(ids) > query.page.limit:
                    result["nextCursor"] = query.cursor(
                        ids[query.page.limit - 1],
                        identity.principal_id,
                        UUID(self.store.settings.network_id),
                        f"approvals:{self.agent}",
                    )
                return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def change(
        self, identity: AuthenticatedIdentity, identifier: UUID, content: bytes
    ) -> dict[str, Any]:
        """Record explicit owner grant/revocation without launching or resuming an action."""
        command = decode_body(content)
        validate_record("ApprovalCommand", command)
        if type(command["expectedRevision"]) is not int or (
            command["command"] != "grant" and "expiresAt" in command
        ):
            raise ServiceFault("invalid_request", 400)
        retained: dict[str, Any] = {}

        def revision(connection: Connection) -> int:
            retained.update(self._load(connection, identifier))
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            record = retained["record"]
            now = datetime.now(UTC)
            until = datetime.fromisoformat(
                record.get("expiresAt", record["binding"]["authorityEndsAt"])
            )
            if record["state"] not in {"pending", "granted"} or now >= until:
                raise ServiceFault("conflict", 409)
            if command["command"] == "grant":
                if record["state"] != "pending" or not self._current_epoch(connection, retained):
                    raise ServiceFault("conflict", 409)
                self.policy.current(
                    connection, "policy"
                )  # Missing/substituted bodies cannot grant.
                limits = self.policy.limits(connection)
                expiry = min(until, now + timedelta(seconds=limits["approvalSeconds"]))
                if "expiresAt" in command:
                    expiry = min(expiry, datetime.fromisoformat(command["expiresAt"]))
                if now >= expiry:
                    raise ServiceFault("invalid_request", 400)
                record.update(
                    state="granted",
                    grantedAt=_timestamp(now),
                    expiresAt=_timestamp(expiry),
                    grantedByPrincipalId=str(identity.principal_id),
                )
            else:
                record.update(
                    state="revoked", revokedAt=_timestamp(now), reasonCode="owner_revoked"
                )
            record.update(revision=record["revision"] + 1, updatedAt=_timestamp(now))
            self._save(connection, retained)
            return dict(record)

        return CommandLedger(self.store, safety=command["command"] == "revoke").execute(
            identity,
            CommandTarget(
                "POST",
                f"{self.base}/{identifier}/commands",
                "owner:approval:manage",
                self.agent,
                {"approvalId": identifier},
            ),
            content,
            lock_revision=revision,
            mutate=mutate,
        )

    def ready(self, connection: Connection, identifier: UUID, binding: dict[str, Any]) -> bool:
        """Keep pending proposals pending; terminal or mismatched authority cannot dispatch."""
        self._lock(connection)
        row = self._load(connection, identifier)
        self._advance(connection, row)
        if row["record"]["binding"] != binding:
            raise ServiceFault("approval_unavailable", 403)
        if row["record"]["state"] == "pending":
            return False
        if row["record"]["state"] != "granted":
            raise ServiceFault("approval_unavailable", 403)
        self._require_publication(connection)
        return True

    def consume(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        claim: UUID,
        *,
        approval_seconds: int,
    ) -> datetime:
        """Consume exactly once in the same transaction as the durable action/dispatch claim."""
        self._lock(connection)
        row = self._load(connection, identifier)
        record = row["record"]
        if (
            record["state"] != "granted"
            or record["binding"] != binding
            or not self._current_epoch(connection, row)
        ):
            raise ServiceFault("approval_unavailable", 403)
        expiry = self._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        self._require_publication(connection)
        checked_at = datetime.now(UTC)
        if checked_at >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        now = _timestamp(checked_at)
        record.update(
            state="consumed",
            consumedAt=now,
            actionIntentId=binding["actionId"],
            revision=record["revision"] + 1,
            updatedAt=now,
        )
        row["consumed_claim_id"] = claim
        self._save(connection, row)
        return expiry

    def assert_consumed(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        claim: UUID,
        *,
        approval_seconds: int,
    ) -> datetime:
        """Recheck spent exact authority before I/O without making it available again."""
        self._lock(connection)
        row = self._load(connection, identifier)
        record = row["record"]
        if (
            record["state"] != "consumed"
            or row["consumed_claim_id"] != claim
            or record["binding"] != binding
            or not self._current_epoch(connection, row)
        ):
            raise ServiceFault("approval_unavailable", 403)
        expiry = self._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        self._require_publication(connection)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        return expiry

    @staticmethod
    def _effective_expiry(record: dict[str, Any], approval_seconds: int) -> datetime:
        """Tighten from the original grant instant; changed limits never refresh age."""
        return min(
            datetime.fromisoformat(record["expiresAt"]),
            datetime.fromisoformat(record["grantedAt"]) + timedelta(seconds=approval_seconds),
        )
