"""Reserve and publish exact authority changes outside the owning SQL transaction."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid5

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.engine import Row
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    AppendReceipt,
    AuthorityChangeCapsule,
    AuthorityChangePlan,
    ClientProfile,
    IntentRequest,
    JournalClient,
    MembershipObservationPlan,
    authority_change_entity,
    authority_change_transaction_id,
    authority_completion_hash,
    canonical,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    quota_attempts,
    quota_change_id,
    require_storage_quota,
)
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

Topic = Literal["membership_observations", "policy", "limits"]
MAX_RELAYS = 4096
RELAY_BYTES = 16384
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 512 KiB is held.
MIN_RECLAIM_RELAYS = 32
_CAPSULE = TypeAdapter(AuthorityChangeCapsule)


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    digest: str


@dataclass(frozen=True)
class PreparedAuthorityChange:
    """Pin the source plan to a signed intent before the owning SQL change."""

    plan: AuthorityChangePlan
    intent: AppendReceipt
    profile: _Profile


@dataclass(frozen=True)
class AuthorityRelay:
    """Keep the actual typed completion and immutable custody receipts."""

    capsule: AuthorityChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _topic(plan: AuthorityChangePlan) -> Topic:
    if isinstance(plan, MembershipObservationPlan):
        return "membership_observations"
    return plan.slot


def observation_quota_owner(plan: MembershipObservationPlan) -> UUID:
    """Identify a redeliverable event or the retained live observation sequence."""
    if plan.observationKind in {"event", "event_conflict"}:
        return UUID(plan.changeId)
    return uuid5(UUID(plan.agentId), f"membership-observation:{plan.sequence}")


def _quota_owner(plan: AuthorityChangePlan) -> UUID:
    if isinstance(plan, MembershipObservationPlan):
        return observation_quota_owner(plan)
    from mycelial.services.recovery_first_bound import record_id

    kind: Literal["safety_result", "command_result"] = (
        "safety_result" if plan.after.state == "revoked" else "command_result"
    )
    return record_id(kind, plan.agentId, [plan.actorPrincipalId, plan.commandId])


def require_authority_quota_owner(
    store: ControlStore, connection: Connection, operation: UUID
) -> None:
    """Keep missing proof pending when the source already records a storage gap."""
    instance = UUID(store.settings.instance_id)
    if connection.execute(
        text("""
            SELECT EXISTS(SELECT FROM control.recovery_accounting_gaps
                WHERE family='storage_usage' AND subject=:instance)
                AND NOT EXISTS(SELECT FROM control.recovery_accounting_changes
                    WHERE change_id=ANY(CAST(:ids AS uuid[])))
        """),
        {
            "instance": instance,
            "ids": quota_attempts(quota_change_id(operation, instance, "storage", instance)),
        },
    ).scalar_one():
        raise ServiceFault("journal_capture_pending")


def _transaction(profile: ClientProfile, plan: AuthorityChangePlan) -> str:
    return authority_change_transaction_id(
        profile.authorityRef,
        profile.streamId,
        profile.identity_epoch,
        profile.serviceId,
        profile.keyId,
        plan.changeId,
    )


def _check_receipt(
    profile: ClientProfile, capsule: AuthorityChangePlan, receipt: AppendReceipt, phase: str
) -> None:
    verify_append_receipt(profile, receipt)
    if (
        receipt.phase != phase
        or receipt.transactionId != _transaction(profile, capsule)
        or receipt.bindingSha256 != capsule.transition_binding()
        or (phase == "commit" and receipt.completionSha256 != authority_completion_hash(capsule))
    ):
        raise ServiceFault("journal_capture_pending")


class AuthorityCapture:
    """Enforce the independently registered agent producer after first enrollment."""

    def __init__(self, store: ControlStore) -> None:
        """Use the same configured authority and SQL role as the owning adapter."""
        self.store = store
        self.engine = store.pools.control

    @staticmethod
    def lock(connection: Connection) -> None:
        """Take the same lock as owning authority mutations and dependent guards."""
        require_schema(connection, runtime=True)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def enabled(self, connection: Connection) -> bool:
        """Preserve legacy operation until this family enrolls or has a gap."""
        if self.store.settings.kind != "agent":
            return False
        if self.store.settings.recovery_authority_journal_profile is not None:
            return True
        return bool(
            connection.execute(
                text("""
            SELECT EXISTS(SELECT 1 FROM control.recovery_authority_enrollment)
                OR EXISTS(SELECT 1 FROM control.membership_observations
                    WHERE recovery_gap OR recovery_hold)
                OR EXISTS(SELECT 1 FROM control.activation_slots WHERE recovery_gap)
            """)
            ).scalar_one()
        )

    def _profile(self, connection: Connection, *, enroll: bool = False) -> _Profile:
        path = self.store.settings.recovery_authority_journal_profile
        if path is None:
            raise ServiceFault("journal_profile_required")
        try:
            value = ClientProfile.model_validate(protected_json(Path(path), 65536))
        except OSError, ValueError, TypeError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        actual = connection.execute(
            text("""
            SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user
                FROM control.instance WHERE singleton
            """)
        ).one()
        if (
            tuple(actual[:4])
            != (
                "agent",
                self.store.settings.instance_id,
                self.store.settings.owner_id,
                self.store.settings.network_id,
            )
            or (value.authorityRef.kind, value.authorityRef.id) != tuple(actual[:2])
            or value.custodianUid == os.getuid()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        fingerprint = hashlib.sha256(canonical(value)).hexdigest()
        expected = (fingerprint, actual[4], os.getuid())
        if enroll:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_authority_enrollment
                        (profile_sha256,database_role,source_uid)
                    VALUES (:profile,:role,:uid) ON CONFLICT DO NOTHING
                    """),
                dict(zip(("profile", "role", "uid"), expected, strict=True)),
            )
        retained = connection.execute(
            text("""
            SELECT profile_sha256,database_role,source_uid
                FROM control.recovery_authority_enrollment WHERE singleton
            """)
        ).one_or_none()
        if retained is None or tuple(retained) != expected:
            raise ServiceFault("journal_identity_mismatch", 403)
        return _Profile(Path(path), value, fingerprint)

    def enroll(self, connection: Connection) -> None:
        """Pin the protected profile under the authenticated owning storage lock."""
        self._profile(connection, enroll=True)

    def reserve(
        self, plan: AuthorityChangePlan, *, deadline: float | None = None
    ) -> PreparedAuthorityChange:
        """Reserve terminal capacity and bind immutable control facts before mutation."""
        with self.engine.begin() as connection:
            profile = self._profile(connection)
        with JournalClient(profile.path, deadline=deadline) as client:
            intent = client.reserve_intent(
                IntentRequest(
                    transactionId=_transaction(profile.value, plan),
                    bindingSha256=plan.transition_binding(),
                    scopes=["revocation"],
                    entities=[authority_change_entity(plan)],
                )
            )
        _check_receipt(profile.value, plan, intent, "intent")
        return PreparedAuthorityChange(plan, intent, profile)

    def save(
        self,
        connection: Connection,
        prepared: PreparedAuthorityChange,
        capsule: AuthorityChangeCapsule,
    ) -> None:
        """Write the charged, bounded relay in the owning state transaction."""
        current = self._profile(connection)
        if (
            current != prepared.profile
            or capsule.intentHash != prepared.intent.recordHash
            or capsule.model_dump(exclude={"intentHash", "recordedAt", "eventReceiptSha256"})
            != prepared.plan.model_dump()
        ):
            raise ServiceFault("journal_conflict", 409)
        _check_receipt(current.value, capsule, prepared.intent, "intent")
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_authority_outbox")
            ).scalar_one()
            >= MAX_RELAYS
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        restrictive = (
            capsule.after.blocked
            if isinstance(capsule, MembershipObservationPlan)
            else capsule.after.state == "revoked"
        )
        bind_quota_owner(connection, UUID(capsule.changeId), prepared.intent.bindingSha256)
        charge(connection, RELAY_BYTES, 0, safety=restrictive, admission=False)
        connection.execute(
            text("""
                INSERT INTO control.recovery_authority_outbox
                    (change_id,topic,subject,sequence,profile_sha256,mutation_xid,
                     capsule,intent_receipt)
                VALUES (:change,:topic,:subject,:sequence,:profile,pg_current_xact_id()::text,
                    CAST(:capsule AS jsonb),CAST(:intent AS jsonb))
                """),
            {
                "change": UUID(capsule.changeId),
                "topic": _topic(capsule),
                "subject": UUID(capsule.agentId),
                "sequence": capsule.sequence,
                "profile": current.digest,
                "capsule": capsule.model_dump_json(),
                "intent": prepared.intent.model_dump_json(),
            },
        )

    @staticmethod
    def _relay(profile: _Profile, row: Row[Any]) -> AuthorityRelay:
        try:
            capsule = _CAPSULE.validate_python(row.capsule)
            intent = AppendReceipt.model_validate(row.intent_receipt)
            terminal = (
                AppendReceipt.model_validate(row.terminal_receipt)
                if row.terminal_receipt is not None
                else None
            )
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("journal_capture_pending") from None
        if (str(row.change_id), row.topic, str(row.subject), row.sequence, row.profile_sha256) != (
            capsule.changeId,
            _topic(capsule),
            capsule.agentId,
            capsule.sequence,
            profile.digest,
        ) or capsule.intentHash != intent.recordHash:
            raise ServiceFault("journal_capture_pending")
        _check_receipt(profile.value, capsule, intent, "intent")
        if terminal is not None:
            _check_receipt(profile.value, capsule, terminal, "commit")
            if terminal.sequence <= intent.sequence:
                raise ServiceFault("journal_capture_pending")
        return AuthorityRelay(capsule, intent, terminal)

    def find(self, connection: Connection, change_id: UUID) -> AuthorityRelay | None:
        """Read an exact retained change, including a committed but unpublished one."""
        row = connection.execute(
            text("SELECT * FROM control.recovery_authority_outbox WHERE change_id=:change"),
            {"change": change_id},
        ).one_or_none()
        return None if row is None else self._relay(self._profile(connection), row)

    def require_current(
        self, connection: Connection, topic: Topic, subject: UUID, sequence: int
    ) -> AuthorityRelay | None:
        """Deny fresh authority during a gap or unpublished change for this entity."""
        params = {"topic": topic, "subject": subject, "sequence": sequence}
        if topic == "membership_observations":
            statement = (
                "SELECT recovery_sequence,recovery_gap OR recovery_hold AS recovery_gap "
                "FROM control.membership_observations "
                "WHERE agent_id=:subject"
            )
        else:
            statement = (
                "SELECT recovery_sequence,recovery_gap FROM control.activation_slots "
                "WHERE slot=:topic"
            )
        owner = connection.execute(text(statement), params).one_or_none()
        if owner is not None and (owner.recovery_gap or owner.recovery_sequence != sequence):
            raise ServiceFault("journal_capture_pending")
        rows = connection.execute(
            text("""
                SELECT * FROM control.recovery_authority_outbox
                    WHERE topic=:topic AND subject=:subject AND
                    (sequence>=:sequence OR terminal_receipt IS NULL)
                    ORDER BY sequence DESC LIMIT 2
                """),
            params,
        ).all()
        if sequence == 0 and not rows:
            # Existing authority needs no retrospective intent. A restored
            # baseline and completeness still require independent reconciliation.
            return None
        if len(rows) != 1 or rows[0].sequence != sequence:
            raise ServiceFault("journal_capture_pending")
        relay = self._relay(self._profile(connection), rows[0])
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        operation = _quota_owner(relay.capsule)
        require_authority_quota_owner(self.store, connection, operation)
        require_storage_quota(self.store, connection, operation)
        return relay

    def publish(self, change_id: UUID, *, deadline: float | None = None) -> AuthorityRelay:
        """Publish one actual source commit, with exact restart and lost reply recovery."""
        with self.engine.begin() as connection:
            self.lock(connection)
            relay = self.find(connection, change_id)
            if relay is None:
                raise ServiceFault("journal_capture_pending")
            operation = _quota_owner(relay.capsule)
            require_authority_quota_owner(self.store, connection, operation)
            profile = self._profile(connection)
        publish_storage_quota(self.store, operation, deadline=deadline)
        if relay.terminal is not None:
            return relay
        with JournalClient(profile.path, deadline=deadline) as client:
            terminal = client.commit_intent(relay.intent, relay.capsule)
        _check_receipt(profile.value, relay.capsule, terminal, "commit")
        with self.engine.begin() as connection:
            self.lock(connection)
            if self._profile(connection) != profile:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text("""
                    UPDATE control.recovery_authority_outbox
                        SET terminal_receipt=CAST(:receipt AS jsonb)
                        WHERE change_id=:change AND terminal_receipt IS NULL
                    """),
                {"change": change_id, "receipt": terminal.model_dump_json()},
            )
            current = self.find(connection, change_id)
            if current is None:
                # Another publisher stored this terminal first, a later change
                # replaced it, and a reclaim deleted it. Custody just confirmed it.
                return AuthorityRelay(relay.capsule, relay.intent, terminal)
            if current.terminal != terminal:
                raise ServiceFault("journal_capture_pending")
            return current

    def publish_pending(self) -> None:
        """Retry a bounded number of commits independently of new business mutations."""
        try:
            with self.engine.begin() as connection:
                self.lock(connection)
                # Live queries have no caller that can redeliver the original
                # observation. Keep an interrupted local hold explicit when its
                # original attempt can no longer produce exact owning SQL. The row
                # takes each higher floor of the hold, so a planned stop can close
                # the gap without losing a denial that the agent already learned.
                connection.execute(
                    text("""
                    UPDATE control.membership_observations o SET blocked=true,recovery_gap=true,
                        revision=n.revision,state=n.state,conflict_revision=n.conflict,
                        reason_code=CASE WHEN n.conflict>=n.revision THEN 'membership_conflict'
                            WHEN n.state='approved' THEN 'authority_unavailable'
                            ELSE 'membership_'||n.state END,
                        recovery_hold=false,recovery_hold_revision=NULL,recovery_hold_state=NULL,
                        recovery_hold_conflict=NULL,recovery_hold_expires_at=NULL
                    FROM (
                        SELECT agent_id,greatest(revision,recovery_hold_revision) AS revision,
                            CASE WHEN 'removed' IN (state,recovery_hold_state) THEN 'removed'
                                WHEN recovery_hold_revision>revision THEN recovery_hold_state
                                ELSE state END AS state,
                            greatest(conflict_revision,recovery_hold_conflict,
                                CASE WHEN recovery_hold_revision=revision
                                    AND recovery_hold_state<>state THEN revision END) AS conflict
                            FROM control.membership_observations
                            WHERE recovery_hold AND (recovery_gap
                                OR recovery_hold_expires_at<=clock_timestamp())
                            ORDER BY recovery_hold_expires_at,agent_id LIMIT 32
                    ) n WHERE o.agent_id=n.agent_id
                    """)
                )
                changes = (
                    connection.execute(
                        text("""
                    SELECT change_id FROM control.recovery_authority_outbox
                        WHERE terminal_receipt IS NULL ORDER BY sequence,change_id LIMIT 4
                    """)
                    )
                    .scalars()
                    .all()
                )
            for change_id in changes:
                self.publish(change_id)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None


class AuthorityRelays:
    """Offer superseded authority relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "authority"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._capture = AuthorityCapture(store)

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays that give authority and that a later one replaced.

        A relay that takes authority away always stays. The owning row must have
        moved on without a gap or a hold. The sequence belongs to one subject, so
        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if self._capture.store.settings.recovery_authority_journal_profile is None:
            return RelayPage(Path(), (), None)
        if (
            connection.execute(
                text("SELECT 1 FROM control.recovery_authority_enrollment")
            ).scalar_one_or_none()
            is None
        ):
            return RelayPage(Path(), (), None)
        profile = self._capture._profile(connection)
        rows = connection.execute(
            text("""
                SELECT c.* FROM control.recovery_authority_outbox c
                WHERE c.terminal_receipt IS NOT NULL
                    AND c.capsule#>'{after,blocked}' IS DISTINCT FROM 'true'::jsonb
                    AND c.capsule#>>'{after,state}' IN ('active','approved')
                    AND EXISTS(SELECT FROM control.recovery_authority_outbox n
                        WHERE n.topic=c.topic AND n.subject=c.subject
                            AND n.sequence>c.sequence AND n.terminal_receipt IS NOT NULL)
                    AND NOT EXISTS(SELECT FROM control.recovery_authority_outbox p
                        WHERE p.topic=c.topic AND p.subject=c.subject
                            AND p.sequence<c.sequence AND p.terminal_receipt IS NULL)
                    AND CASE WHEN c.topic='membership_observations' THEN EXISTS(
                        SELECT FROM control.membership_observations o
                        WHERE o.agent_id=c.subject AND o.recovery_sequence>c.sequence
                            AND NOT o.recovery_gap AND NOT o.recovery_hold)
                    ELSE EXISTS(SELECT FROM control.activation_slots o
                        WHERE o.slot=c.topic AND o.recovery_sequence>c.sequence
                            AND NOT o.recovery_gap) END
                ORDER BY c.topic,c.subject,c.sequence OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            relay = self._capture._relay(profile, row)
            if relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    row.change_id, place, relay.intent.transactionId, relay.terminal, RELAY_BYTES
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
