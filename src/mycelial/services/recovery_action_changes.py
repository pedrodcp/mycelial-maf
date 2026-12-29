"""Bind action lifecycle changes to independent intent and terminal evidence."""

from __future__ import annotations

import hashlib
import os
import time
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_action_change_base import (
    ActionFamily,
)
from mycelial.services.recovery_action_change_base import (
    action_change_id as action_change_id,
)
from mycelial.services.recovery_journal import (
    ActionChangeCapsule,
    ActionChangeIntent,
    ActionChangePlan,
    AppendReceipt,
    ApprovalConsumption,
    ClientProfile,
    JournalClient,
    TransactionState,
    action_change_binding,
    action_change_entity,
    action_change_transaction_id,
    authority_completion_hash,
    canonical,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE, bind_quota_owner
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    marker_subject,
    retained_head,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

ACTION_PUBLICATIONS = "mycelial_action_publications"
MAX_ACTION_RELAYS = 4096
RELAY_BYTES = 16384
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 512 KiB is held, plus the accounting relays it names.
MIN_RECLAIM_RELAYS = 32
# The rule of ``control.reclaim_relay_rows``: a relay goes only when a later
# published one replaced it and no owning row still asks for it by its key.
_SUPERSEDED = """
    c.family<>'broker_actions' AND c.terminal_receipt IS NOT NULL
    AND NOT (SELECT gap_overflow FROM control.recovery_action_change_health)
    AND EXISTS(SELECT FROM control.recovery_action_changes n
        WHERE n.family=c.family AND n.subject=c.subject
            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_action_changes p
        WHERE p.family=c.family AND p.subject=c.subject
            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_action_change_gaps g
        WHERE g.family=c.family AND g.subject=c.subject)
    AND NOT (c.family='approvals' AND EXISTS(SELECT FROM control.approvals o
        WHERE o.approval_id=c.subject AND o.recovery_change_id=c.change_id))
    AND NOT (c.family='configuration_claims' AND EXISTS(
        SELECT FROM control.configuration_claims o
        WHERE o.claim_id=c.subject AND o.recovery_action_change_id=c.change_id))
    AND NOT (c.family='disclosure_decisions' AND EXISTS(
        SELECT FROM control.disclosure_decisions o
        WHERE o.disclosure_id=c.subject AND o.recovery_action_change_id=c.change_id))
    AND NOT (c.family='disclosure_sends' AND EXISTS(SELECT FROM control.disclosure_sends o
        WHERE o.action_id=c.subject AND o.recovery_action_change_id=c.change_id))
    AND NOT (c.family='work_attempts' AND EXISTS(SELECT FROM control.work_attempts o
        WHERE o.action_id=c.subject AND o.recovery_action_change_id=c.change_id))
"""
# The only relay left of a closed item gets a marker.
_CLOSED = """
    (c.terminal_receipt IS NOT NULL AND control.action_item_closed(c.family,c.subject)
    AND NOT (SELECT gap_overflow FROM control.recovery_action_change_health)
    AND NOT EXISTS(SELECT FROM control.recovery_action_changes o
        WHERE o.family=c.family AND o.subject=c.subject AND o.change_id<>c.change_id)
    AND NOT EXISTS(SELECT FROM control.recovery_action_change_gaps g
        WHERE g.family=c.family AND g.subject=c.subject)
    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='action_change'
            AND s.subject=control.relay_marker_subject(c.family,c.subject)))
"""


@dataclass
class ActionPublications:
    """Collect publication obligations from one owning SQL transaction."""

    keys: dict[UUID, None] = field(default_factory=dict)
    gap: bool = False


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    digest: str

    def transaction(self, plan: ActionChangePlan) -> str:
        return self.transaction_of(plan.changeId)

    def transaction_of(self, change_id: str) -> str:
        profile = self.value
        return action_change_transaction_id(
            profile.authorityRef,
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            change_id,
        )


@dataclass(frozen=True)
class PreparedActionChange:
    """Keep the first signed proposal or an explicit safety gap."""

    plan: ActionChangePlan
    profile: _Profile | None
    receipt: AppendReceipt | None
    mandatory: bool


@dataclass(frozen=True)
class _Relay:
    capsule: ActionChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


class ActionChanges:
    """Publish action evidence without replaying business work."""

    relay_kind: RelayKind = "action_change"

    def __init__(self, store: ControlStore) -> None:
        """Use the installed source's pools and settings for every change."""
        self.store = store

    def active(self, connection: Connection) -> bool:
        """Keep a source enrolled when settings change after restart."""
        if self.store.settings.kind != "agent":
            return False
        return self.store.settings.recovery_action_journal_profile is not None or bool(
            connection.execute(
                text("SELECT EXISTS(SELECT FROM control.recovery_action_change_enrollment)")
            ).scalar_one()
        )

    def enroll(self) -> None:
        """Pin the configured source before ingress starts."""
        with self.store.pools.control.begin() as connection:
            self._profile(connection, enroll=True)

    def _profile(self, connection: Connection, *, enroll: bool = False) -> _Profile:
        settings = self.store.settings
        configured = settings.recovery_action_journal_profile
        if configured is None:
            raise ServiceFault("journal_profile_required")
        path = Path(configured)
        try:
            profile = ClientProfile.model_validate(protected_json(path, 65536))
            prior = profile
            prior_path = settings.recovery_journal_profile
            if prior_path is not None and Path(prior_path) != path:
                prior = ClientProfile.model_validate(protected_json(Path(prior_path), 65536))
                ledger = ("authorityRef", "streamId", "epoch", "socketPath", "custodianUid")
                if profile.model_dump(include=set(ledger)) != prior.model_dump(include=set(ledger)):
                    raise ServiceFault("journal_identity_mismatch", 403)
        except OSError, ValueError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        prior_digest = connection.execute(
            text("SELECT profile_sha256 FROM control.recovery_action_enrollment WHERE singleton")
        ).scalar_one_or_none()
        expected_prior = hashlib.sha256(canonical(prior)).hexdigest()
        if prior_digest is not None and prior_digest != expected_prior:
            raise ServiceFault("journal_identity_mismatch", 403)
        actual = connection.execute(
            text("""
                SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user
                FROM control.instance WHERE singleton
            """),
        ).one()
        if (
            tuple(actual[:4])
            != ("agent", settings.instance_id, settings.owner_id, settings.network_id)
            or (profile.authorityRef.kind, profile.authorityRef.id) != tuple(actual[:2])
            or profile.custodianUid == os.getuid()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        digest = hashlib.sha256(canonical(profile)).hexdigest()
        pin = (digest, actual[4], os.getuid())
        if enroll:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_action_change_enrollment
                        (profile_sha256,database_role,source_uid)
                    VALUES (:digest,:role,:uid) ON CONFLICT DO NOTHING
                """),
                {"digest": digest, "role": actual[4], "uid": os.getuid()},
            )
        retained = connection.execute(
            text("""
                SELECT profile_sha256,database_role,source_uid
                FROM control.recovery_action_change_enrollment WHERE singleton
            """),
        ).one_or_none()
        if retained is None or tuple(retained) != pin:
            raise ServiceFault("journal_identity_mismatch", 403)
        return _Profile(path, profile, digest)

    def prepare(
        self,
        connection: Connection,
        plan: ActionChangePlan,
        *,
        mandatory: bool = False,
    ) -> PreparedActionChange | None:
        """Reserve before changing source state and keep the first retry clock."""
        if not self.active(connection):
            return None
        try:
            profile = self._profile(connection, enroll=True)
            if not mandatory:
                self.require(connection, plan.family, UUID(plan.subjectId))
            count = connection.execute(
                text("SELECT count(*) FROM control.recovery_action_changes")
            ).scalar_one()
            if count >= MAX_ACTION_RELAYS:
                raise ServiceFault("journal_capacity_exceeded", 429)
            transaction = profile.transaction(plan)
            deadline = time.monotonic() + 0.75
            quota = connection.info.get(QUOTA_CAPTURE)
            if quota is not None:
                deadline = min(deadline, quota.custody_deadline())
            with JournalClient(profile.path, deadline=deadline) as client:
                existing = self._original(client, transaction, plan)
                if existing is not None:
                    original, receipt = existing
                    return PreparedActionChange(original, profile, receipt, mandatory)
                receipt = client.reserve_action_change(
                    ActionChangeIntent(
                        transactionId=transaction,
                        bindingSha256=action_change_binding(plan),
                        scopes=["action"],
                        entities=[action_change_entity(plan)],
                        plan=plan,
                    )
                )
            return PreparedActionChange(plan, profile, receipt, mandatory)
        except ServiceFault, OSError:
            if not mandatory:
                raise
            return PreparedActionChange(plan, None, None, True)

    @staticmethod
    def _original(
        client: JournalClient, transaction: str, proposed: ActionChangePlan
    ) -> tuple[ActionChangePlan, AppendReceipt] | None:
        try:
            existing = client.read_transaction(transaction)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return None
            raise
        if (
            not isinstance(existing, TransactionState)
            or existing.actionPlan is None
            or existing.terminalReceipt is not None
            or existing.actionPlan.retry_binding() != proposed.retry_binding()
        ):
            raise ServiceFault("journal_conflict", 409)
        return existing.actionPlan, existing.intentReceipt

    @staticmethod
    def publish_after_commit(connection: Connection, change_id: UUID) -> None:
        """Queue exact publication on the runtime transaction, including nested owners."""
        publications = connection.info.get(ACTION_PUBLICATIONS)
        if not isinstance(publications, ActionPublications):
            raise ServiceFault("journal_capture_pending")
        publications.keys[change_id] = None

    @staticmethod
    def _retain_gap(connection: Connection, plan: ActionChangePlan) -> None:
        """Keep bounded safety gaps durable even when relay storage is exhausted."""
        state = connection.execute(
            text("SELECT gap_overflow FROM control.recovery_action_change_health FOR UPDATE")
        ).scalar_one()
        if not state:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_action_change_gaps(change_id,family,subject)
                    SELECT :key,:family,:subject WHERE
                    (SELECT count(*) FROM control.recovery_action_change_gaps) < :limit
                    ON CONFLICT DO NOTHING
                """),
                {
                    "key": UUID(plan.changeId),
                    "family": plan.family,
                    "subject": UUID(plan.subjectId),
                    "limit": MAX_ACTION_RELAYS,
                },
            )
            connection.execute(
                text("""
                    UPDATE control.recovery_action_change_health SET gap_overflow=true
                    WHERE NOT EXISTS(SELECT FROM control.recovery_action_change_gaps
                        WHERE change_id=:key)
                """),
                {"key": UUID(plan.changeId)},
            )
        publications = connection.info.get(ACTION_PUBLICATIONS)
        if isinstance(publications, ActionPublications):
            publications.gap = True

    def record(
        self,
        connection: Connection,
        prepared: PreparedActionChange | None,
        after_sha256: str,
        *,
        approval: ApprovalConsumption | None = None,
    ) -> None:
        """Commit the immutable relay alongside the actual owning action change."""
        if prepared is None:
            return
        plan, profile, receipt = prepared.plan, prepared.profile, prepared.receipt
        if profile is None or receipt is None:
            self._retain_gap(connection, plan)
            return
        from mycelial.services.store import charge

        change = UUID(plan.changeId)
        try:
            with connection.begin_nested() if prepared.mandatory else nullcontext():
                bind_quota_owner(connection, change, plan.requestSha256)
                charge(connection, RELAY_BYTES, 0, safety=prepared.mandatory, admission=False)
                quota = connection.info.get(QUOTA_CAPTURE)
                quota_change = quota.storage_change_id() if quota is not None else None
                capsule = ActionChangeCapsule(
                    intentHash=receipt.recordHash,
                    plan=plan,
                    afterSha256=after_sha256,
                    approval=approval,
                    quotaChangeId=str(quota_change) if quota_change else None,
                )
                connection.execute(
                    text("""
                        INSERT INTO control.recovery_action_changes
                            (change_id,family,subject,profile_sha256,capsule,intent_receipt)
                        VALUES(:key,:family,:subject,:profile,
                            CAST(:capsule AS jsonb),CAST(:receipt AS jsonb))
                    """),
                    {
                        "key": change,
                        "family": plan.family,
                        "subject": UUID(plan.subjectId),
                        "profile": profile.digest,
                        "capsule": capsule.model_dump_json(),
                        "receipt": receipt.model_dump_json(),
                    },
                )
            self.publish_after_commit(connection, change)
        except ServiceFault, SQLAlchemyError, ValidationError:
            if not prepared.mandatory:
                raise
            self._retain_gap(connection, plan)

    def has_event(self, connection: Connection, change_id: UUID) -> bool:
        """Distinguish retained events and gaps from pre-enrollment history."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_action_changes WHERE change_id=:key)
                    OR EXISTS(SELECT FROM control.recovery_action_change_gaps WHERE change_id=:key)
                    OR EXISTS(SELECT FROM control.recovery_relay_tombstones
                        WHERE relay_kind='action_change' AND head_change_key=:key)
            """),
                {"key": change_id},
            ).scalar_one()
        )

    @staticmethod
    def _relay(profile: _Profile, row: RowMapping) -> _Relay:
        try:
            capsule = ActionChangeCapsule.model_validate(row["capsule"])
            intent = AppendReceipt.model_validate(row["intent_receipt"])
            saved = row["terminal_receipt"]
            terminal = AppendReceipt.model_validate(saved) if saved is not None else None
        except TypeError, ValueError, ValidationError:
            raise ServiceFault("journal_capture_pending") from None
        verify_append_receipt(profile.value, intent)
        plan = capsule.plan
        if (
            row["profile_sha256"] != profile.digest
            or (str(row["change_id"]), row["family"], str(row["subject"]))
            != (plan.changeId, plan.family, plan.subjectId)
            or intent.phase != "intent"
            or intent.recordHash != capsule.intentHash
            or intent.transactionId != profile.transaction(plan)
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ServiceFault("journal_capture_pending")
        if terminal is not None:
            verify_append_receipt(profile.value, terminal)
            if (
                terminal.phase != "commit"
                or terminal.transactionId != intent.transactionId
                or terminal.bindingSha256 != intent.bindingSha256
                or terminal.completionSha256 != authority_completion_hash(capsule)
                or terminal.sequence <= intent.sequence
            ):
                raise ServiceFault("journal_capture_pending")
        return _Relay(capsule, intent, terminal)

    def _require_quota(self, connection: Connection, relay: _Relay) -> None:
        key = relay.capsule.quotaChangeId
        if key is not None:
            self.store.accounting.require_change(connection, UUID(key), required=True)

    def require(
        self,
        connection: Connection,
        family: ActionFamily,
        subject: UUID,
        *,
        change_id: UUID | None = None,
        after_sha256: str | None = None,
    ) -> None:
        """Require signed publication for the exact live owner before authority reuse."""
        if not self.active(connection):
            return
        scope = {"family": family, "subject": subject, "key": change_id}
        if connection.execute(
            text("""
                SELECT gap_overflow OR EXISTS(SELECT FROM control.recovery_action_change_gaps
                    WHERE family=:family AND subject=:subject)
                FROM control.recovery_action_change_health
            """),
            scope,
        ).scalar_one():
            raise ServiceFault("journal_capture_pending")
        row = (
            connection.execute(
                text("""
                SELECT change_id,family,subject,profile_sha256,capsule,
                    intent_receipt,terminal_receipt
                FROM control.recovery_action_changes
                WHERE family=:family AND subject=:subject
                    AND (CAST(:key AS uuid) IS NULL OR change_id=:key OR :family IN
                        ('approvals','disclosure_decisions','disclosure_sends'))
                ORDER BY ordinal DESC LIMIT 1
            """),
                scope,
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            if change_id is not None:
                self._require_marker(connection, family, subject, change_id, after_sha256)
            return
        if change_id is not None and row["change_id"] != change_id:
            raise ServiceFault("journal_capture_pending")
        relay = self._relay(self._profile(connection), row)
        if relay.terminal is None or (
            after_sha256 is not None and relay.capsule.afterSha256 != after_sha256
        ):
            raise ServiceFault("journal_capture_pending")
        self._require_quota(connection, relay)

    def _require_marker(
        self,
        connection: Connection,
        family: ActionFamily,
        subject: UUID,
        change_id: UUID,
        after_sha256: str | None,
    ) -> None:
        """Accept the signed marker of a closed item for the relay that its owner names.

        The item was closed and its storage change was published before the relay
        could go (ticket 62), so only the key and the state are compared.
        """
        profile = self._profile(connection)
        marker = retained_head(
            connection,
            self.relay_kind,
            marker_subject(family, subject),
            profile.value,
            lambda key: profile.transaction_of(str(key)),
        )
        facts = marker.facts if marker is not None else None
        if (
            marker is None
            or facts is None
            or marker.head_change_key != change_id
            or marker.row_key != subject
            or facts.get("family") != family
            or (after_sha256 is not None and facts.get("afterSha256") != after_sha256)
        ):
            raise ServiceFault("journal_capture_pending")

    def _exact(self, connection: Connection, change_id: UUID) -> tuple[_Profile, _Relay] | None:
        values = {"key": change_id}
        if connection.execute(
            text("""
                SELECT gap_overflow OR EXISTS(SELECT FROM control.recovery_action_change_gaps
                    WHERE change_id=:key)
                FROM control.recovery_action_change_health
            """),
            values,
        ).scalar_one():
            raise ServiceFault("journal_capture_pending")
        row = (
            connection.execute(
                text("""
                SELECT change_id,family,subject,profile_sha256,capsule,
                    intent_receipt,terminal_receipt
                FROM control.recovery_action_changes WHERE change_id=:key
            """),
                values,
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        profile = self._profile(connection)
        return profile, self._relay(profile, row)

    def publish(self, change_id: UUID, *, deadline: float | None = None) -> None:
        """Finish committed work once and retain proof before acknowledgement."""
        if deadline is None:
            deadline = time.monotonic() + 3
        with self.store.pools.control.begin() as connection:
            captured = self._exact(connection, change_id)
        if captured is None:
            return
        profile, relay = captured
        key = relay.capsule.quotaChangeId
        if key is not None:
            self.store.accounting.publish(UUID(key), deadline=deadline)
            with self.store.pools.control.begin() as connection:
                self._require_quota(connection, relay)
        if relay.terminal is not None:
            return
        with JournalClient(profile.path, deadline=deadline) as client:
            receipt = client.commit_intent(relay.intent, relay.capsule)
        with self.store.pools.control.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.recovery_action_changes
                    SET terminal_receipt=CAST(:receipt AS jsonb)
                    WHERE change_id=:key AND terminal_receipt IS NULL
                """),
                {"key": change_id, "receipt": receipt.model_dump_json()},
            )
            stored = self._exact(connection, change_id)
            # Another publisher may have stored this terminal first, and a reclaim
            # may then have deleted the relay. Only a published relay can go.
            if stored is not None and (stored[0] != profile or stored[1].terminal != receipt):
                raise ServiceFault("journal_capture_pending")

    def require_result(
        self, connection: Connection, change_id: UUID, after_sha256: str, *, expected: bool
    ) -> None:
        """Verify a historical command result without renewing current authority.

        A result that its owner no longer names may have lost its relay to a
        reclaim (ticket 62). That relay was published, and a later one replaced it.
        """
        captured = self._exact(connection, change_id)
        if captured is None:
            if expected:
                owner = connection.execute(
                    text("""
                        SELECT facts->>'family',row_key FROM control.recovery_relay_tombstones
                        WHERE relay_kind='action_change' AND head_change_key=:key
                    """),
                    {"key": change_id},
                ).one_or_none()
                if owner is None:
                    raise ServiceFault("journal_capture_pending")
                self._require_marker(connection, owner[0], owner[1], change_id, after_sha256)
            return
        _, relay = captured
        if relay.terminal is None or relay.capsule.afterSha256 != after_sha256:
            raise ServiceFault("journal_capture_pending")
        self._require_quota(connection, relay)


class ActionRelays:
    """Offer superseded action relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "action_change"

    def __init__(self, changes: ActionChanges) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._changes = changes

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays that a later published relay replaced.

        The latest relay of an owner stays until the owner is closed. Then a
        marker replaces it. An older relay that its owning row names stays, and
        so does each broker action relay: its readers ask for a fixed key and
        refuse the action when a relay exists without its marker. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if not self._changes.active(connection):
            return RelayPage(Path(), (), None)
        profile = self._changes._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                    SELECT change_id,ordinal,family,subject,profile_sha256,capsule,
                        intent_receipt,terminal_receipt,{_CLOSED} AS seals
                    FROM control.recovery_action_changes c
                    WHERE c.ordinal>:after AND ({_SUPERSEDED} OR {_CLOSED})
                    ORDER BY c.ordinal LIMIT :limit
                """),  # noqa: S608 -- fixed module predicate only.
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for row in rows:
            relay = self._changes._relay(profile, row)
            if relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    row["change_id"],
                    row["ordinal"],
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                    seals=row["seals"],
                )
            )
        cursor = int(rows[-1]["ordinal"]) if len(rows) == limit else None
        return RelayPage(profile.path, tuple(candidates), cursor)
