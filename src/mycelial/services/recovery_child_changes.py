"""Bind typed child-task changes to independent intent and terminal custody (ticket 46).

This is the shared foundation used by the requester, provider, delegation,
goal-work and cancellation owners. It mirrors ``AccountingCapture``:

1. ``prepare`` reserves an independently durable, signed intent under the
   caller's owner lock before the owning SQL mutation runs.
2. ``save`` commits an immutable relay row in the same owning transaction, or,
   for a mandatory restriction whose custody is unavailable, a sticky gap row.
3. ``publish`` (after commit) obtains the signed terminal and records it.
4. ``require``/``require_change``/``require_child_history`` deny dependent
   fresh use until the terminal proof exists and authenticates.

Child records are signed by the existing ``recovery_journal_profile``. They are
producer evidence only: they never grant ``child`` scope coverage, and restored
work stays quarantined. Capture stays active once enrollment or a gap exists so
removing the profile setting cannot silently re-open fresh authority.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from collections import OrderedDict
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_child_change_types import (
    ChildChangePlan,
    ChildFamily,
    ChildOperation,
    ChildState,
    DelegationState,
    mandatory_rule,
)
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ChildChangeCapsule,
    ChildChangeIntent,
    ClientProfile,
    JournalClient,
    TransactionState,
    authority_completion_hash,
    canonical,
    child_change_binding,
    child_change_entities,
    child_change_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    marker_subject,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

RELAY_BYTES = 32_768
# Relays are immutable and retained, so a cap on every row would become a
# lifetime cap on the agent's work. Only unpublished relays are bounded globally
# for ordinary work: the publication poll drains them once custody returns.
# Published relays are bounded by storage charging, and dependent history scans
# are bounded per requested subject set. Gaps never count here (review S-1):
# they are sticky until ticket 49 reconciliation, so counting them would turn
# one custody outage into permanent agent-wide denial of ordinary work.
MAX_PENDING_RELAYS = 4096
# Gaps have their own global bound. It only refuses peer-originated gaps on
# subjects without an existing owning row (the N3 withdrawal-before-request
# tombstone). A mandatory restriction of an existing request or task always
# commits and records its gap even past this bound, because failing safe on a
# real row matters more than the bound; such gaps are limited by the owning rows.
MAX_GAPS = 4096
# Per-requester budget for unknown-subject gaps. A requester only needs a
# tombstone gap when it withdraws a request this agent has never seen while
# custody is unavailable, so an honest peer rarely holds more than a handful.
# 64 keeps one peer from consuming more than 1/64 of MAX_GAPS while leaving
# room for a burst of withdrawals during one outage; the refusal is retryable.
MAX_REQUESTER_GAPS = 64
MAX_HISTORY_RELAYS = 4096
MAX_HISTORY_SUBJECTS = 1024
MAX_PUBLICATION_BATCH = 16
# Remembered signature checks: two parents at the subject bound. An evicted or
# unknown relay is only verified again, so the size affects time, never proof.
MAX_PROVEN_DELEGATIONS = 2 * MAX_HISTORY_SUBJECTS
CUSTODY_SECONDS = 0.75
PUBLICATION_SECONDS = 5.0
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 1 MiB is held.
MIN_RECLAIM_RELAYS = 32


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    digest: str

    def transaction(self, plan: ChildChangePlan) -> str:
        return self.transaction_of(plan.changeId)

    def transaction_of(self, change_id: str) -> str:
        value = self.value
        return child_change_transaction_id(
            value.authorityRef,
            value.streamId,
            value.identity_epoch,
            value.serviceId,
            value.keyId,
            change_id,
        )


def bind_child_quota(connection: Connection, receipt: AppendReceipt) -> None:
    """Own the storage charge of a relay that no command or message owns.

    An unattended expiry is mandatory. A charge without an owner leaves a permanent
    storage gap, which refuses all later ordinary work of this agent (ticket 64).
    An owner bound earlier in the transaction is kept.

    The owner is the child intent, so a retry after a rollback joins its own
    reservation. Custody allows one pending quota owner, so a new owner for each
    attempt would be refused.
    """
    from mycelial.services.recovery_quota_accounting import bind_quota_owner

    bind_quota_owner(connection, UUID(receipt.transactionId), receipt.bindingSha256)


@dataclass(frozen=True)
class PreparedChild:
    """Keep the authenticated intent or the explicitly unresolved mandatory change."""

    plan: ChildChangePlan
    profile: _Profile | None
    receipt: AppendReceipt | None
    mandatory: bool

    @property
    def key(self) -> UUID:
        """Return the stable change identity to publish after the owning commit."""
        return UUID(self.plan.changeId)


@dataclass(frozen=True)
class _Relay:
    capsule: ChildChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


@dataclass(frozen=True)
class MarkedDelegation:
    """The stop facts that the marker of a closed attempt keeps (ticket 62)."""

    parentTaskId: str
    childState: str | None


@dataclass(frozen=True)
class ProvenDelegation:
    """The closed facts of one authenticated, published delegation relay or marker."""

    operation: ChildOperation
    after: DelegationState | MarkedDelegation


@dataclass(frozen=True)
class DelegationRows:
    """Latest delegation relays read in one snapshot, before any signature check.

    A subject with a gap, a pending change or no delegation relay has no row. A
    closed attempt whose relays a reclaim deleted has a marker instead.
    """

    profile: _Profile
    rows: dict[UUID, Any]
    markers: dict[UUID, Any] = field(default_factory=dict)


_RELAY_COLUMNS = "change_id,family,subject,profile_sha256,capsule,intent_receipt,terminal_receipt"
# The three rules of ``control.reclaim_relay_rows`` for a published relay: a later
# one replaced it, it is the last one of a closed item, or a marker replaced it.
_SUPERSEDED = """
    (EXISTS(SELECT FROM control.recovery_child_changes n
        WHERE n.family=c.family AND n.subject=c.subject
            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_child_changes p
        WHERE p.family=c.family AND p.subject=c.subject
            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_child_gaps g
        WHERE g.family=c.family AND g.subject=c.subject)
    AND (c.capsule#>>'{after,kind}'<>'delegation' OR EXISTS(
        SELECT FROM control.recovery_child_changes d
        WHERE d.family=c.family AND d.subject=c.subject
            AND d.ordinal>c.ordinal AND d.terminal_receipt IS NOT NULL
            AND d.capsule#>>'{after,kind}'='delegation')))
"""
_CLOSED = """
    (control.child_item_closed(c.family,c.subject,c.capsule->'after')
    AND NOT EXISTS(SELECT FROM control.recovery_child_changes o
        WHERE o.family=c.family AND o.subject=c.subject AND o.change_id<>c.change_id
            AND (o.ordinal>c.ordinal OR o.terminal_receipt IS NULL
                OR o.capsule#>>'{after,kind}'<>'delegation'))
    AND NOT EXISTS(SELECT FROM control.recovery_child_gaps g
        WHERE g.family=c.family AND g.subject=c.subject)
    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='child_change'
            AND s.subject=control.relay_marker_subject(c.family,c.subject)))
"""
_MARKED = """
    EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='child_change' AND s.head_ordinal>c.ordinal
            AND s.subject=control.relay_marker_subject(c.family,c.subject))
"""


class ChildCapture:
    """Capture owning child-task SQL without conferring live or restored authority."""

    def __init__(self, store: ControlStore) -> None:
        """Use the source role and recovery journal profile of the installed service."""
        self.store = store
        # Service threads share this capture; the lock covers only the lookup.
        self._proven: OrderedDict[str, ProvenDelegation] = OrderedDict()
        self._proven_lock = threading.Lock()

    def active(self, connection: Connection) -> bool:
        """Keep a previously enrolled or degraded agent fail-closed after restart."""
        settings = self.store.settings
        if settings.kind != "agent":
            return False
        if settings.recovery_journal_profile is not None:
            return True
        return bool(
            connection.execute(
                text("""
            SELECT EXISTS(SELECT FROM control.recovery_child_changes_enrollment)
                OR EXISTS(SELECT FROM control.recovery_child_gaps)
        """)
            ).scalar_one()
        )

    def enroll(self) -> None:
        """Pin the configured producer before an installed agent accepts work."""
        with self.store.pools.control.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self._profile(connection, enroll=True)

    def _profile(self, connection: Connection, *, enroll: bool = False) -> _Profile:
        settings = self.store.settings
        configured = settings.recovery_journal_profile
        if configured is None:
            raise ServiceFault("journal_profile_required")
        path = Path(configured)
        try:
            profile = ClientProfile.model_validate(protected_json(path, 65_536))
        except OSError, TypeError, ValueError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        actual = connection.execute(
            text("""
            SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user
            FROM control.instance WHERE singleton
        """)
        ).one()
        # The custodian must run under a different UID than this source so a
        # compromised source cannot rewrite its own independent evidence.
        if (
            tuple(actual[:4])
            != (settings.kind, settings.instance_id, settings.owner_id, settings.network_id)
            or (profile.authorityRef.kind, profile.authorityRef.id) != tuple(actual[:2])
            or profile.authorityRef.kind != "agent"
            or profile.custodianUid == os.getuid()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        digest = hashlib.sha256(canonical(profile)).hexdigest()
        pin = (digest, actual[4], os.getuid())
        if enroll:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_child_changes_enrollment
                        (profile_sha256,database_role,source_uid)
                    VALUES (:digest,:role,:uid) ON CONFLICT DO NOTHING
                """),
                {"digest": digest, "role": actual[4], "uid": os.getuid()},
            )
        recorded = connection.execute(
            text("""
            SELECT profile_sha256,database_role,source_uid
            FROM control.recovery_child_changes_enrollment WHERE singleton
        """)
        ).one_or_none()
        if recorded is not None and tuple(recorded) != pin:
            raise ServiceFault("journal_identity_mismatch", 403)
        return _Profile(path, profile, digest)

    @staticmethod
    def _scope(family: ChildFamily, subject: UUID) -> dict[str, Any]:
        return {"family": family, "subject": subject}

    def pending(self, connection: Connection, family: ChildFamily, subject: UUID) -> bool:
        """Check whether an owning child change still needs proof or reconciliation."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_child_gaps
                    WHERE family=:family AND subject=:subject)
                OR EXISTS(SELECT FROM control.recovery_child_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL)
            """),
                self._scope(family, subject),
            ).scalar_one()
        )

    def require(self, connection: Connection, family: ChildFamily, subject: UUID) -> None:
        """Require authenticated terminal proof of the latest change before fresh use."""
        if not self.active(connection):
            return
        if self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")
        profile = self._profile(connection)
        latest = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_child_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),  # noqa: S608 -- fixed module column list only.
                self._scope(family, subject),
            )
            .mappings()
            .one_or_none()
        )
        if latest is not None:
            self._validate_relay(latest, profile)

    def latest_state(
        self, connection: Connection, family: ChildFamily, subject: UUID
    ) -> ChildState | None:
        """Return the latest published child state after requiring its proof."""
        self.require(connection, family, subject)
        if not self.active(connection):
            return None
        row = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_child_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),  # noqa: S608 -- fixed module column list only.
                self._scope(family, subject),
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        relay = self._validate_relay(row, self._profile(connection))
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        return relay.capsule.after

    def require_child_history(
        self, connection: Connection, subjects: list[tuple[ChildFamily, UUID]]
    ) -> None:
        """Deny while any retained change of the named rows is pending or unauthenticated.

        The scan is bounded: at most ``MAX_HISTORY_SUBJECTS`` subjects and
        ``MAX_HISTORY_RELAYS`` relay rows of those subjects only (relays of other
        rows never count). Exceeding either bound denies rather than silently
        checking a prefix.
        """
        if not self.active(connection) or not subjects:
            return
        if len(subjects) > MAX_HISTORY_SUBJECTS:
            raise ServiceFault("journal_capacity_exceeded", 429)
        families = [family for family, _ in subjects]
        identities = [str(subject) for _, subject in subjects]
        selected = {"families": families, "subjects": identities}
        gap = connection.execute(
            text("""
                SELECT EXISTS(SELECT FROM control.recovery_child_gaps g
                    JOIN unnest(CAST(:families AS text[]),CAST(:subjects AS uuid[]))
                        AS wanted(family,subject)
                    ON g.family=wanted.family AND g.subject=wanted.subject)
            """),
            selected,
        ).scalar_one()
        if gap:
            raise ServiceFault("journal_capture_pending")
        profile = self._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                SELECT {", ".join("c." + name for name in _RELAY_COLUMNS.split(","))}
                FROM control.recovery_child_changes c
                JOIN unnest(CAST(:families AS text[]),CAST(:subjects AS uuid[]))
                    AS wanted(family,subject)
                ON c.family=wanted.family AND c.subject=wanted.subject
                ORDER BY c.ordinal LIMIT :limit
            """),  # noqa: S608 -- fixed module column list only.
                selected | {"limit": MAX_HISTORY_RELAYS + 1},
            )
            .mappings()
            .all()
        )
        if len(rows) > MAX_HISTORY_RELAYS:
            raise ServiceFault("journal_capacity_exceeded", 429)
        for row in rows:
            if self._validate_relay(row, profile).terminal is None:
                raise ServiceFault("journal_capture_pending")

    def delegation_rows(self, connection: Connection, subjects: Sequence[UUID]) -> DelegationRows:
        """Read the latest delegation relay of every named attempt in one query.

        The profile is loaded and validated once. More than
        ``MAX_HISTORY_SUBJECTS`` subjects are denied, never truncated. A subject
        with a gap or any pending change is left out, so callers must treat a
        missing subject as unproven.
        """
        if len(subjects) > MAX_HISTORY_SUBJECTS:
            raise ServiceFault("journal_capacity_exceeded", 429)
        profile = self._profile(connection)
        rows = connection.execute(
            text(f"""
                SELECT latest.*
                FROM unnest(CAST(:subjects AS uuid[])) AS wanted(subject)
                CROSS JOIN LATERAL (
                    SELECT {_RELAY_COLUMNS} FROM control.recovery_child_changes c
                    WHERE c.family='work_attempts' AND c.subject=wanted.subject
                        AND c.capsule->'after'->>'kind'='delegation'
                    ORDER BY c.ordinal DESC LIMIT 1
                ) AS latest
                WHERE NOT EXISTS(SELECT FROM control.recovery_child_gaps g
                        WHERE g.family='work_attempts' AND g.subject=wanted.subject)
                    AND NOT EXISTS(SELECT FROM control.recovery_child_changes p
                        WHERE p.family='work_attempts' AND p.subject=wanted.subject
                            AND p.terminal_receipt IS NULL)
            """),  # noqa: S608 -- fixed module column list only.
            {"subjects": [str(subject) for subject in subjects]},
        ).mappings()
        found = {row["subject"]: dict(row) for row in rows}
        missing = [subject for subject in subjects if subject not in found]
        return DelegationRows(profile, found, self._marker_rows(connection, missing))

    @staticmethod
    def _marker_rows(connection: Connection, subjects: Sequence[UUID]) -> dict[UUID, Any]:
        """Read the markers of closed attempts that have no delegation relay."""
        if not subjects:
            return {}
        rows = connection.execute(
            text("""
                SELECT s.row_key,s.head_change_key,s.terminal_receipt,s.facts
                FROM control.recovery_relay_tombstones s
                WHERE s.relay_kind='child_change' AND s.subject=ANY(CAST(:markers AS uuid[]))
                    AND jsonb_typeof(s.facts)='object'
                    AND NOT EXISTS(SELECT FROM control.recovery_child_gaps g
                        WHERE g.family='work_attempts' AND g.subject=s.row_key)
                    AND NOT EXISTS(SELECT FROM control.recovery_child_changes p
                        WHERE p.family='work_attempts' AND p.subject=s.row_key
                            AND p.terminal_receipt IS NULL)
            """),
            {"markers": [str(marker_subject("work_attempts", subject)) for subject in subjects]},
        ).mappings()
        return {row["row_key"]: dict(row) for row in rows}

    def prove_delegations(self, selected: DelegationRows) -> dict[UUID, ProvenDelegation]:
        """Authenticate the selected relays; an unproven subject is left out.

        Needs no connection, so callers can verify signatures before they take
        an owner lock. The proof is remembered by a hash of the profile and the
        complete row. A later call under the lock re-reads the rows and skips
        the signature check only for exactly the same bytes and profile. A
        failure is never remembered.
        """
        proven: dict[UUID, ProvenDelegation] = {}
        for subject, row in selected.rows.items():
            fingerprint = self._fingerprint(selected.profile, row)
            with self._proven_lock:
                known = self._proven.get(fingerprint)
                if known is not None:
                    self._proven.move_to_end(fingerprint)
            if known is None:
                try:
                    relay = self._validate_relay(row, selected.profile)
                except ServiceFault:
                    continue
                after = relay.capsule.after
                if relay.terminal is None or not isinstance(after, DelegationState):
                    continue
                known = ProvenDelegation(relay.capsule.plan.operation, after)
                with self._proven_lock:
                    self._proven[fingerprint] = known
                    while len(self._proven) > MAX_PROVEN_DELEGATIONS:
                        self._proven.popitem(last=False)
            proven[subject] = known
        for subject, row in selected.markers.items():
            marked = self._prove_marker(selected.profile, row)
            if marked is not None:
                proven[subject] = marked
        return proven

    @staticmethod
    def _prove_marker(profile: _Profile, row: Any) -> ProvenDelegation | None:
        """Authenticate a marker's signed end; a marker that fails proves nothing."""
        try:
            terminal = AppendReceipt.model_validate(row["terminal_receipt"])
            verify_append_receipt(profile.value, terminal)
        except ValidationError, ServiceFault:
            return None
        facts = row["facts"]
        if terminal.phase != "commit" or terminal.transactionId != profile.transaction_of(
            str(row["head_change_key"])
        ):
            return None
        return ProvenDelegation(
            facts["operation"], MarkedDelegation(facts["parentTaskId"], facts["childState"])
        )

    @staticmethod
    def _fingerprint(profile: _Profile, row: Any) -> str:
        """Hash every column that ``_validate_relay`` reads, with the pinned profile."""
        content = [profile.digest, *(row[name] for name in _RELAY_COLUMNS.split(","))]
        encoded = json.dumps(content, sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(encoded.encode()).hexdigest()

    def prepare(
        self,
        connection: Connection,
        operation: ChildOperation,
        subject: UUID,
        key: UUID,
        before: ChildState | None,
        *,
        mandatory: bool = False,
        proposal: ChildState | None = None,
        deadline: float | None = None,
    ) -> PreparedChild | None:
        """Reserve under the caller's owner lock with a short custody deadline.

        Operations that are always mandatory (withdrawal, provider negative
        decisions, cancellation intent, stop intent) are prepared as mandatory
        regardless of ``mandatory``. A conditional operation is mandatory only
        when the caller says so, and ``save`` then checks that the result is the
        restriction (``never_accepted`` or goal close). For a mandatory change a
        custody failure returns an unresolved preparation so the restriction
        still commits with a durable gap.
        """
        if not self.active(connection):
            return None
        rule = mandatory_rule(operation)
        if rule == "never" and mandatory:
            raise ServiceFault("journal_invalid_request", 400)
        mandatory = rule == "always" or mandatory
        custody_deadline = time.monotonic() + CUSTODY_SECONDS
        if deadline is not None:
            custody_deadline = min(custody_deadline, deadline)
        try:
            plan = ChildChangePlan(
                operation=operation,
                changeId=str(key),
                subjectId=str(subject),
                mandatory=mandatory,
                before=before,
                proposal=proposal,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            if time.monotonic() >= custody_deadline:
                raise ServiceFault("journal_unavailable")
            if not mandatory:
                self.require(connection, plan.family, subject)
                # Only ordinary work is refused at capacity. A mandatory change
                # skips this check so a capacity refusal can never mint a gap.
                if self._pending_count(connection) >= MAX_PENDING_RELAYS:
                    raise ServiceFault("journal_capacity_exceeded", 429)
            profile = self._profile(connection, enroll=True)
            intent = ChildChangeIntent(
                transactionId=profile.transaction(plan),
                bindingSha256=child_change_binding(plan),
                scopes=plan.scopes,
                entities=child_change_entities(plan),
                plan=plan,
            )
            with JournalClient(profile.path, deadline=custody_deadline) as client:
                if proposal is not None:
                    original = self._original_proposal(client, intent)
                    if original is not None:
                        return PreparedChild(original[0], profile, original[1], mandatory)
                receipt = client.reserve_child_change(intent)
            return PreparedChild(plan, profile, receipt, mandatory)
        except ServiceFault, OSError:
            if not mandatory:
                raise
            return PreparedChild(plan, None, None, True)

    @staticmethod
    def _pending_count(connection: Connection) -> int:
        """Count unpublished relays only; published relays and gaps never count."""
        return int(
            connection.execute(
                text("""
                SELECT count(*) FROM control.recovery_child_changes
                WHERE terminal_receipt IS NULL
            """)
            ).scalar_one()
        )

    @staticmethod
    def admit_requester_gap(connection: Connection, requester: UUID) -> None:
        """Refuse a peer-originated gap on an unknown subject over its bounds.

        Call this only for a mandatory change whose subject has no owning row
        yet (the N3 tombstone), before the owning mutation, and inside the
        owning transaction so the refusal rolls back everything it did. The
        refusal is the retryable ``journal_capacity_exceeded`` (429): the
        requester retries once custody returns, when no gap is needed. It never
        records a gap itself. Callers hold the requester's publisher row lock,
        so concurrent withdrawals from one requester serialize before the count.
        """
        counts = connection.execute(
            text("""
                SELECT count(*) FILTER (WHERE requester_id=:requester), count(*)
                FROM control.recovery_child_gaps
            """),
            {"requester": requester},
        ).one()
        if int(counts[0]) >= MAX_REQUESTER_GAPS or int(counts[1]) >= MAX_GAPS:
            raise ServiceFault("journal_capacity_exceeded", 429)

    @staticmethod
    def _original_proposal(
        client: JournalClient, intent: ChildChangeIntent
    ) -> tuple[ChildChangePlan, AppendReceipt] | None:
        """Recover the first clocks and IDs after an interrupted pre-SQL transition."""
        try:
            retained = client.read_transaction(intent.transactionId)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return None
            raise
        if (
            not isinstance(retained, TransactionState)
            or retained.childPlan is None
            or retained.childPlan.proposal is None
            or retained.childPlan.model_dump(exclude={"proposal"})
            != intent.plan.model_dump(exclude={"proposal"})
            or retained.terminalReceipt is not None
        ):
            raise ServiceFault("journal_conflict", 409)
        return retained.childPlan, retained.intentReceipt

    def retain_gap(
        self,
        connection: Connection,
        family: ChildFamily,
        subject: UUID,
        key: UUID,
        *,
        requester: UUID | None = None,
    ) -> None:
        """Keep an unresolved mandatory change visible after the source commits.

        ``requester`` names the peer that caused a gap on a subject without an
        owning row. Such a gap is admitted only within ``MAX_REQUESTER_GAPS``
        and ``MAX_GAPS``; over either bound this raises before inserting, so the
        owning transaction rolls back. Gaps on existing rows pass ``None`` and
        always commit.
        """
        if requester is None:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_child_gaps(family,subject,first_change_id)
                    VALUES(:family,:subject,:change) ON CONFLICT DO NOTHING
                """),
                self._scope(family, subject) | {"change": key},
            )
            return
        self.admit_requester_gap(connection, requester)
        connection.execute(
            text("""
                INSERT INTO control.recovery_child_gaps
                    (family,subject,first_change_id,requester_id)
                VALUES(:family,:subject,:change,:requester) ON CONFLICT DO NOTHING
            """),
            self._scope(family, subject) | {"change": key, "requester": requester},
        )

    def save(
        self,
        connection: Connection,
        prepared: PreparedChild | None,
        after: ChildState,
        *,
        gap_requester: UUID | None = None,
    ) -> None:
        """Commit an immutable relay or durable gap within the owning transaction.

        ``gap_requester`` is passed only for a peer-originated change on a
        subject without an owning row; see ``retain_gap``.
        """
        if prepared is None:
            return
        plan, profile, receipt = prepared.plan, prepared.profile, prepared.receipt
        subject, key = UUID(plan.subjectId), UUID(plan.changeId)
        try:
            # Validate even an unresolved mandatory result so a gap cannot hide
            # a non-restricting or regressing change behind "mandatory".
            plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        if profile is None or receipt is None:
            self.retain_gap(connection, plan.family, subject, key, requester=gap_requester)
            return
        try:
            capsule = ChildChangeCapsule(intentHash=receipt.recordHash, plan=plan, after=after)
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            with connection.begin_nested() if prepared.mandatory else nullcontext():
                from mycelial.services.store import charge

                bind_child_quota(connection, receipt)
                charge(connection, RELAY_BYTES, 0, safety=prepared.mandatory, admission=False)
                connection.execute(
                    text("""
                        INSERT INTO control.recovery_child_changes
                            (change_id,family,subject,profile_sha256,mutation_xid,capsule,
                             intent_receipt)
                        VALUES(:change,:family,:subject,:digest,pg_current_xact_id()::text,
                            CAST(:capsule AS jsonb),CAST(:intent AS jsonb))
                    """),
                    self._scope(plan.family, subject)
                    | {
                        "change": key,
                        "digest": profile.digest,
                        "capsule": capsule.model_dump_json(),
                        "intent": receipt.model_dump_json(),
                    },
                )
        except ServiceFault, SQLAlchemyError:
            if not prepared.mandatory:
                raise
            self.retain_gap(connection, plan.family, subject, key, requester=gap_requester)

    @staticmethod
    def _validate_relay(row: Any, profile: _Profile) -> _Relay:
        try:
            capsule = ChildChangeCapsule.model_validate(row["capsule"])
            intent = AppendReceipt.model_validate(row["intent_receipt"])
            terminal = (
                None
                if row["terminal_receipt"] is None
                else AppendReceipt.model_validate(row["terminal_receipt"])
            )
        except ValidationError:
            raise ServiceFault("journal_capture_pending") from None
        verify_append_receipt(profile.value, intent)
        if (
            row["profile_sha256"] != profile.digest
            or str(row["change_id"]) != capsule.plan.changeId
            or row["family"] != capsule.plan.family
            or str(row["subject"]) != capsule.plan.subjectId
            or intent.phase != "intent"
            or intent.transactionId != profile.transaction(capsule.plan)
            or intent.recordHash != capsule.intentHash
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

    def _load(self, connection: Connection, key: UUID) -> tuple[_Profile, _Relay] | None:
        row = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_child_changes WHERE change_id=:change
            """),  # noqa: S608 -- fixed module column list only.
                {"change": key},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        profile = self._profile(connection)
        return profile, self._validate_relay(row, profile)

    def _load_exact(self, connection: Connection, key: UUID) -> tuple[_Profile, _Relay] | None:
        result = self._load(connection, key)
        if (
            result is None
            and connection.execute(
                text("SELECT 1 FROM control.recovery_child_gaps WHERE first_change_id=:key"),
                {"key": key},
            ).scalar_one_or_none()
            is not None
        ):
            raise ServiceFault("journal_capture_pending")
        return result

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        """Publish a committed relay and never repeat the underlying mutation."""
        with self.store.pools.control.begin() as connection:
            result = self._load_exact(connection, key)
        if result is None or result[1].terminal is not None:
            return
        profile, relay = result
        with JournalClient(profile.path, deadline=deadline) as client:
            receipt = client.commit_intent(relay.intent, relay.capsule)
        with self.store.pools.control.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.recovery_child_changes
                    SET terminal_receipt=CAST(:receipt AS jsonb)
                    WHERE change_id=:change AND terminal_receipt IS NULL
                """),
                {"change": key, "receipt": receipt.model_dump_json()},
            )
            stored = self._load(connection, key)
            # Another publisher may have stored this terminal first, and a reclaim
            # may then have deleted the relay. Only a published relay can go.
            if stored is not None and (stored[0] != profile or stored[1].terminal != receipt):
                raise ServiceFault("journal_capture_pending")

    def require_change(self, connection: Connection, key: UUID, *, required: bool = False) -> None:
        """Verify a retained change before exposing its result, or permit legacy state."""
        if not required and not self.active(connection):
            return
        result = self._load_exact(connection, key)
        if (result is None and required) or (result is not None and result[1].terminal is None):
            raise ServiceFault("journal_capture_pending")

    def publish_scope(self, family: ChildFamily, subject: UUID) -> None:
        """Resume a bounded set of committed but unacknowledged changes of one row."""
        with self.store.pools.control.begin() as connection:
            keys = (
                connection.execute(
                    text("""
                    SELECT change_id FROM control.recovery_child_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL
                    ORDER BY ordinal LIMIT :limit
                """),
                    self._scope(family, subject) | {"limit": MAX_PUBLICATION_BATCH},
                )
                .scalars()
                .all()
            )
        self._publish_each(keys)

    def _publish_each(self, keys: Sequence[UUID]) -> None:
        """Attempt every key, then surface the first failure.

        One permanently failing relay (for example a custody conflict or an
        invalid stored relay) must not block publication of the others. A
        failed key stays pending, so its dependents remain denied, and the
        first failure is re-raised after the rest were attempted so callers
        still observe the fault.
        """
        deadline = time.monotonic() + PUBLICATION_SECONDS
        failure: ServiceFault | OSError | None = None
        for key in keys:
            try:
                self.publish(key, deadline=deadline)
            except (ServiceFault, OSError) as error:
                if failure is None:
                    failure = error
        if failure is not None:
            raise failure

    def publish_due(self) -> None:
        """Resume source relays after interruption without retrying the source mutation."""
        with self.store.pools.control.begin() as connection:
            if not self.active(connection):
                return
            keys = (
                connection.execute(
                    text("""
                SELECT change_id FROM control.recovery_child_changes
                WHERE terminal_receipt IS NULL ORDER BY ordinal LIMIT :limit
            """),
                    {"limit": MAX_PUBLICATION_BATCH},
                )
                .scalars()
                .all()
            )
        self._publish_each(keys)


class ChildRelays:
    """Offer superseded child-task relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "child_change"

    def __init__(self, capture: ChildCapture) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._capture = capture

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays that a later relay or a marker replaced.

        The latest relay of a row stays until the row is closed. Then a marker
        replaces it. The latest delegation of an attempt stays until then too:
        later relays of the attempt don't repeat its provider revision, and the
        marker does. A row with a gap keeps every relay. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if not self._capture.active(connection):
            return RelayPage(Path(), (), None)
        profile = self._capture._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                    SELECT {_RELAY_COLUMNS},ordinal,{_CLOSED} AS seals
                    FROM control.recovery_child_changes c
                    WHERE c.ordinal>:after AND c.terminal_receipt IS NOT NULL
                        AND ({_SUPERSEDED} OR {_CLOSED} OR {_MARKED})
                    ORDER BY c.ordinal LIMIT :limit
                """),  # noqa: S608 -- fixed module predicates only.
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for row in rows:
            relay = self._capture._validate_relay(row, profile)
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
