"""Bind typed session changes to independent intent and terminal custody (ticket 47).

This is the shared foundation used by the worker, recovery and decision owners
for the ticket 47 session matrix. It mirrors ``ChildCapture``:

1. ``prepare`` reserves an independently durable, signed intent under the
   caller's owner lock before the owning SQL mutation runs.
2. ``save`` commits an immutable relay row in the same owning transaction, or,
   for a mandatory restriction whose custody is unavailable, a sticky gap row.
3. ``publish`` (after commit) obtains the signed terminal and records it.
4. ``require``/``require_change``/``require_history`` deny dependent fresh use
   until the terminal proof exists and authenticates.

Session records are signed with the existing ``recovery_journal_profile`` and
the provider work enrollment (decision 2): capture is active whenever that
profile is configured, the work enrollment exists, or a session gap exists, so
one stable job can never start captured and stop uncaptured. Records are
producer evidence only: they never grant ``session`` scope coverage, and
restored work stays quarantined. Only an installed supervisor stop observation
proves that a worker stopped; nothing here infers stopping from expiry,
revocation or interruption.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_journal import (
    AppendReceipt,
    JournalClient,
    SessionChangeCapsule,
    SessionChangeIntent,
    TransactionState,
    authority_completion_hash,
    session_change_binding,
    session_change_entities,
    session_change_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    ContinuationFacts,
    DecisionJobState,
    JobChannelState,
    JobRootLink,
    SessionChangePlan,
    SessionFamily,
    SessionOperation,
    SessionState,
    mandatory_rule,
)
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    ensure_work_enrollment,
    work_capture_profile,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

RELAY_BYTES = 32_768
# Relays are immutable and retained, so a cap on every row would become a
# lifetime cap on the agent's work. Only unpublished relays are bounded globally
# for ordinary work: the publication poll drains them once custody returns.
# Published relays are bounded by storage charging. Gaps never count here: they
# are sticky until ticket 49 reconciliation, so counting them would turn one
# custody outage into permanent agent-wide denial of ordinary work.
MAX_PENDING_RELAYS = 4096
# Session gaps need no separate global bound (ticket 46 decision 6). Every
# mandatory session operation changes an existing owning row (it requires a
# before state), the gap key is that row, and the PK keeps one gap per row, so
# gaps are bounded by the owning job and decision-job rows. A mandatory change
# therefore always commits its gap.
MAX_HISTORY_RELAYS = 4096
MAX_HISTORY_SUBJECTS = 1024
MAX_PUBLICATION_BATCH = 16
# ``publish_due`` pages past relays that keep failing, by ordinal, so a stuck
# prefix never blocks later relays. At most this many pages run per call.
MAX_PUBLICATION_PAGES = 16
CUSTODY_SECONDS = 0.75
PUBLICATION_SECONDS = 5.0
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 1 MiB is held.
MIN_RECLAIM_RELAYS = 32


def _transaction(profile: WorkCaptureProfile, change_id: str) -> str:
    value = profile.value
    return session_change_transaction_id(
        value.authorityRef,
        value.streamId,
        value.identity_epoch,
        value.serviceId,
        value.keyId,
        change_id,
    )


@dataclass(frozen=True)
class PreparedSession:
    """Keep the authenticated intent or the explicitly unresolved mandatory change.

    ``observed_capacity`` is set only when ``plan`` is a retained plan recovered
    for an exact retry whose aggregate capacity counters moved (decision 52).
    It holds the counters this attempt observed under its owner lock, so
    ``save`` can carry over only the change's own capacity delta.
    """

    plan: SessionChangePlan
    profile: WorkCaptureProfile | None
    receipt: AppendReceipt | None
    mandatory: bool
    observed_capacity: CapacityFacts | None = None

    @property
    def key(self) -> UUID:
        """Return the stable change identity to publish after the owning commit."""
        return UUID(self.plan.changeId)


def bind_session_quota(connection: Connection, prepared: PreparedSession | None) -> None:
    """Bind the reserved session intent as the quota owner of its owning transaction.

    Decision 54: every session change that charges storage (its relay) needs
    a quota owner while accounting capture is active, or the ordinary charge
    fails with ``journal_capture_pending`` and a mandatory one leaves a quota
    gap. The owner is the intent's transaction and binding, as
    ``bind_change_quota`` does for continued jobs. Binding is first-wins per
    transaction, so an owner bound earlier (D1, K1, W2) is kept. An
    unresolved mandatory change (no receipt) charges nothing and binds
    nothing: its session gap is the only record.
    """
    if prepared is None or prepared.receipt is None:
        return
    receipt = prepared.receipt
    bind_quota_owner(connection, UUID(receipt.transactionId), receipt.bindingSha256)


@dataclass(frozen=True)
class SessionRelay:
    """One authenticated relay row: its capsule, intent and optional terminal receipt."""

    capsule: SessionChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


@dataclass(frozen=True)
class JobChain:
    """The root and head of one stable job chain, as committed in this source.

    ``root`` is ready to place in a plan. ``head_hash`` is the latest published
    record of the chain (the record a new change names as ``parentHash``); it
    is ``None`` whenever any link is pending or gapped, or the job is
    uncaptured. ``head_generation`` is the channel generation that head binds.
    """

    root: JobRootLink
    head_hash: str | None
    head_generation: int | None

    @property
    def published(self) -> bool:
        """Report whether the whole chain, root through head, carries signed terminals."""
        return self.root.state == "published" and self.head_hash is not None

    def link(self) -> tuple[JobRootLink, str | None]:
        """Return ``(root, parentHash)`` for a plan that extends this chain."""
        return self.root, self.head_hash if self.published else None

    def require_published(self) -> None:
        """Deny an ordinary dependent use until the chain is fully published."""
        if self.root.state == "uncaptured":
            raise ServiceFault("worker_launch_capture_required", 409)
        if not self.published:
            raise ServiceFault("journal_capture_pending")


_RELAY_COLUMNS = "change_id,family,subject,profile_sha256,capsule,intent_receipt,terminal_receipt"
_ROOT_OPERATIONS: dict[str, Literal["job_continued", "decision_prepared"]] = {
    "job_continued": "job_continued",
    "decision_prepared": "decision_prepared",
}


class SessionCapture:
    """Capture owning session SQL without conferring live or restored authority."""

    def __init__(self, store: ControlStore) -> None:
        """Use the source role and recovery journal profile of the installed service."""
        self.store = store

    def active(self, connection: Connection) -> bool:
        """Keep a previously enrolled or degraded agent fail-closed after restart.

        This never reads the profile itself, so a removed or unreadable profile
        still leaves capture active: ordinary changes then fail closed and
        mandatory restrictions commit with a gap.
        """
        settings = self.store.settings
        if settings.kind != "agent":
            return False
        if settings.recovery_journal_profile is not None:
            return True
        return bool(
            connection.execute(
                text("""
            SELECT EXISTS(SELECT FROM control.recovery_work_enrollment)
                OR EXISTS(SELECT FROM control.recovery_session_gaps)
        """)
            ).scalar_one()
        )

    def enroll(self) -> None:
        """Pin the configured producer before an installed agent accepts work.

        Enrollment runs in its own transaction so its quota owner never binds
        inside an owner's transaction. A reservation without enrollment fails
        closed (ordinary changes are refused, mandatory ones record a gap).
        """
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            ensure_work_enrollment(
                self.store, connection, work_capture_profile(self.store, connection)
            )

    def _profile(self, connection: Connection, *, enrolled: bool = False) -> WorkCaptureProfile:
        """Authenticate the work capture profile; a reservation also needs its enrollment."""
        profile = work_capture_profile(self.store, connection)
        if (
            enrolled
            and connection.execute(
                text("SELECT 1 FROM control.recovery_work_enrollment WHERE singleton")
            ).scalar_one_or_none()
            is None
        ):
            raise ServiceFault("journal_profile_required")
        return profile

    @staticmethod
    def _scope(family: SessionFamily, subject: UUID) -> dict[str, Any]:
        return {"family": family, "subject": subject}

    def pending(self, connection: Connection, family: SessionFamily, subject: UUID) -> bool:
        """Check whether an owning session change still needs proof or reconciliation."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_session_gaps
                    WHERE family=:family AND subject=:subject)
                OR EXISTS(SELECT FROM control.recovery_session_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL)
            """),
                self._scope(family, subject),
            ).scalar_one()
        )

    def require(self, connection: Connection, family: SessionFamily, subject: UUID) -> None:
        """Require authenticated terminal proof of the latest change before fresh use."""
        if not self.active(connection):
            return
        if self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")
        # Authenticate the profile first: an active capture without a valid
        # profile denies even a row that has no relay yet.
        profile = self._profile(connection)
        latest = self._latest_row(connection, family, subject)
        if latest is not None:
            self._validate_relay(latest, profile)

    def _latest_row(self, connection: Connection, family: SessionFamily, subject: UUID) -> Any:
        """Return the newest relay row of one owning row, unauthenticated (callers validate it)."""
        return (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_session_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),  # noqa: S608 -- fixed module column list only.
                self._scope(family, subject),
            )
            .mappings()
            .one_or_none()
        )

    def latest_state(
        self, connection: Connection, family: SessionFamily, subject: UUID
    ) -> SessionState | None:
        """Return the latest published session state after requiring its proof."""
        self.require(connection, family, subject)
        if not self.active(connection):
            return None
        row = self._latest_row(connection, family, subject)
        if row is None:
            return None
        relay = self._validate_relay(row, self._profile(connection))
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        return relay.capsule.after

    def relays(
        self, connection: Connection, family: SessionFamily, subject: UUID
    ) -> list[SessionRelay]:
        """Return every retained, authenticated relay of one row in commit order (bounded).

        A reclaim keeps the first relay (the root) and the latest one, and may
        delete published relays between them (ticket 62).

        Pending relays are returned with ``terminal=None``; a relay that does not
        authenticate denies. More than ``MAX_HISTORY_RELAYS`` rows deny rather
        than silently returning a prefix.
        """
        if not self.active(connection):
            return []
        rows = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_session_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal LIMIT :limit
            """),  # noqa: S608 -- fixed module column list only.
                self._scope(family, subject) | {"limit": MAX_HISTORY_RELAYS + 1},
            )
            .mappings()
            .all()
        )
        if len(rows) > MAX_HISTORY_RELAYS:
            raise ServiceFault("journal_capacity_exceeded", 429)
        if not rows:
            return []
        profile = self._profile(connection)
        return [self._validate_relay(row, profile) for row in rows]

    def chain(
        self, connection: Connection, family: Literal["worker_jobs", "decision_jobs"], job: UUID
    ) -> JobChain | None:
        """Resolve a chain rooted by a session change (K1 or D1), or ``None``.

        The first relay of a K1- or D1-rooted chain is its root. ``None`` means
        the job has no session-change root here; ``job_root`` then falls back
        to ticket 31's first launch for capability jobs.
        """
        history = self.relays(connection, family, job)
        if not history or history[0].capsule.plan.operation not in _ROOT_OPERATIONS:
            return None
        first = history[0]
        origin = _ROOT_OPERATIONS[first.capsule.plan.operation]
        if any(relay.capsule.plan.operation in _ROOT_OPERATIONS for relay in history[1:]) or any(
            relay.capsule.plan.root is None for relay in history[1:]
        ):
            # One stable job has exactly one root (decision 3).
            raise ServiceFault("journal_conflict", 409)
        if first.terminal is None:
            root = JobRootLink(origin=origin, state="pending", recordHash=first.intent.recordHash)
            return JobChain(root, None, None)
        last = history[-1]
        # ``pending`` covers both a relay without its terminal and a sticky gap.
        complete = not self.pending(connection, family, job) and last.terminal is not None
        root = JobRootLink(
            origin=origin,
            state="published" if complete else "pending",
            recordHash=first.terminal.recordHash,
        )
        if not complete or last.terminal is None:
            return JobChain(root, None, None)
        return JobChain(root, last.terminal.recordHash, _generation(last.capsule.after))

    def finished_decision(
        self, connection: Connection, job: UUID, state: DecisionJobState
    ) -> SessionOperation | None:
        """Return the close that the marker of a finished decision job proves, or ``None``.

        The marker (ticket 62) replaces the D1 root and the close. It keeps the
        hash of the recorded state, so the current row must still describe that
        exact state.
        """
        profile = self._profile(connection)
        marker = retained_head(
            connection,
            "session_change",
            job,
            profile.value,
            lambda key: _transaction(profile, str(key)),
        )
        if marker is None:
            return None
        # PostgreSQL made the hash from its own text form of the state.
        current = connection.execute(
            text("SELECT encode(sha256(convert_to(CAST(:state AS jsonb)::text,'UTF8')),'hex')"),
            {"state": state.model_dump_json()},
        ).scalar_one()
        facts = marker.facts or {}
        if facts.get("afterSha256") != current:
            raise ServiceFault("journal_conflict", 409)
        operation: SessionOperation = facts["operation"]
        return operation

    def require_history(
        self, connection: Connection, subjects: list[tuple[SessionFamily, UUID]]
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
        selected = {
            "families": [family for family, _ in subjects],
            "subjects": [str(subject) for _, subject in subjects],
        }
        gap = connection.execute(
            text("""
                SELECT EXISTS(SELECT FROM control.recovery_session_gaps g
                    JOIN unnest(CAST(:families AS text[]),CAST(:subjects AS uuid[]))
                        AS wanted(family,subject)
                    ON g.family=wanted.family AND g.subject=wanted.subject)
            """),
            selected,
        ).scalar_one()
        if gap:
            raise ServiceFault("journal_capture_pending")
        rows = (
            connection.execute(
                text(f"""
                SELECT {", ".join("c." + name for name in _RELAY_COLUMNS.split(","))}
                FROM control.recovery_session_changes c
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
        if not rows:
            return
        profile = self._profile(connection)
        for row in rows:
            if self._validate_relay(row, profile).terminal is None:
                raise ServiceFault("journal_capture_pending")

    def prepare(
        self,
        connection: Connection,
        operation: SessionOperation,
        subject: UUID,
        key: UUID,
        before: SessionState | None,
        *,
        root: JobRootLink | None = None,
        parent_hash: str | None = None,
        continuation: ContinuationFacts | None = None,
        proposal: SessionState | None = None,
        deadline: float | None = None,
    ) -> PreparedSession | None:
        """Reserve under the caller's owner lock with a short custody deadline.

        Mandatory operations (interruption, lost decision close) are prepared
        as mandatory by their frozen rule; callers never choose the flag. For a
        mandatory change a custody failure returns an unresolved preparation so
        the restriction still commits with a durable gap. An ordinary change is
        refused when custody is unavailable, when its row has a pending change
        or gap, or at ``MAX_PENDING_RELAYS``; the legacy state stays unchanged.
        ``None`` means capture is inactive and the owner keeps legacy behaviour.

        A mandatory change runs its reads and its reservation inside a
        savepoint: a database error there rolls back only the savepoint, so the
        owner can still commit the restriction with its gap instead of losing
        the whole transaction.
        """
        if not self.active(connection):
            return None
        mandatory = mandatory_rule(operation) == "always"
        custody_deadline = time.monotonic() + CUSTODY_SECONDS
        if deadline is not None:
            custody_deadline = min(custody_deadline, deadline)
        try:
            plan = SessionChangePlan(
                operation=operation,
                changeId=str(key),
                subjectId=str(subject),
                mandatory=mandatory,
                root=root,
                parentHash=parent_hash,
                continuation=continuation,
                before=before,
                proposal=proposal,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            with connection.begin_nested() if mandatory else nullcontext():
                return self._reserve(connection, plan, custody_deadline)
        except ServiceFault, OSError, SQLAlchemyError:
            if not mandatory:
                raise
            return PreparedSession(plan, None, None, True)

    def _reserve(
        self, connection: Connection, plan: SessionChangePlan, custody_deadline: float
    ) -> PreparedSession:
        """Check the row and reserve the intent; every failure propagates to ``prepare``."""
        mandatory, subject, proposal = plan.mandatory, UUID(plan.subjectId), plan.proposal
        if time.monotonic() >= custody_deadline:
            raise ServiceFault("journal_unavailable")
        if not mandatory:
            self.require(connection, plan.family, subject)
            # Only ordinary work is refused at capacity. A mandatory change
            # skips this check so a capacity refusal can never mint a gap.
            if self._pending_count(connection) >= MAX_PENDING_RELAYS:
                raise ServiceFault("journal_capacity_exceeded", 429)
        profile = self._profile(connection, enrolled=True)
        intent = SessionChangeIntent(
            transactionId=_transaction(profile, plan.changeId),
            bindingSha256=session_change_binding(plan),
            scopes=plan.scopes,
            entities=session_change_entities(plan),
            plan=plan,
        )
        with JournalClient(profile.path, deadline=custody_deadline) as client:
            if proposal is not None:
                original = self._original_proposal(client, intent)
                if original is not None:
                    return PreparedSession(original[0], profile, original[1], mandatory)
            try:
                receipt = client.reserve_session_change(intent)
            except ServiceFault as error:
                if error.code != "journal_conflict":
                    raise
                # Decision 52: an exact retry whose only difference is the
                # agent-wide capacity counters reuses its retained intent.
                retained = self._retained_retry(client, intent)
                return PreparedSession(
                    retained[0], profile, retained[1], mandatory, _observed_capacity(plan)
                )
        return PreparedSession(plan, profile, receipt, mandatory)

    @staticmethod
    def _pending_count(connection: Connection) -> int:
        """Count unpublished relays only; published relays and gaps never count."""
        return int(
            connection.execute(
                text("""
                SELECT count(*) FROM control.recovery_session_changes
                WHERE terminal_receipt IS NULL
            """)
            ).scalar_one()
        )

    @staticmethod
    def _original_proposal(
        client: JournalClient, intent: SessionChangeIntent
    ) -> tuple[SessionChangePlan, AppendReceipt] | None:
        """Recover the first clocks and IDs after an interrupted pre-SQL transition."""
        try:
            retained = client.read_transaction(intent.transactionId)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return None
            raise
        if (
            not isinstance(retained, TransactionState)
            or retained.sessionPlan is None
            or retained.sessionPlan.proposal is None
            or retained.sessionPlan.model_dump(exclude={"proposal"})
            != intent.plan.model_dump(exclude={"proposal"})
            or retained.terminalReceipt is not None
        ):
            raise ServiceFault("journal_conflict", 409)
        return retained.sessionPlan, retained.intentReceipt

    @staticmethod
    def _retained_retry(
        client: JournalClient, intent: SessionChangeIntent
    ) -> tuple[SessionChangePlan, AppendReceipt]:
        """Recover the pending plan of an exact retry whose capacity counters moved.

        A change key is fixed by the job, generation and session (or the
        consumed checkpoint), but the signed before state also holds the
        agent-wide ``work_capacity`` counters, which other jobs may move after a
        failed owning SQL attempt. The retained plan is reused only when it is
        still pending and equals the new plan in every other field: the job,
        session, task and chain facts are job-local and must hold exactly.
        Anything else stays ``journal_conflict`` (fail closed: an ordinary
        change is refused and a mandatory one records its gap).
        """
        conflict = ServiceFault("journal_conflict", 409)
        if _observed_capacity(intent.plan) is None:
            raise conflict
        try:
            retained = client.read_transaction(intent.transactionId)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                raise conflict from None
            raise
        if (
            not isinstance(retained, TransactionState)
            or retained.state != "pending"
            or retained.terminalReceipt is not None
            or retained.sessionPlan is None
            or retained.sessionPlan.proposal is not None
            or _observed_capacity(retained.sessionPlan) is None
            or _without_capacity(retained.sessionPlan) != _without_capacity(intent.plan)
            or retained.intentReceipt.transactionId != intent.transactionId
            or retained.intentReceipt.bindingSha256 != session_change_binding(retained.sessionPlan)
        ):
            raise conflict
        return retained.sessionPlan, retained.intentReceipt

    def retain_gap(
        self, connection: Connection, family: SessionFamily, subject: UUID, key: UUID
    ) -> None:
        """Keep an unresolved mandatory change visible after the source commits."""
        connection.execute(
            text("""
                INSERT INTO control.recovery_session_gaps(family,subject,first_change_id)
                VALUES(:family,:subject,:change) ON CONFLICT DO NOTHING
            """),
            self._scope(family, subject) | {"change": key},
        )

    def save(
        self, connection: Connection, prepared: PreparedSession | None, after: SessionState
    ) -> None:
        """Commit an immutable relay or durable gap within the owning transaction."""
        if prepared is None:
            return
        plan, profile, receipt = prepared.plan, prepared.profile, prepared.receipt
        subject, key = UUID(plan.subjectId), UUID(plan.changeId)
        try:
            if prepared.observed_capacity is not None:
                after = _rebased_after(plan, prepared.observed_capacity, after)
            # Validate even an unresolved mandatory result so a gap cannot hide
            # a regressing or capacity-releasing change behind "mandatory".
            plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        if profile is None or receipt is None:
            self.retain_gap(connection, plan.family, subject, key)
            return
        try:
            capsule = SessionChangeCapsule(intentHash=receipt.recordHash, plan=plan, after=after)
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        # Decision 54: the relay's storage charge always has a quota owner. A
        # mandatory change keeps ``safety``: with custody its quota change is
        # reserved as a mandatory restriction, and without it the quota gap
        # never blocks the restriction from committing.
        bind_session_quota(connection, prepared)
        try:
            with connection.begin_nested() if prepared.mandatory else nullcontext():
                from mycelial.services.store import charge

                charge(connection, RELAY_BYTES, 0, safety=prepared.mandatory, admission=False)
                connection.execute(
                    text("""
                        INSERT INTO control.recovery_session_changes
                            (change_id,family,subject,profile_sha256,mutation_xid,capsule,
                             intent_receipt)
                        VALUES(:change,:family,:subject,:digest,pg_current_xact_id()::text,
                            CAST(:capsule AS jsonb),CAST(:intent AS jsonb))
                    """),
                    self._scope(plan.family, subject)
                    | {
                        "change": key,
                        "digest": profile.sha256,
                        "capsule": capsule.model_dump_json(),
                        "intent": receipt.model_dump_json(),
                    },
                )
        except ServiceFault, SQLAlchemyError:
            if not prepared.mandatory:
                raise
            self.retain_gap(connection, plan.family, subject, key)

    @staticmethod
    def _validate_relay(row: Any, profile: WorkCaptureProfile) -> SessionRelay:
        """Authenticate a relay row's receipts, profile, identity and binding, or deny.

        It refuses (``journal_capture_pending``) a row whose capsule or receipts
        don't parse, whose receipts aren't signed by the profile's custodian,
        whose profile, change, family or subject differ from the capsule, whose
        intent isn't this plan's binding, or whose terminal isn't the commit of
        that exact intent and capsule.
        """
        try:
            capsule = SessionChangeCapsule.model_validate(row["capsule"])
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
            row["profile_sha256"] != profile.sha256
            or str(row["change_id"]) != capsule.plan.changeId
            or row["family"] != capsule.plan.family
            or str(row["subject"]) != capsule.plan.subjectId
            or intent.phase != "intent"
            or intent.transactionId != _transaction(profile, capsule.plan.changeId)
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
        return SessionRelay(capsule, intent, terminal)

    def _load(
        self, connection: Connection, key: UUID
    ) -> tuple[WorkCaptureProfile, SessionRelay] | None:
        """Return the authenticated relay of one change key, or ``None`` if none committed."""
        row = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_session_changes WHERE change_id=:change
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

    def _load_exact(
        self, connection: Connection, key: UUID
    ) -> tuple[WorkCaptureProfile, SessionRelay] | None:
        """Like ``_load``, but deny a key that committed as a gap instead of a relay."""
        result = self._load(connection, key)
        if (
            result is None
            and connection.execute(
                text("SELECT 1 FROM control.recovery_session_gaps WHERE first_change_id=:key"),
                {"key": key},
            ).scalar_one_or_none()
            is not None
        ):
            raise ServiceFault("journal_capture_pending")
        return result

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        """Publish a committed relay and never repeat the underlying mutation.

        Call this after the owning commit and before acknowledging the change,
        returning a new channel or dispatching a process. Retrying it only
        reports the historical commit; it never reruns code, re-issues a
        channel or releases a hold.
        """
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
                    UPDATE control.recovery_session_changes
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

    def relay(self, connection: Connection, key: UUID) -> SessionRelay | None:
        """Return the authenticated relay of one change key, without custody I/O.

        ``None`` means no relay with this key was committed here (or capture is
        inactive). A gapped key denies with ``journal_capture_pending``, and a
        relay that does not authenticate denies; a pending relay is returned
        with ``terminal=None`` so the caller can publish it first.
        """
        if not self.active(connection):
            return None
        result = self._load_exact(connection, key)
        return None if result is None else result[1]

    def require_change(self, connection: Connection, key: UUID, *, required: bool = False) -> None:
        """Verify a retained change before exposing its result, or permit legacy state."""
        if not required and not self.active(connection):
            return
        result = self._load_exact(connection, key)
        if (result is None and required) or (result is not None and result[1].terminal is None):
            raise ServiceFault("journal_capture_pending")

    def publish_scope(self, family: SessionFamily, subject: UUID) -> None:
        """Resume a bounded set of committed but unacknowledged changes of one row."""
        with self.store.pools.control.begin() as connection:
            keys = (
                connection.execute(
                    text("""
                    SELECT change_id FROM control.recovery_session_changes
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

        One permanently failing relay must not block publication of the others.
        A failed key stays pending, so its dependents remain denied, and the
        first failure is re-raised after the rest were attempted.
        """
        failure = self._attempt_each(keys, time.monotonic() + PUBLICATION_SECONDS)
        if failure is not None:
            raise failure

    def _attempt_each(self, keys: Sequence[UUID], deadline: float) -> ServiceFault | OSError | None:
        """Attempt every key within one deadline and return the first failure, if any."""
        failure: ServiceFault | OSError | None = None
        for key in keys:
            try:
                self.publish(key, deadline=deadline)
            except (ServiceFault, OSError) as error:
                if failure is None:
                    failure = error
        return failure

    def publish_due(self) -> None:
        """Resume source relays after interruption without retrying the source mutation.

        Pending relays are read in ordinal pages of ``MAX_PUBLICATION_BATCH``,
        each page after the last ordinal of the previous one, so relays that
        keep failing never block later ones. A call runs at most
        ``MAX_PUBLICATION_PAGES`` pages, and stops early once a page used its
        whole publication deadline (custody is slow, so later pages wait for
        the next poll). Failed relays stay pending and their dependents stay
        denied; the first failure is re-raised after every page ran.
        """
        failure: ServiceFault | OSError | None = None
        after = 0
        for _ in range(MAX_PUBLICATION_PAGES):
            with self.store.pools.control.begin() as connection:
                if not self.active(connection):
                    return
                rows = (
                    connection.execute(
                        text("""
                    SELECT change_id,ordinal FROM control.recovery_session_changes
                    WHERE terminal_receipt IS NULL AND ordinal > :after
                    ORDER BY ordinal LIMIT :limit
                """),
                        {"after": after, "limit": MAX_PUBLICATION_BATCH},
                    )
                    .mappings()
                    .all()
                )
            deadline = time.monotonic() + PUBLICATION_SECONDS
            error = self._attempt_each([row["change_id"] for row in rows], deadline)
            if failure is None:
                failure = error
            if len(rows) < MAX_PUBLICATION_BATCH or time.monotonic() >= deadline:
                break
            after = int(rows[-1]["ordinal"])
        if failure is not None:
            raise failure


# The three rules of ``control.reclaim_relay_rows`` for a published relay.
_SUPERSEDED = """
    (EXISTS(SELECT FROM control.recovery_session_changes r
        WHERE r.family=c.family AND r.subject=c.subject AND r.ordinal<c.ordinal)
    AND EXISTS(SELECT FROM control.recovery_session_changes n
        WHERE n.family=c.family AND n.subject=c.subject
            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_session_changes p
        WHERE p.family=c.family AND p.subject=c.subject
            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
    AND NOT EXISTS(SELECT FROM control.recovery_session_gaps g
        WHERE g.family=c.family AND g.subject=c.subject))
"""
_FINISHED = """
    (c.family='decision_jobs'
    AND c.capsule#>>'{plan,operation}' IN ('decision_closed','decision_reconciled')
    AND EXISTS(SELECT FROM control.decision_jobs j
        WHERE j.job_id=c.subject AND NOT j.occupied
            AND j.job->>'state'='stopped' AND j.session->>'state'='revoked')
    AND NOT EXISTS(SELECT FROM control.recovery_session_changes o
        WHERE o.family=c.family AND o.subject=c.subject
            AND (o.ordinal>c.ordinal OR o.terminal_receipt IS NULL))
    AND NOT EXISTS(SELECT FROM control.recovery_session_gaps g
        WHERE g.family=c.family AND g.subject=c.subject))
"""
_MARKED = """
    (c.family='decision_jobs' AND EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='session_change' AND s.subject=c.subject
            AND s.head_ordinal>c.ordinal))
"""


class SessionRelays:
    """Offer the relays that no reader of a job needs to the reclaimer (ticket 62)."""

    kind: RelayKind = "session_change"

    def __init__(self, capture: SessionCapture) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._capture = capture

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays between a root and a head, and finished decision jobs.

        The first relay of a row is the root that each later plan names, and the
        latest proves the current state. Both stay, except for a decision job that
        stopped and freed its slot: one marker replaces its last relay, and the
        older ones go after that. A row with a gap keeps every relay. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if not self._capture.active(connection):
            return RelayPage(Path(), (), None)
        profile = self._capture._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                    SELECT {_RELAY_COLUMNS},ordinal,{_FINISHED} AS seals
                    FROM control.recovery_session_changes c
                    WHERE c.ordinal>:after AND c.terminal_receipt IS NOT NULL
                        AND ({_SUPERSEDED} OR {_FINISHED} OR {_MARKED})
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


def _observed_capacity(plan: SessionChangePlan) -> CapacityFacts | None:
    """Return the aggregate counters a plan binds before its change, if it binds any."""
    if isinstance(plan.before, JobChannelState):
        return plan.before.capacity
    if plan.continuation is not None:
        return plan.continuation.beforeCapacity
    return None


def _without_capacity(plan: SessionChangePlan) -> dict[str, Any]:
    """Dump a plan without its agent-wide capacity counters, for the decision 52 match."""
    data = plan.model_dump(mode="json")
    before = data.get("before")
    if isinstance(before, dict):
        before.pop("capacity", None)
    continuation = data.get("continuation")
    if isinstance(continuation, dict):
        continuation.pop("beforeCapacity", None)
    return data


def _rebased_after(
    plan: SessionChangePlan, observed: CapacityFacts, after: SessionState
) -> SessionState:
    """Carry this change's own capacity delta onto the retained plan's counters.

    ``observed`` and ``after.capacity`` are both read under this attempt's
    owner lock, so their difference is exactly this change's effect. The
    recorded after state applies that difference to the counters the retained
    plan observed, and ``validate_completion`` then checks the delta against
    the operation rule (an interruption moves nothing, a stop releases exactly
    one hold). A negative result is refused by the closed counter type.
    """
    retained = _observed_capacity(plan)
    if retained is None or not isinstance(after, JobChannelState):
        raise ValueError("session_capacity_rebase")
    shifted = {
        name: getattr(retained, name) + getattr(after.capacity, name) - getattr(observed, name)
        for name in ("pending", "running", "returnReserved")
    }
    try:
        capacity = CapacityFacts.model_validate(shifted)
        return JobChannelState.model_validate(
            after.model_dump() | {"capacity": capacity.model_dump()}
        )
    except ValidationError:
        raise ValueError("session_capacity_rebase") from None


def _generation(state: SessionState) -> int:
    """Return the channel generation a state binds (checkpoints bind their job's)."""
    return state.generation
