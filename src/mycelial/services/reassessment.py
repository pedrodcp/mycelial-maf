"""Drive durable local goal checks; event content never carries management authority.

Installed controllers call tick at least once a second and after reconnect. The
SQL-only assessment adapter reads trusted local facts; it must not do I/O, execute
peer code or treat an event payload as permission. Planning and remote work run
outside these transactions. This is an explicit compatibility seam, not a default
production controller or an externally configurable callback.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4, uuid5

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.planning import PlanningStore
from mycelial.services.recovery_delivery_change_types import (
    InboxReceiptState,
    ProcessingFacts,
    delivery_change_key,
)
from mycelial.services.recovery_delivery_changes import (
    DeliveryHead,
    observe_queue,
    storage_quota_change,
)
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota_after_commit,
    quota_change_id,
    require_storage_quota,
)
from mycelial.services.recovery_records import local_record_deadline, require_record
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge
from mycelial.services.work import digest

if TYPE_CHECKING:
    from mycelial.services.goal_outcomes import GoalOutcomeStore
    from mycelial.services.recovery_delivery_change_types import DeliveryState
    from mycelial.services.recovery_delivery_changes import DeliveryCapture

# The closed names of the bound that expired an event (P3), as recorded.
ExpiredBound = Literal["content_removed", "history_bound", "expires_at"]


class _KeepSlotHeld(Exception):
    """Roll back an expiry's slot release when its relay fell back to a gap."""


def _lock_storage(connection: Connection) -> None:
    """Take the global storage lock before the delivery counters (the receive order)."""
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))


def _relay_written(connection: Connection, key: UUID) -> bool:
    """Report whether ``save`` wrote the relay of ``key`` rather than a gap."""
    return (
        connection.execute(
            text("SELECT 1 FROM control.recovery_delivery_changes WHERE change_id=:change"),
            {"change": key},
        ).scalar_one_or_none()
        is not None
    )


def _expiry_head(
    connection: Connection, capture: DeliveryCapture, receipt: UUID, key: UUID
) -> DeliveryHead | None:
    """Read the receipt's published head for P3, or ``None`` when it has none.

    An unadopted, pending or gapped receipt, an unreadable profile or a
    failed read all mean the expiry cannot name a parent (decision 24). The
    read runs in a savepoint, so a database error never aborts the mandatory
    transaction.
    """
    try:
        with connection.begin_nested():
            return capture.head(connection, "inbox", receipt, missed=key)
    except ServiceFault, OSError, SQLAlchemyError:
        return None


def _require_woken_delivery(
    connection: Connection, capture: DeliveryCapture, evaluation: UUID
) -> None:
    """Deny an evaluation woken by an event whose P2 terminal is not yet published.

    ``ingest`` (P2) wakes or reuses a pending evaluation and links it in
    ``goal_events`` in the same transaction that commits the receipt's
    ``event_ingested`` relay; the terminal is published only after commit.
    A tick, outcome check or planning retry in that window would otherwise
    use the woken evaluation before the routing proof exists (decision 36).

    The check is one indexed query over the bounded unpublished inbox relays
    and the inbox gaps, probing ``goal_events`` by its primary key, so it
    never scans or truncates the evaluation's event history. Any unpublished
    relay or sticky gap on a waking receipt denies with
    ``journal_capture_pending``: the poll publishes the relay, while a gap
    stays denied until ticket 49. A receipt with no relay passed P2 while
    capture was inactive (legacy), because an active P2 always commits its
    relay or rolls back. A published terminal was authenticated by
    ``publish`` before it was recorded, and the relay trigger refuses any
    later change to it. Inactive capture keeps the legacy behaviour.

    The check is atomic with the caller's use (decision 39): the storage lock
    and the evaluation row lock are taken before the query and held until the
    caller's transaction ends, so no P2 can link another event to this
    evaluation between the check and the use in that transaction. Once the
    evaluation leaves ``pending`` (claimed or done), P2 never links it again
    (``_require_pending_link``), so a planning retry and the planning that
    follows a tick see a frozen set of waking events.
    """
    if not capture.active(connection):
        return
    # Decision 39: make the check and the use atomic. P2 links an event to an
    # evaluation only while it holds the storage lock (it charges before the
    # ``goal_events`` insert and re-checks the evaluation under that lock), so
    # holding the same lock here, in the global order storage before
    # evaluation, excludes every concurrent link until this transaction ends.
    # A P2 that committed first is seen by the guard query below (a new
    # statement snapshot under READ COMMITTED); a later P2 waits and then
    # refuses to link an evaluation that is no longer pending. The row lock
    # keeps the evaluation itself stable for the caller; it is the same lock
    # the tick's ``SET holder`` takes, so it adds no new conflict.
    _lock_storage(connection)
    connection.execute(
        text(
            "SELECT 1 FROM control.goal_evaluations WHERE evaluation_id=:evaluation "
            "FOR NO KEY UPDATE"
        ),
        {"evaluation": evaluation},
    )
    blocked = connection.execute(
        text("""
            SELECT 1 FROM control.goal_events g
            WHERE g.evaluation_id=:evaluation AND g.receipt_id IN (
                SELECT row_id FROM control.recovery_delivery_changes
                WHERE family='inbox' AND terminal_receipt IS NULL
                UNION ALL
                SELECT row_id FROM control.recovery_delivery_gaps WHERE family='inbox')
            LIMIT 1
        """),
        {"evaluation": evaluation},
    ).scalar_one_or_none()
    if blocked is not None:
        raise ServiceFault("journal_capture_pending")


def _require_pending_link(connection: Connection, evaluation: UUID) -> None:
    """Refuse to link an event to an evaluation that a tick already claimed (P2).

    ``_wake`` reads the goal's pending evaluation without a lock, so a tick
    can claim or finish it before this P2 links its event. The storage lock
    is taken here (``charge`` already holds it; taking it again is a no-op),
    after every tick that held it has committed, so this statement sees the
    evaluation's current state. An evaluation that left ``pending`` (claimed
    for planning or done) is never linked: the use that started without this
    event is not extended by it after the fact (decision 39). The refusal rolls back
    the routing; the event stays pending and held, and the next ingest wakes
    a fresh evaluation. Only active capture uses this check.
    """
    _lock_storage(connection)
    current = connection.execute(
        text("SELECT state FROM control.goal_evaluations WHERE evaluation_id=:evaluation"),
        {"evaluation": evaluation},
    ).scalar_one_or_none()
    if current != "pending":
        raise ServiceFault("journal_capture_pending")


def _processed_state(
    before: DeliveryState,
    connection: Connection,
    principal: UUID,
    processing: dict[str, Any],
    quota: str | None,
) -> InboxReceiptState:
    """Build the processed receipt state committed by P2 or P3 from its published head.

    The identity facts (digests, sequence, original ``receivedAt`` and
    ``historyDeleteBy``, origin) are copied unchanged from the head. The
    queue facts are observed after this transaction's own release (delta
    ``-1``) under the storage lock. An inconsistent head is refused.
    """
    if not isinstance(before, InboxReceiptState):
        raise ServiceFault("journal_invalid_request", 400)
    queue = observe_queue(connection, principal, "inbox", -1)
    expired = processing["route"] == "expiry"
    try:
        return InboxReceiptState.model_validate(
            before.model_dump()
            | {
                "state": "processed",
                "disposition": "expired_content" if expired else before.disposition,
                "processing": ProcessingFacts.model_validate(processing),
                "queue": queue,
                "quotaChangeId": quota,
            }
        )
    except ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


class GoalController:
    """Coalesce scheduling only, retaining every event and charged attempt durably."""

    def __init__(
        self,
        planner: PlanningStore,
        identity: AuthenticatedIdentity,
        *,
        needs_revision: Callable[[Connection, UUID, dict[str, Any] | None], bool] | None = None,
        outcomes: GoalOutcomeStore | None = None,
    ) -> None:
        """Install owner authority and an optional SQL-only current-facts assessment."""
        self.planner, self.identity = planner, identity
        self.store, self.goals = planner.store, planner.goals
        if outcomes is not None and outcomes.planner is not planner:
            raise ValueError("outcome_planner_binding_required")
        self.needs_revision, self.outcomes = needs_revision, outcomes

    def watch(self, goal: UUID, *, interval_seconds: int = 60) -> None:
        """Install bounded periodic checks without granting permission to pursue a goal."""
        if type(interval_seconds) is not int or not 1 <= interval_seconds <= 86400:
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            retained = connection.execute(
                text("SELECT interval_seconds FROM control.goal_watches WHERE goal_id=:goal"),
                {"goal": goal},
            ).scalar_one_or_none()
            operation = uuid5(goal, "goal-watch")
            if retained is None:
                bind_quota_owner(connection, operation, digest(interval_seconds))
                charge(connection, 1024, 0)
            elif retained == interval_seconds:
                publish_storage_quota_after_commit(self.store, connection, operation)
                return
            else:
                require_storage_quota(self.store, connection, operation)
            connection.execute(
                text(
                    "INSERT INTO control.goal_watches VALUES "
                    "(:goal,:seconds,clock_timestamp()+make_interval(secs=>:seconds)) "
                    "ON CONFLICT(goal_id) DO UPDATE SET interval_seconds=:seconds"
                ),
                {"goal": goal, "seconds": interval_seconds},
            )

    def subscribe(self, goal: UUID, principal: UUID, source: str, type_ref: dict[str, str]) -> None:
        """Bind relevance to an exact registered publisher, never a payload-selected goal."""
        if (
            not source
            or len(source) > 256
            or set(type_ref) != {"name", "version"}
            or any(not value or len(value) > 256 for value in type_ref.values())
        ):
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            params = dict(goal=goal, principal=principal, source=source, **type_ref)
            grant = connection.execute(
                text(
                    "SELECT 1 FROM control.event_sources WHERE principal_id=:principal "
                    "AND source_id=:source AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one_or_none()
            if grant is None:
                raise ServiceFault("forbidden", 403)
            count = connection.execute(
                text("SELECT count(*) FROM control.goal_event_sources WHERE goal_id=:goal"), params
            ).scalar_one()
            if count >= 64:
                raise ServiceFault("subscription_limit", 429)
            fanout = connection.execute(
                text(
                    "SELECT count(*) FROM control.goal_event_sources WHERE principal_id=:principal "
                    "AND source_id=:source AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one()
            if fanout >= 64:
                raise ServiceFault("subscription_limit", 429)
            exists = connection.execute(
                text(
                    "SELECT 1 FROM control.goal_event_sources WHERE goal_id=:goal "
                    "AND principal_id=:principal AND source_id=:source "
                    "AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one_or_none()
            binding = digest([str(principal), source, type_ref])
            operation = uuid5(goal, f"goal-subscribe:{binding}")
            if exists is not None:
                publish_storage_quota_after_commit(self.store, connection, operation)
                return
            bind_quota_owner(connection, operation, binding)
            charge(connection, 2048, 0)
            connection.execute(
                text(
                    "INSERT INTO control.goal_event_sources VALUES "
                    "(:goal,:principal,:source,:name,:version)"
                ),
                params,
            )

    def _evaluation_quota(
        self,
        connection: Connection,
        creation: UUID | None,
        event: UUID | None,
        *,
        publish: bool = False,
    ) -> None:
        if not self.store.accounting.active(connection):
            return
        if creation is None and event is None:
            # Older evaluations have no owner link. Keep pending storage proof
            # from supplying authority through that legacy row.
            self.store.require_quota_publication(connection)
            return
        instance = UUID(self.store.settings.instance_id)
        for operation in dict.fromkeys((creation, event)):
            if operation is None:
                continue
            key = quota_change_id(operation, instance, "storage", instance)
            # The relay may already be reclaimed; then custody must hold it.
            if self.store.accounting.absent(connection, key):
                self.store.accounting.require_change(connection, key, required=True)
                continue
            if publish:
                publish_storage_quota_after_commit(self.store, connection, operation)
            else:
                self.store.accounting.require_change(connection, key)

    def _wake(
        self,
        connection: Connection,
        goal: UUID,
        *,
        operation: UUID | None = None,
        publish_existing: bool = False,
    ) -> UUID:
        latest = connection.execute(
            text(
                "SELECT evaluation_id,state,quota_operation_id,quota_event_operation_id "
                "FROM control.goal_evaluations "
                "WHERE goal_id=:goal "
                "ORDER BY (state='pending') DESC,created_at DESC,evaluation_id DESC LIMIT 1"
            ),
            {"goal": goal},
        ).one_or_none()
        if latest is not None and latest.state == "pending":
            self._evaluation_quota(
                connection,
                latest.quota_operation_id,
                latest.quota_event_operation_id,
                publish=publish_existing,
            )
            return UUID(str(latest.evaluation_id))
        predecessor = latest.evaluation_id if latest is not None else "first"
        owner = operation or uuid5(goal, f"goal-wake:{predecessor}")
        bind_quota_owner(connection, owner)
        captured = self.store.accounting.active(connection)
        identifier = (
            UUID(bytes=uuid5(goal, f"goal-evaluation:{owner}").bytes, version=4)
            if captured
            else uuid4()
        )
        charge(connection, 1024, 0)
        connection.execute(
            text(
                "INSERT INTO control.goal_evaluations"
                "(evaluation_id,goal_id,state,quota_operation_id) "
                "VALUES (:id,:goal,'pending',:operation)"
            ),
            {"id": identifier, "goal": goal, "operation": owner if captured else None},
        )
        return identifier

    def wake(self, goal: UUID) -> UUID:
        """Schedule a trusted local hint; this consumes no revision or request allowance."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            return self._wake(connection, goal, publish_existing=True)

    def ingest(self) -> bool:
        """Route or expire one retained event in receipt order (ticket 48 P2 and P3).

        One ordinary transaction selects the oldest pending event receipt under
        ``SKIP LOCKED`` (decision 9: that in-transaction claim gets no record),
        decides whether it expired, and commits either its routing (P2) or its
        expiry (P3) together with the delivery capture evidence. While
        delivery capture is inactive the legacy behaviour is unchanged.

        - P2 (ordinary, ``event_ingested``): the V1 (or X1) terminal of the
          receipt is required before any goal is woken, the intent is reserved
          before the first SQL mutation, and the relay commits with the owning
          SQL. Without custody the transaction is refused and the event stays
          ``pending`` and keeps its slot.
        - P3 (mandatory, ``event_expired``): the expiry always commits. When
          custody or the receipt's published head is unavailable it commits
          with a sticky gap (decision 24) and the inbox slot stays held, so
          queue reuse never runs ahead of the missing proof (decision 25;
          ticket 49 reconciles the counter when it closes gaps).

        The terminal is published after commit and before this returns, i.e.
        before the woken goals or the released slot are used. Records keep only
        UUIDs, digests, closed states, queue deltas and the original clocks of
        the receipt; event bodies and publisher strings never enter them.
        Authorization (``_manage``) runs first, as before.
        """
        capture = self.store.delivery_changes
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            row = (
                connection.execute(
                    text(
                        "SELECT i.receipt_id,i.principal_id,i.source_id,i.receipt,"
                        "i.history_delete_by,p.body "
                        "FROM control.inbox i LEFT JOIN payload.deliveries p "
                        "ON p.id=i.receipt_id WHERE i.channel='event' AND i.state='pending' "
                        "ORDER BY i.sequence LIMIT 1 FOR UPDATE OF i SKIP LOCKED"
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                key = self._settle_expired(connection, capture)
                if key is None:
                    return False
            else:
                bound = self._expired_bound(connection, row)
                if bound is None:
                    key = self._route_event(connection, capture, row)
                else:
                    key = self._expire_event(connection, capture, row, bound)
        if key is not None:
            try:
                capture.publish(key)
            except OSError:
                raise ServiceFault("journal_unavailable") from None
        return True

    def _expired_bound(self, connection: Connection, row: Any) -> ExpiredBound | None:
        """Name the elapsed bound of a pending event, or ``None`` if it is still live.

        The expiry decision is the legacy rule unchanged: a removed body, the
        history bound (including the ticket 41 first-bound local deadline) or
        the publisher's ``expiresAt``. When several hold, the most specific
        cause is named: ``content_removed``, then ``expires_at`` (which also
        caps the pinned history bound), then ``history_bound``. The name is
        recorded in the P3 capsule so a restore uses the captured bound, never
        a later clock.
        """
        from mycelial.services.history_retention import history_available

        body = row["body"]
        now = datetime.now(UTC)
        history_elapsed = body is not None and not history_available(
            connection,
            datetime.fromisoformat(row["receipt"]["receivedAt"]),
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
        )
        first_until = local_record_deadline(self.store, connection, "inbox", str(row["receipt_id"]))
        history_elapsed = history_elapsed or (first_until is not None and now >= first_until)
        if body is None:
            return "content_removed"
        if "expiresAt" in body and datetime.fromisoformat(body["expiresAt"]) <= now:
            return "expires_at"
        return "history_bound" if history_elapsed else None

    def _route_event(
        self, connection: Connection, capture: DeliveryCapture, row: Any
    ) -> UUID | None:
        """Wake subscribed goals for one live event and release its slot (P2, ordinary).

        Returns the change key to publish after commit, or ``None`` while
        delivery capture is inactive. Every refusal propagates, so the owning
        transaction rolls back and the event stays pending and held.
        """
        receipt = UUID(str(row["receipt_id"]))
        principal = UUID(str(row["principal_id"]))
        body = row["body"]
        # Dependent fresh use of the receipt needs its published V1 (or X1)
        # terminal; ``None`` means capture is inactive.
        head = capture.head(connection, "inbox", receipt)
        require_record(self.store, connection, "inbox", str(receipt))
        operation = uuid5(receipt, "goal-event-ingest")
        targets = list(
            connection.execute(
                text(
                    "SELECT s.goal_id,e.evaluation_id FROM control.goal_event_sources s "
                    "LEFT JOIN control.goal_evaluations e ON e.goal_id=s.goal_id "
                    "AND e.state='pending' WHERE "
                    "principal_id=:principal AND source_id=:source AND type_name=:name "
                    "AND type_version=:version ORDER BY s.goal_id LIMIT 65"
                ),
                dict(
                    principal=principal,
                    source=row["source_id"],
                    name=body["typeRef"]["name"],
                    version=body["typeRef"]["version"],
                ),
            )
        )
        if len(targets) > 64:
            raise ServiceFault("subscription_limit", 429)
        # The intent is reserved before the first owning mutation and before
        # the storage lock, so no custody round trip runs under that lock.
        prepared = None
        if head is not None:
            try:
                prepared = capture.prepare(
                    connection,
                    "event_ingested",
                    receipt,
                    delivery_change_key(receipt, "event_ingested"),
                    head.state,
                    parent_hash=head.record_hash,
                )
            except OSError:
                # Ordinary: no custody, no routing. The event stays pending.
                raise ServiceFault("journal_unavailable") from None
        # A new target or a consumed pending evaluation changes the
        # eligible charge. Never attach that shape to an earlier intent.
        binding = digest(
            [
                digest(body),
                [
                    [str(goal), None if pending is None else str(pending)]
                    for goal, pending in targets
                ],
            ]
        )
        bind_quota_owner(connection, operation, binding)
        captured = self.store.accounting.active(connection)
        woken: list[tuple[UUID, UUID]] = []
        for goal, _ in targets:
            evaluation = self._wake(connection, goal, operation=operation)
            woken.append((UUID(str(goal)), evaluation))
            charge(connection, 128, 0)
            if prepared is not None:
                _require_pending_link(connection, evaluation)
            connection.execute(
                text("INSERT INTO control.goal_events VALUES (:receipt,:goal,:evaluation)"),
                dict(receipt=receipt, goal=goal, evaluation=evaluation),
            )
            if captured:
                connection.execute(
                    text(
                        "UPDATE control.goal_evaluations "
                        "SET quota_event_operation_id=:owner "
                        "WHERE evaluation_id=:id"
                    ),
                    {"owner": operation, "id": evaluation},
                )
        if prepared is not None:
            # Keep the global lock order (storage before delivery counters).
            _lock_storage(connection)
        self._mark_processed(connection, receipt, expired=False)
        DeliveryCoordinator._release(connection, principal, "inbox")
        if prepared is None or head is None:
            return None
        processing = {
            "route": "ingest",
            "goalIds": sorted({str(goal) for goal, _ in woken}),
            "evaluationIds": sorted({str(evaluation) for _, evaluation in woken}),
        }
        # The relay's own storage charge is bound to this owner too, so the
        # ticket 44 change exists whenever accounting capture is active.
        quota = storage_quota_change(self.store, operation) if captured else None
        after = _processed_state(head.state, connection, principal, processing, quota)
        capture.save(connection, prepared, after)
        return prepared.key

    def _expire_event(
        self,
        connection: Connection,
        capture: DeliveryCapture,
        row: Any,
        bound: ExpiredBound,
    ) -> UUID | None:
        """Expire one pending event; the restriction always commits (P3, mandatory).

        With custody and a published head, the intent is reserved before SQL
        and the slot release commits with the relay. Otherwise only the sticky
        gap is kept (decision 24) and the slot stays held until ``_settle_expired``:
        releasing it without a terminal would let queue reuse run ahead of the
        proof. Every read and write of the capture path runs in a savepoint,
        so a read error, a refused relay or an inconsistent head still commits
        the expiry with its gap. Returns the change key to publish, or
        ``None`` for the legacy and gap paths.
        """
        receipt = UUID(str(row["receipt_id"]))
        principal = UUID(str(row["principal_id"]))
        if not capture.active(connection):
            self._mark_processed(connection, receipt, expired=True)
            DeliveryCoordinator._release(connection, principal, "inbox")
            return None
        key = delivery_change_key(receipt, "event_expired")
        saved = self._record_expiry(connection, capture, receipt, principal, bound)
        if saved is None:
            capture.retain_gap(connection, "inbox", receipt, key)
        return saved

    def _settle_expired(self, connection: Connection, capture: DeliveryCapture) -> UUID | None:
        """Record one earlier expiry that committed as a gap, and release its slot.

        The gap is the only mark of the held slot: retention cleanup leaves the same
        row state without a gap, but it released the slot itself. The missed change is
        exact, because a gapped receipt cannot change: its signed head is the state
        before the expiry. The gap itself stays until a planned stop closes it. Without
        custody nothing changes and a later poll tries again.
        """
        if not capture.active(connection):
            return None
        row = (
            connection.execute(
                text("""
                    SELECT i.receipt_id,i.principal_id,i.receipt,i.history_delete_by,p.body
                    FROM control.recovery_delivery_gaps g
                    JOIN control.inbox i ON i.receipt_id=g.row_id
                    LEFT JOIN payload.deliveries p ON p.id=i.receipt_id
                    WHERE g.family='inbox' AND i.channel='event' AND i.state='processed'
                        AND i.disposition='expired_content'
                        AND (SELECT c.capsule#>>'{after,state}'
                            FROM control.recovery_delivery_changes c
                            WHERE c.family='inbox' AND c.subject=g.subject
                            ORDER BY c.ordinal DESC LIMIT 1)='pending'
                    ORDER BY i.sequence LIMIT 1 FOR UPDATE OF i SKIP LOCKED
                """)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        return self._record_expiry(
            connection,
            capture,
            UUID(str(row["receipt_id"])),
            UUID(str(row["principal_id"])),
            self._expired_bound(connection, row) or "history_bound",
        )

    def _record_expiry(
        self,
        connection: Connection,
        capture: DeliveryCapture,
        receipt: UUID,
        principal: UUID,
        bound: ExpiredBound,
    ) -> UUID | None:
        """Reserve and save an expiry with its slot release, or change only the marker.

        A gap of this exact expiry does not deny it, so a missed one can be recorded.
        """
        key = delivery_change_key(receipt, "event_expired")
        head = _expiry_head(connection, capture, receipt, key)
        prepared = None
        if head is not None:
            try:
                prepared = capture.prepare(
                    connection,
                    "event_expired",
                    receipt,
                    key,
                    head.state,
                    parent_hash=head.record_hash,
                )
            except ServiceFault:
                # Only a malformed plan reaches here (custody faults already
                # return an unresolved preparation); keep the restriction.
                prepared = None
        self._mark_processed(connection, receipt, expired=True)
        if head is not None and prepared is not None and prepared.receipt is not None:
            processing = {"route": "expiry", "expiredBound": bound}
            try:
                with connection.begin_nested():
                    _lock_storage(connection)
                    DeliveryCoordinator._release(connection, principal, "inbox")
                    # ``save`` names the storage change of the relay's own
                    # safety charge when accounting is enrolled (decision 40).
                    after = _processed_state(head.state, connection, principal, processing, None)
                    capture.save(connection, prepared, after)
                    if _relay_written(connection, prepared.key):
                        return prepared.key
                    # ``save`` fell back to a gap: undo the release below.
                    raise _KeepSlotHeld
            except _KeepSlotHeld, ServiceFault, SQLAlchemyError:
                pass
        return None

    @staticmethod
    def _mark_processed(connection: Connection, receipt: UUID, *, expired: bool) -> None:
        """Apply the legacy processed marker; an expired event gets ``expired_content``."""
        connection.execute(
            text(
                "UPDATE control.inbox SET state='processed',disposition="
                "CASE WHEN :expired THEN 'expired_content' ELSE disposition END "
                "WHERE receipt_id=:id AND state='pending'"
            ),
            {"id": receipt, "expired": expired},
        )

    def _schedule(self) -> None:
        """Coalesce missed periodic wakeups without fabricating repeated intervals."""
        deadline = time.monotonic() + 1.5
        cutoff = None
        for _ in range(25):
            if time.monotonic() >= deadline:
                return
            with self.store.pools.ordinary.begin() as connection:
                self.planner._manage(connection, self.identity)
                if cutoff is None:
                    cutoff = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
                due = connection.execute(
                    text(
                        "SELECT goal_id,due_at FROM control.goal_watches "
                        "WHERE due_at<=:cutoff ORDER BY due_at,goal_id LIMIT 1"
                    ),
                    {"cutoff": cutoff},
                ).one_or_none()
                if due is None:
                    return
                require_storage_quota(self.store, connection, uuid5(due.goal_id, "goal-watch"))
                operation = uuid5(due.goal_id, f"goal-watch-due:{due.due_at.isoformat()}")
                self._wake(connection, due.goal_id, operation=operation)
                connection.execute(
                    text(
                        "UPDATE control.goal_watches SET due_at=clock_timestamp()+"
                        "make_interval(secs=>interval_seconds) WHERE goal_id=:goal"
                    ),
                    {"goal": due.goal_id},
                )

    def tick(self, goal_id: UUID | None = None) -> bool:
        """Evaluate root criteria before planning when the trusted outcome adapter is installed."""
        if self._retry_planning(goal_id):
            return True
        self._schedule()
        if self.outcomes is None:
            return self._tick(goal_id)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            due = (
                connection.execute(
                    text(
                        "SELECT evaluation_id,goal_id,quota_operation_id,quota_event_operation_id "
                        "FROM control.goal_evaluations WHERE "
                        "(CAST(:goal AS uuid) IS NULL OR goal_id=:goal) AND "
                        "(state='pending' OR (state='evaluating' "
                        "AND claim_until<=clock_timestamp())) "
                        "ORDER BY created_at,evaluation_id LIMIT 1"
                    ),
                    {"goal": goal_id},
                )
                .mappings()
                .one_or_none()
            )
            if due is None:
                return False
            self._evaluation_quota(
                connection, due["quota_operation_id"], due["quota_event_operation_id"]
            )
            _require_woken_delivery(connection, self.store.delivery_changes, due["evaluation_id"])
        from mycelial.services.renewal import RenewalStore

        RenewalStore(self.goals).process(self.identity, due["goal_id"])
        try:
            self.outcomes.evaluate(self.identity, due["goal_id"], evaluation=due["evaluation_id"])
        except ServiceFault as error:
            if error.code == "goal_check_in_progress":
                return False
            raise
        return self._tick(due["goal_id"])

    def _retry_planning(self, goal_id: UUID | None) -> bool:
        pending = self.planner.retryable_evaluations(self.identity, goal_id)
        if not pending:
            return False
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            retained = connection.execute(
                text("""
                    SELECT e.evaluation_id,e.goal_id,e.quota_operation_id,e.quota_event_operation_id
                    FROM control.goal_evaluations e
                    LEFT JOIN control.plan_runs r USING(evaluation_id)
                    WHERE e.evaluation_id=ANY(CAST(:ids AS uuid[]))
                        AND e.holder=:holder
                        AND e.claim_until>clock_timestamp()
                        AND ((r.attempt_id IS NULL AND e.state='evaluating') OR (
                            r.holder=:holder AND r.goal_id=e.goal_id
                            AND r.complete_by>clock_timestamp()
                            AND ((r.state='planning' AND e.state='evaluating') OR (
                                r.state='active' AND e.state='done' AND e.outcome='revised'))))
                    ORDER BY e.created_at,e.evaluation_id LIMIT 1
                """),
                {"ids": pending, "holder": self.planner.holder},
            ).one_or_none()
            if retained is None:
                return False
            self._evaluation_quota(
                connection, retained.quota_operation_id, retained.quota_event_operation_id
            )
            _require_woken_delivery(connection, self.store.delivery_changes, retained.evaluation_id)
        return self._plan_evaluation(retained.goal_id, retained.evaluation_id)

    def _tick(self, goal_id: UUID | None = None) -> bool:
        """Recover durable checks, evaluate once, then invoke charged planning outside SQL."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            evaluation = (
                connection.execute(
                    text(
                        "SELECT * FROM control.goal_evaluations e WHERE "
                        "(CAST(:goal AS uuid) IS NULL OR e.goal_id=:goal) AND ("
                        "(state='evaluating' AND claim_until<=clock_timestamp()) OR "
                        "(state='pending' AND NOT EXISTS (SELECT 1 FROM control.goal_evaluations r "
                        "WHERE r.goal_id=e.goal_id AND r.state='evaluating'))) "
                        "ORDER BY created_at,evaluation_id LIMIT 1"
                    ),
                    {"goal": goal_id},
                )
                .mappings()
                .one_or_none()
            )
            if evaluation is None:
                return False
            self._evaluation_quota(
                connection, evaluation["quota_operation_id"], evaluation["quota_event_operation_id"]
            )
            identifier, goal = evaluation["evaluation_id"], evaluation["goal_id"]
            # Before the evaluation is claimed or used (decision 36).
            _require_woken_delivery(connection, self.store.delivery_changes, identifier)
            connection.execute(
                text("UPDATE control.goal_evaluations SET holder=:holder WHERE evaluation_id=:id"),
                {"id": identifier, "holder": self.planner.holder},
            )
            row = self.goals.load(connection, goal)
            self.goals.advance(connection, row)
            active = self.planner._run(connection, goal, "active")
            plan = self.planner._body(connection, active)[0] if active else None
            interrupted = self.planner._run(connection, goal, "planning")
            if interrupted and interrupted["complete_by"] <= datetime.now(UTC):
                key = self.planner.close_attempt(connection, interrupted, "planning_interrupted")
                self.goals.accounting.publish_after_commit(connection, key)
            outcome = None
            prior = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE evaluation_id=:id"),
                    {"id": identifier},
                )
                .mappings()
                .one_or_none()
            )
            if prior and prior["state"] == "planning":
                if prior["complete_by"] > datetime.now(UTC):
                    return False
                key = self.planner.close_attempt(connection, dict(prior), "planning_interrupted")
                self.goals.accounting.publish_after_commit(connection, key)
                self._done(connection, identifier, "planning_interrupted")
                return True
            if prior:
                self._done(
                    connection,
                    identifier,
                    "revised" if prior["state"] == "active" else "planning_unavailable",
                )
                return True
            if row["record"]["lifecycle"] not in {"active", "blocked"}:
                outcome = "goal_stopped"
            elif (
                row["record"]["kind"] == "standing"
                and row["record"]["satisfaction"]["state"] != "unsatisfied"
            ):
                outcome = "unchanged"
            else:
                required = (
                    self.needs_revision(connection, goal, plan)
                    if self.needs_revision
                    else plan is None
                )
                if type(required) is not bool:
                    raise ServiceFault("invalid_assessment", 403)
                if not required:
                    outcome = "unchanged"
            if outcome:
                self._done(connection, identifier, outcome)
                return True
            limits = self.planner.policy.limits(connection, [row["inherited_limits"]])
            connection.execute(
                text(
                    "UPDATE control.goal_evaluations SET state='evaluating', "
                    "claim_until=clock_timestamp()+make_interval(secs=>:seconds) "
                    "WHERE evaluation_id=:id"
                ),
                {"id": identifier, "seconds": limits["plannerSeconds"] + 5},
            )
        return self._plan_evaluation(goal, identifier)

    def _plan_evaluation(self, goal: UUID, identifier: UUID) -> bool:
        try:
            self.planner.plan(self.identity, goal, revise=True, evaluation=identifier)
            outcome = "revised"
        except ServiceFault as error:
            if (
                error.code == "planning_in_progress"
                or identifier in self.planner.retryable_evaluations(self.identity, goal)
            ):
                # Keep the event pending for reassessment after the other attempt settles.
                return True
            outcome = (
                error.code
                if error.code
                in {
                    "revision_allowance_exhausted",
                    "goal_stopped",
                    "planning_in_progress",
                    "retained_step_conflict",
                    "planning_authority_unavailable",
                }
                else "planning_unavailable"
            )
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self._done(connection, identifier, outcome)
        return True

    def _done(self, connection: Connection, identifier: UUID, outcome: str) -> None:
        connection.execute(
            text(
                "UPDATE control.goal_evaluations SET state='done',outcome=:outcome "
                "WHERE evaluation_id=:id AND holder=:holder"
            ),
            {"id": identifier, "outcome": outcome, "holder": self.planner.holder},
        )
