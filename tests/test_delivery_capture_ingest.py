"""Capture event ingest (P2), event expiry (P3) and the cleanup guard (P4) (ticket 48 WP3).

These unit tests drive ``GoalController.ingest`` through recording fakes for
the SQL connection, the ordinary pool and the delivery capture, and through
the real ``DeliveryCapture`` with an unreadable profile to model custody
outage. Proofs per row (matrix "Proof" column):

- N: ``test_live_event_*`` and ``test_expired_event_records_*``.
- O: ``test_ingest_is_refused_*`` and ``test_expiry_commits_a_gap_*``.
- S: ``test_interrupted_*``.
- R: the deterministic keys, parents and original clocks asserted in N and S.
- C: ``test_a_concurrent_runtime_*`` (the ``SKIP LOCKED`` claim).
- L: ``test_records_keep_original_clocks_and_no_publisher_text``.

PostgreSQL behaviour is covered by
``tests/integration/test_recovery_delivery_ingest_postgres.py``.
"""

from __future__ import annotations

import contextlib
import inspect
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy.exc import OperationalError

from mycelial.services import reassessment as reassessment_module
from mycelial.services.migrations.versions import v0072_recovery_record_removal as removal
from mycelial.services.reassessment import GoalController
from mycelial.services.recovery_delivery_change_types import (
    DELIVERY_OPERATIONS,
    DeliveryChangePlan,
    InboxReceiptState,
    delivery_change_key,
    publisher_digest,
)
from mycelial.services.recovery_delivery_changes import (
    DeliveryCapture,
    DeliveryHead,
    PreparedDelivery,
    storage_quota_change,
)
from mycelial.services.settings import ServiceFault

RECEIVED = "2026-11-23T12:00:00Z"
DELETE_BY = "2026-11-24T12:00:00Z"
PARENT = "e" * 64
SOURCE = "private-orders-source"
EVENT = "private-order-17"
PRIVATE_PAYLOAD = "private-event-payload-text"
INSTANCE = "6b1f3c0e-2f7a-4c55-9a51-0c0f6a2d7c11"


class _Rollback(Exception):
    """Mark the rolled-back statements of a fake savepoint."""


@dataclass
class _Rows:
    value: Any

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def one(self) -> Any:
        return self.value

    def one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Rows:
        return self

    def scalars(self) -> _Rows:
        return self

    def all(self) -> Any:
        return self.value

    def __iter__(self) -> Iterator[Any]:
        return iter(self.value or [])


@dataclass
class _Connection:
    """Answer statements by SQL fragment; savepoints drop the statements they roll back."""

    events: list[tuple[Any, ...]]
    row: dict[str, Any] | None
    targets: list[tuple[UUID, UUID | None]] = field(default_factory=list)
    relays: set[UUID] = field(default_factory=set)
    fail: str | None = None
    info: dict[str, Any] = field(default_factory=dict)
    # Evaluations a concurrent tick claimed before this P2 held the storage lock.
    claimed: set[UUID] = field(default_factory=set)
    # An expired event whose P3 committed as a gap, so it still holds its slot.
    missed: dict[str, Any] | None = None

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = " ".join(str(statement).split())
        if self.fail is not None and self.fail in sql:
            raise OperationalError(sql, parameters, Exception("fake database fault"))
        self.events.append(("sql", sql, parameters))
        if "FROM control.inbox i LEFT JOIN payload.deliveries" in sql:
            return _Rows(self.row)
        if "FROM control.recovery_delivery_gaps g JOIN control.inbox i" in sql:
            return _Rows(self.missed)
        if "FROM control.goal_event_sources s" in sql:
            return _Rows(self.targets)
        if sql.startswith("SELECT state FROM control.goal_evaluations"):
            assert parameters is not None
            return _Rows("evaluating" if parameters["evaluation"] in self.claimed else "pending")
        if "FROM control.delivery_usage WHERE singleton" in sql:
            return _Rows(4)
        if "FROM control.delivery_publishers" in sql:
            return _Rows(1)
        if "FROM control.recovery_delivery_changes WHERE change_id" in sql:
            assert parameters is not None
            return _Rows(1 if parameters["change"] in self.relays else None)
        if "SELECT EXISTS(SELECT FROM control.recovery_delivery_enrollment)" in sql:
            return _Rows(False)
        return _Rows(0)

    @contextlib.contextmanager
    def begin_nested(self) -> Iterator[None]:
        mark = len(self.events)
        self.events.append(("savepoint",))
        try:
            yield
        except BaseException:
            del self.events[mark:]
            self.events.append(("rollback_to_savepoint",))
            raise


@dataclass
class _Pool:
    connection: _Connection

    @contextlib.contextmanager
    def begin(self) -> Iterator[_Connection]:
        try:
            yield self.connection
        except BaseException:
            self.connection.events.append(("rollback",))
            raise
        self.connection.events.append(("commit",))


def _event_state(receipt: UUID, principal: UUID, **changes: Any) -> InboxReceiptState:
    values: dict[str, Any] = {
        "receiptId": str(receipt),
        "principalId": str(principal),
        "channel": "event",
        "sourceSha256": publisher_digest(SOURCE),
        "eventSha256": publisher_digest(EVENT),
        "typeSha256": publisher_digest({"name": "changed", "version": "1"}),
        "bodySha256": "b" * 64,
        "receiptSequence": 7,
        "receivedAt": RECEIVED,
        "historyDeleteBy": DELETE_BY,
        "state": "pending",
        "safety": False,
        "firstBoundRecordId": str(uuid4()),
        "quotaChangeId": str(uuid4()),
        "queue": {"queue": "inbox", "delta": 1, "totalAfter": 5, "publisherAfter": 2},
    }
    return InboxReceiptState.model_validate(values | changes)


@dataclass
class _Capture:
    """Record custody calls in the shared event log; validate saved results as WP0 does."""

    events: list[tuple[Any, ...]]
    connection: _Connection
    published: DeliveryHead | None
    deny_head: BaseException | None = None
    prepare_fault: BaseException | None = None
    resolved: bool = True
    save_gaps: bool = False
    publish_fault: BaseException | None = None
    enabled: bool = True

    def active(self, connection: Any) -> bool:
        return self.enabled

    def require_published(self, connection: Any, family: str, row: UUID) -> DeliveryHead | None:
        self.events.append(("require_published", family, row))
        if not self.enabled:
            return None
        if self.deny_head is not None:
            raise self.deny_head
        return self.published

    def head(
        self, connection: Any, family: str, row: UUID, *, missed: UUID | None = None
    ) -> DeliveryHead | None:
        return self.require_published(connection, family, row)

    def prepare(
        self,
        connection: Any,
        operation: Any,
        row: UUID,
        key: UUID,
        before: Any,
        *,
        parent_hash: str | None = None,
    ) -> PreparedDelivery:
        self.events.append(("prepare", operation, row, key, before, parent_hash))
        if self.prepare_fault is not None:
            raise self.prepare_fault
        plan = DeliveryChangePlan(
            operation=operation,
            changeId=str(key),
            family="inbox",
            subjectId=str(row),
            mandatory=operation == "event_expired",
            parentHash=parent_hash,
            before=before,
        )
        receipt = cast(Any, SimpleNamespace(recordHash="f" * 64)) if self.resolved else None
        return PreparedDelivery(plan, None, receipt, plan.mandatory, row)

    def save(self, connection: Any, prepared: PreparedDelivery, after: Any) -> None:
        prepared.plan.validate_completion(after)
        self.events.append(("save", prepared.key, after))
        if self.save_gaps:
            self.retain_gap(connection, "inbox", prepared.row_id, prepared.key)
        else:
            self.connection.relays.add(prepared.key)

    def retain_gap(self, connection: Any, family: str, row: UUID, key: UUID) -> None:
        self.events.append(("retain_gap", family, row, key))

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        self.events.append(("publish", key))
        if self.publish_fault is not None:
            raise self.publish_fault


@dataclass
class _Fixture:
    """Build one controller over a single pending event row and recording fakes."""

    body: dict[str, Any] | None = field(
        default_factory=lambda: {
            "sourceId": SOURCE,
            "eventId": EVENT,
            "typeRef": {"name": "changed", "version": "1"},
            "payload": PRIVATE_PAYLOAD,
        }
    )
    goals: int = 2
    accounting: bool = True
    events: list[tuple[Any, ...]] = field(default_factory=list)
    receipt: UUID = field(default_factory=uuid4)
    principal: UUID = field(default_factory=uuid4)

    def __post_init__(self) -> None:
        row = {
            "receipt_id": self.receipt,
            "principal_id": self.principal,
            "source_id": SOURCE,
            "receipt": {"receivedAt": RECEIVED},
            "history_delete_by": datetime.fromisoformat(DELETE_BY),
            "body": self.body,
        }
        self.goal_ids = sorted((uuid4() for _ in range(self.goals)), key=str)
        self.connection = _Connection(
            self.events, row, targets=[(goal, None) for goal in self.goal_ids]
        )
        self.before = _event_state(self.receipt, self.principal)
        self.capture = _Capture(self.events, self.connection, DeliveryHead(self.before, PARENT))
        pool = _Pool(self.connection)
        self.store = SimpleNamespace(
            pools=SimpleNamespace(ordinary=pool, control=pool),
            settings=SimpleNamespace(
                history_retention_seconds=None,
                instance_id=INSTANCE,
                kind="agent",
                recovery_journal_profile="/nonexistent/delivery-profile.json",
            ),
            delivery_changes=self.capture,
            accounting=SimpleNamespace(active=lambda connection: self.accounting),
        )
        planner = SimpleNamespace(
            store=self.store,
            goals=SimpleNamespace(),
            _manage=lambda connection, identity: self.events.append(("manage",)),
        )
        self.controller = GoalController(cast(Any, planner), cast(Any, SimpleNamespace()))

        def wake(connection: Any, goal: UUID, **_: Any) -> UUID:
            evaluation = UUID(bytes=uuid5(goal, "evaluation").bytes, version=4)
            self.events.append(("wake", goal, evaluation))
            return evaluation

        vars(self.controller)["_wake"] = wake

    def use_real_capture(self) -> DeliveryCapture:
        """Swap in the real capture: its custody profile is unreadable (outage)."""
        capture = DeliveryCapture(cast(Any, self.store))
        head = DeliveryHead(self.before, PARENT)
        vars(capture)["require_published"] = lambda connection, family, row, **_: head
        self.store.delivery_changes = capture
        return capture

    def kinds(self) -> list[str]:
        """Return the ordered kinds of the recorded events, SQL as a short tag."""
        names = []
        for entry in self.events:
            if entry[0] != "sql":
                names.append(entry[0])
                continue
            sql = entry[1]
            if sql.startswith("UPDATE control.inbox"):
                names.append("mark_processed")
            elif sql.startswith("UPDATE control.delivery_usage"):
                names.append("release")
            elif "INSERT INTO control.goal_events" in sql:
                names.append("goal_event")
            elif "INSERT INTO control.recovery_delivery_gaps" in sql:
                names.append("gap_row")
            elif "FROM control.recovery_delivery_gaps g JOIN control.inbox i" in sql:
                names.append("claim_missed")
            elif "SKIP LOCKED" in sql:
                names.append("claim")
            elif "storage_usage FOR UPDATE" in sql:
                names.append("storage_lock")
            elif sql.startswith("SELECT state FROM control.goal_evaluations"):
                names.append("pending_check")
        return names

    def sql(self, fragment: str) -> list[tuple[Any, ...]]:
        return [entry for entry in self.events if entry[0] == "sql" and fragment in entry[1]]


@pytest.fixture(autouse=True)
def _live_history(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the owner's own SQL decisions; stub the collaborators of other tickets."""
    from mycelial.services import history_retention

    monkeypatch.setattr(history_retention, "history_available", lambda *args, **kwargs: True)
    monkeypatch.setattr(reassessment_module, "local_record_deadline", lambda *args: None)
    monkeypatch.setattr(reassessment_module, "require_record", lambda *args: None)
    monkeypatch.setattr(reassessment_module, "bind_quota_owner", lambda *args: None)
    monkeypatch.setattr(reassessment_module, "charge", lambda *args, **kwargs: None)


def _saved(fixture: _Fixture) -> InboxReceiptState:
    saves = [entry for entry in fixture.events if entry[0] == "save"]
    assert len(saves) == 1
    after = saves[0][2]
    assert isinstance(after, InboxReceiptState)
    return after


# -- P2: live event routing (ordinary) -----------------------------------------------


def test_live_event_requires_its_v1_terminal_reserves_before_sql_and_publishes_first() -> None:
    f = _Fixture()
    assert f.controller.ingest() is True
    key = delivery_change_key(f.receipt, "event_ingested")
    assert key == uuid5(f.receipt, "event_ingested")
    assert f.kinds() == [
        "manage",
        "claim",
        "require_published",
        "prepare",
        "wake",
        "storage_lock",
        "pending_check",
        "goal_event",
        "wake",
        "storage_lock",
        "pending_check",
        "goal_event",
        "storage_lock",
        "mark_processed",
        "release",
        "save",
        "commit",
        "publish",
    ]
    prepare = next(entry for entry in f.events if entry[0] == "prepare")
    assert prepare[1:] == ("event_ingested", f.receipt, key, f.before, PARENT)
    after = _saved(f)
    assert after.state == "processed" and after.disposition is None
    assert after.processing is not None and after.processing.route == "ingest"
    assert after.processing.goalIds == [str(goal) for goal in f.goal_ids]
    evaluations = sorted(
        str(UUID(bytes=uuid5(g, "evaluation").bytes, version=4)) for g in f.goal_ids
    )
    assert after.processing.evaluationIds == evaluations
    assert after.queue.model_dump() == {
        "queue": "inbox",
        "delta": -1,
        "totalAfter": 4,
        "publisherAfter": 1,
    }
    # The ticket 44 owner of P2 is unchanged and named by the capsule.
    owner = uuid5(f.receipt, "goal-event-ingest")
    assert after.quotaChangeId == storage_quota_change(cast(Any, f.store), owner)
    assert f.events[-1] == ("publish", key)


def test_live_event_without_subscribers_still_records_and_releases_its_slot() -> None:
    f = _Fixture(goals=0, accounting=False)
    assert f.controller.ingest() is True
    after = _saved(f)
    assert after.processing is not None
    assert after.processing.goalIds == [] and after.processing.evaluationIds == []
    assert after.quotaChangeId is None
    assert f.kinds()[-4:] == ["release", "save", "commit", "publish"]


def test_ingest_is_denied_until_the_receipt_terminal_is_published() -> None:
    f = _Fixture()
    f.capture.deny_head = ServiceFault("journal_capture_pending")
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        f.controller.ingest()
    assert f.kinds() == ["manage", "claim", "require_published", "rollback"]


def test_ingest_is_refused_while_custody_is_unavailable() -> None:
    f = _Fixture()
    f.capture.prepare_fault = OSError("custody socket unavailable")
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        f.controller.ingest()
    assert f.kinds() == ["manage", "claim", "require_published", "prepare", "rollback"]
    assert f.sql("UPDATE control.inbox") == [] and f.sql("delivery_usage") == []


def test_ingest_is_refused_by_the_real_capture_without_a_readable_profile() -> None:
    f = _Fixture()
    f.use_real_capture()
    with pytest.raises(ServiceFault):
        f.controller.ingest()
    assert "wake" not in f.kinds() and "mark_processed" not in f.kinds()
    assert f.events[-1] == ("rollback",)


def test_interrupted_ingest_before_sql_retries_the_identical_plan() -> None:
    f = _Fixture()
    f.connection.fail = "INSERT INTO control.goal_events"
    with pytest.raises(OperationalError):
        f.controller.ingest()
    assert f.events[-1] == ("rollback",) and "save" not in f.kinds()
    first = next(entry for entry in f.events if entry[0] == "prepare")
    f.events.clear()
    f.connection.fail = None
    assert f.controller.ingest() is True
    second = next(entry for entry in f.events if entry[0] == "prepare")
    # R: the same key, before state and parent; nothing was committed before.
    assert first == second


def test_interrupted_ingest_after_sql_keeps_the_relay_and_never_reroutes() -> None:
    f = _Fixture()
    f.capture.publish_fault = OSError("custody lost after commit")
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        f.controller.ingest()
    assert f.kinds()[-3:] == ["save", "commit", "publish"]
    assert f.connection.relays == {delivery_change_key(f.receipt, "event_ingested")}
    # The committed row is no longer pending: a later call wakes nothing again.
    f.events.clear()
    f.connection.row = None
    assert f.controller.ingest() is False
    assert f.kinds() == ["manage", "claim", "claim_missed", "commit"]


def test_a_concurrent_runtime_skips_the_claimed_event() -> None:
    """C: the winner reserves under its row claim; the loser sees no row and changes nothing."""
    winner = _Fixture()
    assert winner.controller.ingest() is True
    kinds = winner.kinds()
    assert kinds.index("claim") < kinds.index("require_published") < kinds.index("prepare")
    assert kinds.index("prepare") < kinds.index("commit")
    claim = winner.sql("FOR UPDATE OF i SKIP LOCKED")
    assert len(claim) == 1 and "i.state='pending'" in claim[0][1]
    loser = _Fixture()
    loser.connection.row = None
    assert loser.controller.ingest() is False
    assert loser.kinds() == ["manage", "claim", "claim_missed", "commit"]


def test_inactive_capture_keeps_the_legacy_routing_and_release() -> None:
    f = _Fixture()
    f.capture.enabled = False
    assert f.controller.ingest() is True
    assert f.kinds() == [
        "manage",
        "claim",
        "require_published",
        "wake",
        "goal_event",
        "wake",
        "goal_event",
        "mark_processed",
        "release",
        "commit",
    ]


# -- P3: event expiry (mandatory) ---------------------------------------------------


@pytest.mark.parametrize(
    ("case", "bound"),
    [
        ("removed", "content_removed"),
        ("history", "history_bound"),
        ("first_bound", "history_bound"),
        ("expires_at", "expires_at"),
        ("expires_and_history", "expires_at"),
    ],
)
def test_expired_event_records_its_elapsed_bound_and_publishes_before_reuse(
    case: str, bound: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mycelial.services import history_retention

    f = _Fixture()
    past = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    if case == "removed":
        f.connection.row["body"] = None  # type: ignore[index]
    elif case == "history":
        monkeypatch.setattr(history_retention, "history_available", lambda *a, **k: False)
    elif case == "expires_and_history":
        # ``expiresAt`` caps the pinned history bound: the specific cause is named.
        monkeypatch.setattr(history_retention, "history_available", lambda *a, **k: False)
        f.connection.row["body"]["expiresAt"] = past  # type: ignore[index]
    elif case == "first_bound":
        monkeypatch.setattr(
            reassessment_module,
            "local_record_deadline",
            lambda *args: datetime.now(UTC) - timedelta(seconds=1),
        )
    else:
        f.connection.row["body"]["expiresAt"] = past  # type: ignore[index]
    assert f.controller.ingest() is True
    key = delivery_change_key(f.receipt, "event_expired")
    assert key == uuid5(f.receipt, "event_expired")
    assert f.kinds() == [
        "manage",
        "claim",
        "savepoint",
        "require_published",
        "prepare",
        "mark_processed",
        "savepoint",
        "storage_lock",
        "release",
        "save",
        "commit",
        "publish",
    ]
    prepare = next(entry for entry in f.events if entry[0] == "prepare")
    assert prepare[1:] == ("event_expired", f.receipt, key, f.before, PARENT)
    marked = f.sql("UPDATE control.inbox")[0]
    assert marked[2] == {"id": f.receipt, "expired": True}
    after = _saved(f)
    assert after.disposition == "expired_content" and after.state == "processed"
    assert after.processing is not None
    assert after.processing.route == "expiry" and after.processing.expiredBound == bound
    assert after.queue.delta == -1 and after.quotaChangeId is None
    assert "wake" not in f.kinds() and "goal_event" not in f.kinds()


def test_expiry_commits_a_gap_and_keeps_the_slot_held_without_custody() -> None:
    f = _Fixture(body=None)
    f.use_real_capture()
    assert f.controller.ingest() is True
    key = delivery_change_key(f.receipt, "event_expired")
    gaps = f.sql("INSERT INTO control.recovery_delivery_gaps")
    assert len(gaps) == 1
    assert gaps[0][2] == {
        "family": "inbox",
        "subject": f.receipt,
        "row": f.receipt,
        "change": key,
        "principal": None,
    }
    # The restriction applied immediately; the slot was not released.
    assert len(f.sql("UPDATE control.inbox")) == 1
    assert f.sql("delivery_usage SET") == [] and f.sql("delivery_publishers SET") == []
    assert f.events[-1] == ("commit",)
    # Without delivery capture the legacy expiry still releases its slot.
    legacy = _Fixture(body=None)
    legacy.capture.enabled = False
    assert legacy.controller.ingest() is True
    assert legacy.kinds() == ["manage", "claim", "mark_processed", "release", "commit"]


@pytest.mark.parametrize(
    "fault",
    [ServiceFault("journal_capture_pending"), OperationalError("SELECT", {}, Exception("x"))],
)
def test_expiry_without_a_published_head_commits_only_the_gap(fault: BaseException) -> None:
    f = _Fixture(body=None)
    f.capture.deny_head = fault
    assert f.controller.ingest() is True
    key = delivery_change_key(f.receipt, "event_expired")
    assert f.kinds() == [
        "manage",
        "claim",
        "rollback_to_savepoint",
        "mark_processed",
        "retain_gap",
        "commit",
    ]
    assert ("retain_gap", "inbox", f.receipt, key) in f.events


def test_expiry_with_unresolved_custody_records_the_gap_and_holds_the_slot() -> None:
    f = _Fixture(body=None)
    f.capture.resolved = False
    assert f.controller.ingest() is True
    assert f.kinds()[-4:] == ["prepare", "mark_processed", "retain_gap", "commit"]
    assert "release" not in f.kinds() and "publish" not in f.kinds()


def test_expiry_relay_fallback_to_a_gap_rolls_back_the_release() -> None:
    f = _Fixture(body=None)
    f.capture.save_gaps = True
    assert f.controller.ingest() is True
    assert "release" not in f.kinds() and "save" not in f.kinds()
    assert f.kinds()[-4:] == ["mark_processed", "rollback_to_savepoint", "retain_gap", "commit"]


def test_expiry_over_an_inconsistent_head_still_commits_with_a_gap() -> None:
    f = _Fixture(body=None)
    processed = f.before.model_copy(update={"state": "processed"})
    f.capture.published = DeliveryHead(processed, PARENT)
    f.capture.prepare_fault = ServiceFault("journal_invalid_request", 400)
    assert f.controller.ingest() is True
    assert f.kinds()[-3:] == ["mark_processed", "retain_gap", "commit"]


def test_interrupted_expiry_after_sql_keeps_the_relay_pending() -> None:
    f = _Fixture(body=None)
    f.capture.publish_fault = ServiceFault("journal_unavailable")
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        f.controller.ingest()
    assert f.kinds()[-3:] == ["save", "commit", "publish"]
    assert f.connection.relays == {delivery_change_key(f.receipt, "event_expired")}


def test_a_missed_expiry_is_recorded_under_its_gap_and_releases_its_slot_once() -> None:
    f = _Fixture(body=None)
    f.connection.missed, f.connection.row = f.connection.row, None
    f.capture.resolved = False
    # Without custody the slot stays held.
    assert f.controller.ingest() is False
    assert not {"release", "save", "publish"} & set(f.kinds())
    f.events.clear()
    f.capture.resolved = True
    assert f.controller.ingest() is True
    key = delivery_change_key(f.receipt, "event_expired")
    assert f.kinds()[-3:] == ["save", "commit", "publish"] and f.kinds().count("release") == 1
    assert f.connection.relays == {key} and "retain_gap" not in f.kinds()
    # Only a gap marks a held slot: cleanup leaves the same row state without one.
    selected = f.sql("FROM control.recovery_delivery_gaps g JOIN control.inbox i")
    assert len(selected) == 1


def test_records_keep_original_clocks_and_no_publisher_text() -> None:
    """L: restore reads only the captured clocks, bound and digests."""
    live: dict[str, Any] = {
        "sourceId": SOURCE,
        "eventId": EVENT,
        "typeRef": {"name": "changed", "version": "1"},
        "payload": PRIVATE_PAYLOAD,
    }
    for body in (None, live):
        f = _Fixture(body=body)
        assert f.controller.ingest() is True
        after = _saved(f)
        assert (after.receivedAt, after.historyDeleteBy) == (RECEIVED, DELETE_BY)
        assert after.receiptSequence == f.before.receiptSequence
        encoded = json.dumps(after.model_dump(mode="json"))
        for private in (SOURCE, EVENT, PRIVATE_PAYLOAD, "changed"):
            assert private not in encoded


# -- P4: retention cleanup expiry (derived, decision 14) ----------------------------


def test_cleanup_expiry_adds_no_delivery_record_and_ingest_never_reprocesses_it() -> None:
    source = inspect.getsource(removal)
    start = source.index("FUNCTION control.cleanup_expired_payloads")
    function = source[start : source.index("REVOKE ALL ON FUNCTION", start)]
    # Cleanup only expires still-pending event rows and writes no delivery
    # relay or gap: ticket 49 derives the disposition from the ticket 41
    # inbox removal it proves in the same statement.
    assert "channel='event'" in function and "state='pending'" in function
    assert "prove_retention_removal" in function
    assert "recovery_delivery" not in function
    assert not any("cleanup" in operation for operation in DELIVERY_OPERATIONS)
    # A row cleanup already processed is never selected, expired or released again.
    f = _Fixture()
    f.connection.row = None
    assert f.controller.ingest() is False
    assert f.sql("UPDATE control.inbox") == [] and f.sql("delivery_usage SET") == []
    assert not any(entry[0] in {"prepare", "retain_gap", "save"} for entry in f.events)


# -- Decision 36: a woken evaluation waits for its P2 terminal -------------------------


class _WakeStop(Exception):
    """Mark that an evaluation passed the guard and reached its first dependent use."""


@dataclass
class _WakeConnection:
    """Answer the evaluation-selection statements and the decision 36 guard query."""

    evaluation: UUID
    goal: UUID
    blocked: bool
    statements: list[str] = field(default_factory=list)
    info: dict[str, Any] = field(default_factory=dict)
    # Model a P2 that linked an event to this evaluation and is still in
    # flight: it holds the storage lock, so the caller's lock request returns
    # only after that P2 committed its link with an unpublished relay.
    in_flight_link: bool = False

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = " ".join(str(statement).split())
        self.statements.append(sql)
        if self.in_flight_link and "storage_usage FOR UPDATE" in sql:
            self.blocked = True
        due = {
            "evaluation_id": self.evaluation,
            "goal_id": self.goal,
            "quota_operation_id": None,
            "quota_event_operation_id": None,
        }
        if sql.startswith("SELECT 1 FROM control.goal_events g"):
            assert parameters == {"evaluation": self.evaluation}
            assert "terminal_receipt IS NULL" in sql and "recovery_delivery_gaps" in sql
            return _Rows(1 if self.blocked else None)
        if "FROM control.goal_evaluations e WHERE" in sql or sql.startswith(
            "SELECT evaluation_id,goal_id,quota_operation_id"
        ):
            return _Rows(due)
        if sql.startswith("SELECT e.evaluation_id,e.goal_id"):
            return _Rows(SimpleNamespace(**due))
        return _Rows(None)


def _wake_controller(
    connection: _WakeConnection, *, active: bool = True, outcomes: Any = None
) -> tuple[GoalController, SimpleNamespace]:
    """Build a controller whose dependent uses after the guard raise ``_WakeStop``."""

    @contextlib.contextmanager
    def begin() -> Iterator[_WakeConnection]:
        yield connection

    def stop(*args: Any, **kwargs: Any) -> Any:
        raise _WakeStop

    store = SimpleNamespace(
        pools=SimpleNamespace(ordinary=SimpleNamespace(begin=begin)),
        accounting=SimpleNamespace(active=lambda connection: False),
        delivery_changes=SimpleNamespace(active=lambda connection: active),
        settings=SimpleNamespace(instance_id=INSTANCE),
    )
    planner = SimpleNamespace(
        store=store,
        goals=SimpleNamespace(load=stop),
        holder="holder",
        _manage=lambda connection, identity: None,
        retryable_evaluations=lambda identity, goal: [],
        plan=stop,
    )
    if outcomes is not None:
        outcomes.planner = planner
    controller = GoalController(cast(Any, planner), cast(Any, object()), outcomes=outcomes)
    return controller, planner


@pytest.mark.parametrize("blocked", [True, False])
def test_tick_uses_an_event_woken_evaluation_only_after_its_p2_terminal(blocked: bool) -> None:
    connection = _WakeConnection(uuid4(), uuid4(), blocked)
    controller, _ = _wake_controller(connection)
    if blocked:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            controller._tick()
        # The evaluation is neither claimed nor loaded before the proof exists.
        assert not any("SET holder" in sql for sql in connection.statements)
    else:
        with pytest.raises(_WakeStop):
            controller._tick()
        assert any("SET holder" in sql for sql in connection.statements)


def test_outcome_check_and_planning_retry_require_the_p2_terminal() -> None:
    evaluation, goal = uuid4(), uuid4()
    outcomes = SimpleNamespace(evaluate=lambda *args, **kwargs: pytest.fail("evaluated"))
    connection = _WakeConnection(evaluation, goal, blocked=True)
    controller, _ = _wake_controller(connection, outcomes=outcomes)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        controller.tick()
    assert any(sql.startswith("SELECT 1 FROM control.goal_events") for sql in connection.statements)
    retry = _WakeConnection(evaluation, goal, blocked=True)
    controller, planner = _wake_controller(retry)
    planner.retryable_evaluations = lambda identity, goal: [evaluation]
    # ``_plan_evaluation`` (``planner.plan``) is never reached while denied.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        controller._retry_planning(goal)


def test_inactive_capture_keeps_the_legacy_evaluation_path() -> None:
    connection = _WakeConnection(uuid4(), uuid4(), blocked=True)
    controller, _ = _wake_controller(connection, active=False)
    with pytest.raises(_WakeStop):
        controller._tick()
    assert not any(
        sql.startswith("SELECT 1 FROM control.goal_events") for sql in connection.statements
    )


# -- Decision 39: the decision 36 check and the use are atomic -----------------------


def _guard_order(statements: list[str]) -> list[str]:
    """Return the order of the storage lock, the evaluation lock and the guard query."""
    names = []
    for sql in statements:
        if "storage_usage FOR UPDATE" in sql:
            names.append("storage_lock")
        elif (
            sql.startswith("SELECT 1 FROM control.goal_evaluations") and "FOR NO KEY UPDATE" in sql
        ):
            names.append("evaluation_lock")
        elif sql.startswith("SELECT 1 FROM control.goal_events g"):
            names.append("guard")
    return names


@pytest.mark.parametrize("caller", ["tick", "outcome", "retry"])
def test_a_p2_link_committed_while_the_check_waits_for_its_lock_is_seen(caller: str) -> None:
    """R-1: a P2 in flight when the guard starts can no longer slip in after the check.

    The guard first takes the storage lock (which an in-flight P2 holds from
    its charge until commit) and the evaluation lock, then runs its query. A
    P2 that linked the evaluation before the lock is therefore committed and
    visible to the query, and the evaluation is denied. Without the lock (the
    reverted check-then-use) the query runs before that P2 commits, passes,
    and the evaluation is claimed or used.
    """
    evaluation, goal = uuid4(), uuid4()
    connection = _WakeConnection(evaluation, goal, blocked=False, in_flight_link=True)
    if caller == "outcome":
        outcomes = SimpleNamespace(evaluate=lambda *args, **kwargs: pytest.fail("evaluated"))
        controller, _ = _wake_controller(connection, outcomes=outcomes)
        run: Any = controller.tick
    elif caller == "retry":
        controller, planner = _wake_controller(connection)
        planner.retryable_evaluations = lambda identity, goal: [evaluation]
        run = lambda: controller._retry_planning(goal)  # noqa: E731
    else:
        controller, _ = _wake_controller(connection)
        run = controller._tick
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        run()
    assert not any("SET holder" in sql for sql in connection.statements)
    assert _guard_order(connection.statements) == ["storage_lock", "evaluation_lock", "guard"]


def test_p2_never_links_an_evaluation_that_a_tick_claimed_meanwhile() -> None:
    """R-1: once the tick released the storage lock, P2 re-reads the evaluation.

    ``_wake`` read the evaluation as pending without a lock; a tick then
    claimed it under the storage lock and committed. When this P2 holds the
    storage lock it sees the claim and refuses, so the claimed evaluation's
    set of waking events stays the one the tick checked. Without the check
    the event would be linked to an evaluation already in use.
    """
    f = _Fixture(goals=1)
    claimed = UUID(bytes=uuid5(f.goal_ids[0], "evaluation").bytes, version=4)
    f.connection.claimed.add(claimed)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        f.controller.ingest()
    kinds = f.kinds()
    assert kinds[-3:] == ["storage_lock", "pending_check", "rollback"]
    assert "goal_event" not in kinds and "save" not in kinds and "publish" not in kinds


def test_inactive_ingest_links_without_the_pending_check() -> None:
    f = _Fixture(goals=1)
    f.capture.enabled = False
    f.connection.claimed.add(UUID(bytes=uuid5(f.goal_ids[0], "evaluation").bytes, version=4))
    assert f.controller.ingest() is True
    assert "pending_check" not in f.kinds() and "goal_event" in f.kinds()
