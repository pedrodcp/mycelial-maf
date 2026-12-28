"""Check goal_work (N4, S4) and delegation (N5, S1) child-capture wiring (ticket 46).

These unit tests drive the owners' capture seams with recording fakes for the
SQL connection and the custody client, and with the real ``ChildCapture`` and an
unreadable profile to model custody outage. PostgreSQL behaviour is covered by
``tests/integration/test_recovery_child_goal_work_postgres.py``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection

from mycelial.services import goal_work as goal_work_module
from mycelial.services.delegation_tracker import (
    DELEGATION_FAMILY,
    DelegationTracker,
    delegation_state,
)
from mycelial.services.goal_work import (
    GOAL_WORK_FAMILY,
    GoalWorkStore,
    GoalWorkTracker,
    _GoalWorkRow,
    _PublicationPending,
    goal_work_state,
    require_goal_work_publication,
)
from mycelial.services.recovery_child_change_types import GoalWorkState
from mycelial.services.recovery_child_changes import ChildCapture
from mycelial.services.settings import ServiceFault

NOW = "2026-11-21T12:00:00Z"


@dataclass
class _Result:
    value: Any = 0

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def one_or_none(self) -> Any:
        return self.value


@dataclass
class _Connection:
    """Record every statement in one shared event log; answer fixed scalars."""

    events: list[tuple[Any, ...]]
    prior_revision: str | None = None
    prior_sha256: str | None = None

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        self.events.append(("sql", sql, parameters))
        if "providerRevision" in sql:
            if self.prior_revision is None:
                return _Result(None)
            return _Result((self.prior_revision, self.prior_sha256 or "a" * 64))
        return _Result(0)


@dataclass
class _Capture:
    """Record the custody calls the owners make, in order with their SQL."""

    events: list[tuple[Any, ...]]
    enabled: bool = True
    deny: bool = False
    pending_value: bool = False
    publish_fails: bool = False

    def active(self, connection: Any) -> bool:
        return self.enabled

    def prepare(
        self,
        connection: Any,
        operation: str,
        subject: UUID,
        key: UUID,
        before: Any,
        *,
        mandatory: bool = False,
    ) -> Any:
        self.events.append(("prepare", operation, subject, key, mandatory, before))
        return SimpleNamespace(key=key)

    def save(self, connection: Any, prepared: Any, after: Any) -> None:
        self.events.append(("save", prepared.key, after))

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        self.events.append(("publish", key))
        if self.publish_fails:
            raise ServiceFault("journal_capture_pending")

    def pending(self, connection: Any, family: str, subject: UUID) -> bool:
        return self.pending_value

    def publish_scope(self, family: str, subject: UUID) -> None:
        self.events.append(("publish_scope", family, subject))

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        self.events.append(("require", family, subject))
        if self.deny:
            raise ServiceFault("journal_capture_pending")


@dataclass
class _Pool:
    connection: Any

    @contextmanager
    def begin(self) -> Iterator[Any]:
        yield self.connection


@dataclass
class _Fixture:
    events: list[tuple[Any, ...]] = field(default_factory=list)
    capture: Any = None
    connection: _Connection = field(init=False)
    store: Any = field(init=False)

    def __post_init__(self) -> None:
        self.connection = _Connection(self.events)
        if self.capture is None:
            self.capture = _Capture(self.events)
        self.store = SimpleNamespace(
            child=self.capture,
            settings=SimpleNamespace(instance_id=str(uuid4()), network_id=str(uuid4())),
            pools=SimpleNamespace(control=_Pool(self.connection)),
        )

    def goal_work(self) -> GoalWorkStore:
        return GoalWorkStore(cast(Any, SimpleNamespace(store=self.store)))

    def delegation(self) -> DelegationTracker:
        return DelegationTracker(cast(Any, SimpleNamespace(store=self.store)))

    def kinds(self) -> list[Any]:
        return [event[0] if event[0] != "sql" else event[1].split()[0] for event in self.events]


def _real_capture() -> ChildCapture:
    """Model custody outage: capture is active but its profile cannot be read."""
    settings = SimpleNamespace(kind="agent", recovery_journal_profile="/nonexistent/child.json")
    return ChildCapture(cast(Any, SimpleNamespace(settings=settings)))


def _record(**changes: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "goalRef": {"agentId": str(uuid4()), "goalId": str(uuid4())},
        "requestId": str(uuid4()),
        "providerAgentId": str(uuid4()),
        "revision": 1,
        "updatedAt": NOW,
        "requestState": "uncertain",
        "withdrawalState": "none",
        "cancellationState": "none",
        "cancelRequested": False,
        "availability": "unknown",
    }
    return values | changes


def _staged(record: dict[str, Any], **changes: Any) -> _GoalWorkRow:
    values: dict[str, Any] = {
        "action": uuid4(),
        "stored_record": dict(record),
        "stored_withdraw": None,
        "stored_cancel": None,
        "stored_revision": None,
        "stored_sha256": None,
    }
    staged = _GoalWorkRow(**(values | changes))
    staged.record, staged.saved = dict(staged.stored_record), dict(staged.stored_record)
    staged.withdraw, staged.cancel = staged.stored_withdraw, staged.stored_cancel
    staged.provider_revision, staged.provider_sha256 = staged.stored_revision, staged.stored_sha256
    return staged


def _close(staged: _GoalWorkRow) -> None:
    record = staged.record
    record["withdrawalState"] = "requested"
    GoalWorkStore._save(staged, record)


def test_goal_work_state_keeps_ids_and_closed_states_only() -> None:
    task = {"agentId": str(uuid4()), "taskId": str(uuid4())}
    record = _record(
        requestState="accepted",
        withdrawalState="accepted",
        cancellationState="requested",
        cancelRequested=True,
        taskRef=task,
        resultRef={"agentId": str(uuid4()), "artifactId": str(uuid4())},
        taskProgress="running",
    )
    cancel = {"messageId": str(uuid4()), "kind": "task.cancel", "payload": {"taskRef": task}}
    state = goal_work_state(
        uuid4(), record, withdraw=None, cancel=cancel, provider_revision=3, provider_sha256="a" * 64
    )
    dumped = state.model_dump_json()
    assert state.cancelMessageId == cancel["messageId"] and state.taskId == task["taskId"]
    for private in ("payload", "resultRef", "taskProgress", "updatedAt", "task.cancel"):
        assert private not in dumped
    # A persisted message implies the stop; the stop may precede its message.
    GoalWorkState.model_validate(state.model_dump() | {"cancelMessageId": None})
    with pytest.raises(ValueError, match="child_goal_work_cancel_message"):
        GoalWorkState.model_validate(state.model_dump() | {"cancellationState": "none"})
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        goal_work_state(
            uuid4(),
            _record(requestState="free text"),
            withdraw=None,
            cancel=None,
            provider_revision=None,
            provider_sha256=None,
        )


def test_goal_close_prepares_mandatory_intent_before_sql_and_saves_in_same_transaction() -> None:
    fixture = _Fixture()
    staged = _staged(_record())
    _close(staged)
    key = fixture.goal_work()._commit(cast(Connection, fixture.connection), staged)
    assert fixture.kinds() == ["prepare", "UPDATE", "save"]
    _, operation, subject, prepared_key, mandatory, before = fixture.events[0]
    assert (operation, subject, prepared_key, mandatory) == (
        "goal_work_changed",
        staged.action,
        key,
        True,
    )
    assert before.withdrawalState == "none" and before.revision == 1
    after = fixture.events[2][2]
    assert after.withdrawalState == "requested" and after.revision == 2


def test_goal_work_exact_retry_reuses_the_change_key_and_new_state_gets_a_new_one() -> None:
    record = _record()
    action = uuid4()
    keys = []
    for _ in range(2):
        fixture = _Fixture()
        staged = _staged(record, action=action)
        _close(staged)
        keys.append(fixture.goal_work()._commit(cast(Connection, fixture.connection), staged))
    assert keys[0] == keys[1]
    fixture = _Fixture()
    staged = _staged(_record(revision=2) | {"goalRef": record["goalRef"]}, action=action)
    _close(staged)
    assert fixture.goal_work()._commit(cast(Connection, fixture.connection), staged) != keys[0]


def test_goal_work_inactive_capture_and_unchanged_rows_keep_legacy_writes() -> None:
    fixture = _Fixture()
    fixture.capture.enabled = False
    staged = _staged(_record())
    _close(staged)
    assert fixture.goal_work()._commit(cast(Connection, fixture.connection), staged) is None
    assert fixture.kinds() == ["UPDATE"]
    unchanged = _Fixture()
    assert (
        unchanged.goal_work()._commit(cast(Connection, unchanged.connection), _staged(_record()))
        is None
    )
    assert unchanged.events == []


def test_goal_work_ordinary_change_is_not_mandatory() -> None:
    fixture = _Fixture()
    staged = _staged(_record())
    staged.record["availability"] = "available"
    GoalWorkStore._save(staged, staged.record)
    fixture.goal_work()._commit(cast(Connection, fixture.connection), staged)
    assert fixture.events[0][0] == "prepare" and fixture.events[0][4] is False


def test_goal_work_custody_outage_commits_close_with_gap_and_denies_ordinary_change() -> None:
    fixture = _Fixture(capture=_real_capture())
    staged = _staged(_record())
    _close(staged)
    assert fixture.goal_work()._commit(cast(Connection, fixture.connection), staged) is not None
    statements = [event[1] for event in fixture.events]
    update = next(index for index, sql in enumerate(statements) if sql.startswith("UPDATE"))
    gap = next(
        index
        for index, sql in enumerate(statements)
        if "INSERT INTO control.recovery_child_gaps" in sql
    )
    assert update < gap and fixture.events[gap][2]["family"] == GOAL_WORK_FAMILY

    ordinary = _Fixture(capture=_real_capture())
    staged = _staged(_record())
    staged.record["availability"] = "available"
    GoalWorkStore._save(staged, staged.record)
    with pytest.raises(ServiceFault):
        ordinary.goal_work()._commit(cast(Connection, ordinary.connection), staged)
    assert not any(event[1].startswith("UPDATE") for event in ordinary.events)


def _view(revision: int, lifecycle: str = "open", **changes: Any) -> dict[str, Any]:
    view: dict[str, Any] = {
        "taskRef": {"agentId": str(uuid4()), "taskId": str(uuid4())},
        "revision": revision,
        "lifecycle": lifecycle,
        "progress": "running",
        "executionObservation": {"state": "running"},
        "cancellation": {"state": "none", "childrenStopState": "none"},
        "externalEffectState": "unknown",
    }
    return view | changes


def test_root_observation_is_captured_monotonically(monkeypatch: pytest.MonkeyPatch) -> None:
    original = goal_work_module.validate_record  # type: ignore[attr-defined]

    def validate(name: str, value: Any) -> None:
        if name != "TaskView":
            original(name, value)

    monkeypatch.setattr(goal_work_module, "validate_record", validate)
    fixture = _Fixture()
    tracker = GoalWorkTracker(fixture.goal_work(), {})
    view = _view(4)
    staged = _staged(_record(requestState="accepted", taskRef=view["taskRef"]))
    tracker._observe(staged, view)
    GoalWorkStore._save(staged, staged.record)
    fixture.goal_work()._commit(cast(Connection, fixture.connection), staged)
    prepare = fixture.events[0]
    assert prepare[1] == "root_child_observed" and prepare[4] is False
    after = fixture.events[-1][2]
    assert (after.providerRevision, after.taskLifecycle) == (4, "open")

    # An older read keeps the newer proof; an equal revision must match its digest.
    newer = _staged(
        _record(requestState="accepted", taskRef=view["taskRef"]),
        stored_revision=5,
        stored_sha256="b" * 64,
    )
    tracker._observe(newer, view)
    assert not newer.changed()
    with pytest.raises(ServiceFault, match="^task_revision_conflict$"):
        tracker._observe(newer, _view(5, taskRef=view["taskRef"]))


def test_stop_message_is_delivered_only_after_terminal_proof() -> None:
    fixture = _Fixture()
    work = fixture.goal_work()
    tracker = GoalWorkTracker(work, {})
    delivered: list[Any] = []
    client = cast(Any, SimpleNamespace(deliver=delivered.append))
    key, action = uuid4(), uuid4()
    fixture.capture.deny = True
    with pytest.raises(_PublicationPending):
        tracker._deliver(client, action, [key], {"kind": "work.withdraw"})
    assert delivered == []
    fixture.capture.deny = False
    fixture.capture.pending_value = True
    tracker._deliver(client, action, [key], {"kind": "work.withdraw"})
    assert delivered == [{"kind": "work.withdraw"}]
    assert [event[0] for event in fixture.events if event[0] != "sql"][-3:] == [
        "publish",
        "publish_scope",
        "require",
    ]


def test_goal_work_dependents_require_publication_of_the_root_attempt() -> None:
    fixture = _Fixture()
    action = uuid4()
    require_goal_work_publication(fixture.store, cast(Connection, fixture.connection), action)
    assert fixture.events == [("require", GOAL_WORK_FAMILY, action)]
    fixture.capture.enabled = False
    fixture.events.clear()
    fixture.goal_work().require_published([action])
    assert fixture.events == []


def _attempt_row() -> dict[str, Any]:
    return {"action_id": uuid4(), "request_id": uuid4(), "provider_id": uuid4()}


def test_unclaimed_stop_records_mandatory_never_accepted_before_sql() -> None:
    fixture = _Fixture()
    parent, row = uuid4(), _attempt_row()
    record: dict[str, Any] = {"state": "prepared"}
    before = dict(record)
    record["childState"] = "never_accepted"
    key = fixture.delegation()._captured_save(
        cast(Connection, fixture.connection), "child_stop_intent", parent, row, before, record
    )
    # The latest relay is read first, and then the marker of a closed attempt.
    assert fixture.kinds() == ["SELECT", "SELECT", "prepare", "UPDATE", "save"]
    prepare, save = fixture.events[2], fixture.events[4]
    assert prepare[1:3] == ("child_stop_intent", row["action_id"]) and prepare[4] is True
    assert save[1] == key and save[2].childState == "never_accepted" and not save[2].claimed


def test_withdraw_stop_intent_retains_only_the_message_identity() -> None:
    parent, row = uuid4(), _attempt_row()
    task = {"agentId": str(uuid4()), "taskId": str(uuid4())}
    message: dict[str, Any] = {
        "kind": "task.cancel",
        "messageId": str(uuid4()),
        "payload": {"taskRef": task},
    }
    state = delegation_state(
        parent, row, {"claimId": str(uuid4()), "stopMessage": message}, provider_revision=None
    )
    assert state.stopKind == "task.cancel" and state.stopMessageId == message["messageId"]
    assert state.childTaskId == task["taskId"]
    assert "payload" not in state.model_dump_json()


def test_child_observation_rejects_older_or_regressing_revisions() -> None:
    parent, row = uuid4(), _attempt_row()
    task = {"agentId": str(uuid4()), "taskId": str(uuid4())}
    stored: dict[str, Any] = {
        "claimId": str(uuid4()),
        "childState": "finished",
        "childTaskRef": task,
    }
    # Older revision; regressing stop at an equal revision; and (F6) a conflicting
    # provider view at an equal revision.
    for observed, state, sha in (
        (4, "finished", "a" * 64),
        (5, "accepted", "a" * 64),
        (5, "finished", "b" * 64),
    ):
        fixture = _Fixture()
        fixture.connection.prior_revision = "5"
        with pytest.raises(ServiceFault, match="^task_revision_conflict$"):
            fixture.delegation()._captured_save(
                cast(Connection, fixture.connection),
                "child_observed",
                parent,
                row,
                stored,
                stored | {"childState": state},
                observed_revision=observed,
                observed_sha256=sha,
            )
        assert not any(event[1].startswith("UPDATE") for event in fixture.events[1:])
    fixture = _Fixture()
    fixture.connection.prior_revision = "5"
    fixture.delegation()._captured_save(
        cast(Connection, fixture.connection),
        "child_observed",
        parent,
        row,
        stored,
        stored | {"childExternalEffectState": "none", "rootReconciled": True},
        observed_revision=6,
        observed_sha256="c" * 64,
    )
    prepare, save = fixture.events[1], fixture.events[-1]
    assert prepare[1] == "child_observed" and prepare[4] is False
    assert prepare[5].providerRevision == 5 and save[2].providerRevision == 6
    assert (prepare[5].providerSha256, save[2].providerSha256) == ("a" * 64, "c" * 64)
    # The same view at an equal revision is not a conflict.
    same = _Fixture()
    same.connection.prior_revision = "5"
    same.delegation()._captured_save(
        cast(Connection, same.connection),
        "child_observed",
        parent,
        row,
        stored,
        stored | {"childExternalEffectState": "none"},
        observed_revision=5,
        observed_sha256="a" * 64,
    )
    assert save[2].rootReconciled and prepare[2] == row["action_id"]


def test_delegation_inactive_capture_keeps_legacy_write_and_outage_gaps_restrictions() -> None:
    parent, row = uuid4(), _attempt_row()
    fixture = _Fixture()
    fixture.capture.enabled = False
    assert (
        fixture.delegation()._captured_save(
            cast(Connection, fixture.connection),
            "child_observed",
            parent,
            row,
            {},
            {"childState": "uncertain"},
        )
        is None
    )
    assert fixture.kinds() == ["UPDATE"]

    outage = _Fixture(capture=_real_capture())
    outage.delegation()._captured_save(
        cast(Connection, outage.connection),
        "child_stop_intent",
        parent,
        row,
        {},
        {"childState": "never_accepted"},
    )
    gaps = [
        event for event in outage.events if "INSERT INTO control.recovery_child_gaps" in event[1]
    ]
    assert gaps and gaps[0][2]["family"] == DELEGATION_FAMILY

    denied = _Fixture(capture=_real_capture())
    claim = {"claimId": str(uuid4())}
    with pytest.raises(ServiceFault):
        denied.delegation()._captured_save(
            cast(Connection, denied.connection),
            "child_observed",
            parent,
            row,
            claim,
            claim | {"childState": "uncertain"},
        )
    assert not any(event[1].startswith("UPDATE") for event in denied.events)


def test_delegation_stop_delivery_waits_for_published_intent() -> None:
    fixture = _Fixture()
    fixture.capture.deny = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        fixture.delegation()._require_published(uuid4(), [uuid4()])
    fixture.capture.deny = False
    fixture.capture.publish_fails = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        fixture.delegation()._require_published(uuid4(), [uuid4()])
    # Best-effort publication after an owning commit leaves the relay pending.
    fixture.delegation()._publish_best_effort([uuid4()])
