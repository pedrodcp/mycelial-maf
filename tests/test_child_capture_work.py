"""Provider N3/S2/S3/S5 child capture wiring in work.py and cancellation.py (ticket 46).

These unit tests drive the owning methods with an in-memory capture recorder and
a scripted connection. They check ordering (intent before mutation, relay in
the owning transaction, terminal before acknowledgement), custody outage for
mandatory and ordinary changes, exact-retry keys, concurrent conflicts and the
unchanged legacy path when capture is inactive. PostgreSQL behaviour is covered
by ``tests/integration/test_recovery_child_work_postgres.py``.
"""

from __future__ import annotations

import copy
from contextlib import contextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services.cancellation import (
    TaskCancellation,
    begin_child_change,
    change_key,
    complete_child_change,
    task_cancellation_state,
)
from mycelial.services.recovery_child_change_types import (
    CHILD_OPERATIONS,
    ChildChangePlan,
    DelegationState,
    ProviderDecisionState,
    TaskCancellationState,
    mandatory_rule,
    provider_decision_subject,
)
from mycelial.services.recovery_child_changes import ChildCapture, PreparedChild
from mycelial.services.settings import ServiceFault
from mycelial.services.work import WorkStore, provider_decision_state

PAST = "2020-01-01T00:00:00Z"


@dataclass
class FakeCapture:
    """Mirror ChildCapture's custody contract without a journal or database."""

    enabled: bool = True
    custody: bool = True
    prepared: list[ChildChangePlan] = field(default_factory=list)
    relays: dict[UUID, tuple[tuple[str, UUID], Any, bool]] = field(default_factory=dict)
    gaps: set[tuple[str, UUID]] = field(default_factory=set)

    def active(self, connection: Any) -> bool:
        return self.enabled

    def pending(self, connection: Any, family: str, subject: UUID) -> bool:
        return (family, subject) in self.gaps or any(
            scope == (family, subject) and not published
            for scope, _, published in self.relays.values()
        )

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        if self.enabled and self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")

    def require_child_history(self, connection: Any, subjects: list[tuple[str, UUID]]) -> None:
        for family, subject in subjects:
            self.require(connection, family, subject)

    def prepare(
        self,
        connection: Any,
        operation: Any,
        subject: UUID,
        key: UUID,
        before: Any,
        *,
        mandatory: bool = False,
        **_: Any,
    ) -> PreparedChild | None:
        if not self.enabled:
            return None
        mandatory = mandatory_rule(operation) == "always" or mandatory
        plan = ChildChangePlan(
            operation=operation,
            changeId=str(key),
            subjectId=str(subject),
            mandatory=mandatory,
            before=before,
        )
        self.prepared.append(plan)
        if not mandatory:
            self.require(connection, plan.family, subject)
        if not self.custody:
            if not mandatory:
                raise ServiceFault("journal_unavailable")
            return PreparedChild(plan, None, None, True)
        return PreparedChild(plan, cast(Any, object()), cast(Any, object()), mandatory)

    def retain_gap(self, connection: Any, family: str, subject: UUID, key: UUID) -> None:
        self.gaps.add((family, subject))

    def save(self, connection: Any, prepared: PreparedChild | None, after: Any) -> None:
        if prepared is None:
            return
        try:
            prepared.plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        scope = (prepared.plan.family, UUID(prepared.plan.subjectId))
        if prepared.receipt is None:
            self.gaps.add(scope)
            return
        self.relays[prepared.key] = (scope, after, False)

    def publish_scope(self, family: str, subject: UUID) -> None:
        if not self.custody:
            return
        for key, (scope, after, _) in list(self.relays.items()):
            if scope == (family, subject):
                self.relays[key] = (scope, after, True)

    def publish_due(self) -> None:
        for family, subject in {scope for scope, _, _ in self.relays.values()}:
            self.publish_scope(family, subject)

    # Batched delegation proofs used by TaskCancellation._published_stops.
    def delegation_rows(self, connection: Any, subjects: list[UUID]) -> dict[UUID, Any]:
        return {
            subject: connection.delegations[subject]
            for subject in subjects
            if subject in connection.delegations
            and not self.pending(connection, "work_attempts", subject)
        }

    @staticmethod
    def prove_delegations(selected: dict[UUID, Any]) -> dict[UUID, Any]:
        return {
            subject: SimpleNamespace(
                operation=row.get("operation", "child_observed"), after=row["after"]
            )
            for subject, row in selected.items()
            if row["terminal"] is not None
        }


@dataclass
class _Result:
    value: Any = None
    rows: list[dict[str, Any]] = field(default_factory=list)

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def one(self) -> Any:
        return self.value

    def mappings(self) -> _Result:
        return self

    def one_or_none(self) -> Any:
        return self.rows[0] if self.rows else None

    def __iter__(self) -> Any:
        return iter(self.rows)


@dataclass
class ScriptedConnection:
    """Answer the fixed owner queries this module issues."""

    task_revision: int | None = 1
    decision_revision: int | None = 1
    attempts: list[dict[str, Any]] = field(default_factory=list)
    delegations: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    tombstone: bool = False
    statements: list[str] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = str(statement)
        self.statements.append(sql)
        parameters = parameters or {}
        if "FROM control.work_tasks" in sql and "FOR UPDATE" in sql:
            return _Result(self.task_revision)
        if "FROM control.work_requests" in sql and "FOR UPDATE" in sql:
            return _Result(self.decision_revision)
        if "count(*)" in sql and "work_attempts" in sql:
            stopped = sum(
                1 for row in self.attempts if row["child_state"] in {"finished", "never_accepted"}
            )
            return _Result((len(self.attempts), stopped))
        if "FROM control.work_attempts" in sql:
            return _Result(rows=self.attempts[: parameters["limit"]])
        if "work_withdrawals" in sql:
            return _Result(self.tombstone)
        if "worker_jobs" in sql:
            return _Result(None)
        raise AssertionError(sql)


@dataclass
class FakeWork:
    store: Any
    saved: list[dict[str, Any]] = field(default_factory=list)
    released: list[Any] = field(default_factory=list)

    def _advance_task(self, connection: Any, task: dict[str, Any]) -> None:
        return None

    def _save_task(self, connection: Any, task: dict[str, Any]) -> None:
        self.saved.append(copy.deepcopy(task["record"]))

    def _load(self, connection: Any, sender: UUID, request: UUID) -> dict[str, Any]:
        return {"requester_id": sender, "request_id": request, "reserved": True}

    def _release(self, connection: Any, row: dict[str, Any]) -> None:
        self.released.append(row["request_id"])

    def _save(self, connection: Any, row: dict[str, Any]) -> None:
        return None


def _task(**cancellation: Any) -> dict[str, Any]:
    state = {"state": "none", "updatedAt": PAST, "childrenStopState": "none"} | cancellation
    return {
        "task_id": uuid4(),
        "requester_id": uuid4(),
        "request_id": uuid4(),
        "record": {
            "revision": 1,
            "updatedAt": PAST,
            "lifecycle": "open",
            "progress": "waiting",
            "waitReasons": ["capacity"],
            "cancellation": state,
        },
    }


def _cancellation(capture: FakeCapture) -> tuple[TaskCancellation, FakeWork]:
    work = FakeWork(SimpleNamespace(child=capture))
    return TaskCancellation(cast(Any, work)), work


def test_cancel_intent_is_captured_before_and_after_and_published_before_use() -> None:
    capture = FakeCapture()
    cancellation, work = _cancellation(capture)
    task, connection = _task(), ScriptedConnection()
    cancellation.request(cast(Any, connection), task, "owner_cancelled")
    plan = capture.prepared[-1]
    assert plan.operation == "task_cancel_requested" and plan.mandatory
    assert isinstance(plan.before, TaskCancellationState)
    assert plan.before.cancellationState == "none" and plan.before.revision == 1
    # The intent was reserved under the row lock before the task changed.
    assert any("FOR UPDATE" in sql for sql in connection.statements)
    assert work.saved[-1]["cancellation"]["state"] == "requested"
    (_, after, published) = capture.relays[UUID(plan.changeId)]
    assert after.reason == "owner_cancelled" and after.revision == 2 and not published
    # Dependents are denied until the terminal exists.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require(connection, "work_tasks", task["task_id"])
    capture.publish_scope("work_tasks", task["task_id"])
    capture.require(connection, "work_tasks", task["task_id"])


def test_cancel_intent_still_commits_with_a_gap_during_custody_outage() -> None:
    capture = FakeCapture(custody=False)
    cancellation, work = _cancellation(capture)
    task = _task()
    cancellation.request(cast(Any, ScriptedConnection()), task, "security_restricted")
    assert work.saved[-1]["cancellation"]["reason"] == "security_restricted"
    assert ("work_tasks", task["task_id"]) in capture.gaps
    capture.publish_scope("work_tasks", task["task_id"])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require(None, "work_tasks", task["task_id"])


def test_exact_retry_reuses_the_change_key_and_a_new_state_gets_a_new_one() -> None:
    task = _task()
    first = task_cancellation_state(task)
    retry = task_cancellation_state(copy.deepcopy(task))
    subject = UUID(first.taskId)
    assert change_key(subject, "task_cancel_requested", first) == change_key(
        subject, "task_cancel_requested", retry
    )
    task["record"]["revision"] = 2
    assert change_key(subject, "task_cancel_requested", first) != change_key(
        subject, "task_cancel_requested", task_cancellation_state(task)
    )
    assert change_key(subject, "task_cancel_settled", first) != change_key(
        subject, "task_cancel_requested", first
    )


def test_a_concurrent_task_change_is_a_conflict_not_a_second_intent() -> None:
    capture = FakeCapture()
    cancellation, work = _cancellation(capture)
    with pytest.raises(ServiceFault, match="^conflict$"):
        cancellation.request(
            cast(Any, ScriptedConnection(task_revision=2)), _task(), "owner_cancelled"
        )
    assert not work.saved and not capture.prepared


def test_inactive_capture_keeps_the_legacy_path() -> None:
    capture = FakeCapture(enabled=False)
    cancellation, work = _cancellation(capture)
    connection = ScriptedConnection()
    task = _task()
    cancellation.request(cast(Any, connection), task, "owner_cancelled")
    assert work.saved[-1]["cancellation"]["state"] == "requested"
    assert not capture.prepared and not capture.relays and not capture.gaps
    assert not any("FOR UPDATE" in sql for sql in connection.statements)
    assert (
        begin_child_change(
            cast(Any, SimpleNamespace(child=capture)),
            cast(Any, connection),
            "task_cancel_requested",
            task["task_id"],
            lambda: task_cancellation_state(task),
            fallback="1",
        )
        is None
    )


def test_settlement_waits_for_published_intent_and_keeps_the_hold() -> None:
    capture = FakeCapture()
    cancellation, work = _cancellation(capture)
    task, connection = _task(), ScriptedConnection()
    cancellation.request(cast(Any, connection), task, "owner_cancelled")
    connection.task_revision = 2
    saved = len(work.saved)
    # The S2 intent is unpublished: the ordinary S3 change is deferred, not raised.
    cancellation.settle_pending(cast(Any, connection), task)
    assert len(work.saved) == saved and not work.released
    capture.publish_scope("work_tasks", task["task_id"])
    cancellation.settle_pending(cast(Any, connection), task)
    assert work.released == [task["request_id"]]
    plan = capture.prepared[-1]
    assert plan.operation == "task_cancel_settled" and not plan.mandatory
    (_, after, published) = capture.relays[UUID(plan.changeId)]
    assert after.lifecycle == "cancelled" and after.cancellationState == "confirmed"
    assert after.reason == "owner_cancelled" and not published


def test_settlement_is_deferred_during_custody_outage() -> None:
    capture = FakeCapture()
    cancellation, work = _cancellation(capture)
    task, connection = _task(), ScriptedConnection()
    cancellation.request(cast(Any, connection), task, "owner_cancelled")
    capture.publish_scope("work_tasks", task["task_id"])
    capture.custody = False
    connection.task_revision = 2
    cancellation.confirm(cast(Any, connection), task)
    assert task["record"]["cancellation"]["state"] == "requested"
    assert len(work.saved) == 1 and not capture.gaps


def _attempt(connection: ScriptedConnection, parent: dict[str, Any], **relay: Any) -> UUID:
    action = uuid4()
    connection.attempts.append({"action_id": action, "child_state": "finished"})
    if relay:
        connection.delegations[action] = relay
    return action


def _delegation(parent: dict[str, Any], action: UUID, **changes: Any) -> DelegationState:
    values: dict[str, Any] = {
        "parentTaskId": str(parent["task_id"]),
        "actionId": str(action),
        "requestId": str(uuid4()),
        "providerId": str(uuid4()),
        "claimed": True,
        "stopKind": "none",
        "childState": "finished",
        "childTaskId": str(uuid4()),
        "providerRevision": 3,
        "providerSha256": "c" * 64,
    }
    return DelegationState.model_validate(values | changes)


def test_children_count_as_stopped_only_from_published_child_records() -> None:
    capture = FakeCapture()
    cancellation, _ = _cancellation(capture)
    parent, connection = _task(), ScriptedConnection()
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "none"

    # The local row says finished but no published S1 exists yet.
    action = _attempt(connection, parent)
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"

    connection.delegations[action] = {"after": _delegation(parent, action), "terminal": None}
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"

    connection.delegations[action] = {"after": _delegation(parent, action), "terminal": object()}
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "confirmed"

    # The N5 no-claim stop intent also counts; any other operation never does.
    connection.delegations[action] = {
        "after": _delegation(parent, action),
        "terminal": object(),
        "operation": "child_stop_intent",
    }
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "confirmed"
    connection.delegations[action] = {
        "after": _delegation(parent, action),
        "terminal": object(),
        "operation": "decision_observed",
    }
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"
    connection.delegations[action] = {"after": _delegation(parent, action), "terminal": object()}

    # A pending or gapped later record of the attempt keeps the hold.
    capture.gaps.add(("work_attempts", action))
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"
    capture.gaps.clear()

    # A record for another parent or a disagreeing state never confirms.
    other = _task()
    connection.delegations[action] = {"after": _delegation(other, action), "terminal": object()}
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"
    connection.delegations[action] = {
        "after": _delegation(parent, action, childState="accepted"),
        "terminal": object(),
    }
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "unconfirmed"


def test_children_state_legacy_count_is_unchanged_when_inactive() -> None:
    cancellation, _ = _cancellation(FakeCapture(enabled=False))
    parent, connection = _task(), ScriptedConnection()
    _attempt(connection, parent)
    cancellation.children_state(cast(Any, connection), parent)
    assert parent["record"]["cancellation"]["childrenStopState"] == "confirmed"


def _work(capture: FakeCapture) -> WorkStore:
    work = object.__new__(WorkStore)
    work.store = cast(Any, SimpleNamespace(child=capture, pools=_Pools()))
    work.accounting = cast(Any, SimpleNamespace(active=lambda connection: True))
    work.cancellation = TaskCancellation(work)
    work.saved = []  # type: ignore[attr-defined]
    work._save = lambda connection, row: work.saved.append(copy.deepcopy(row))  # type: ignore[attr-defined,method-assign]
    return work


class _Pools:
    def __init__(self) -> None:
        self.control = self

    @contextmanager
    def begin(self) -> Any:
        yield ScriptedConnection()


def _request(**decision: Any) -> dict[str, Any]:
    requester, request = uuid4(), uuid4()
    values = {
        "requestId": str(request),
        "requesterAgentId": str(requester),
        "revision": 1,
        "updatedAt": PAST,
        "decision": "pending",
    }
    return {
        "requester_id": requester,
        "request_id": request,
        "message_sha256": "d" * 64,
        "reserved": True,
        "decision": values | decision,
    }


def _subject(row: dict[str, Any]) -> UUID:
    return provider_decision_subject(row["requester_id"], row["request_id"])


def test_two_requesters_reusing_one_request_id_get_independent_subjects() -> None:
    capture = FakeCapture(custody=False)
    work = _work(capture)
    victim, attacker = _request(), _request()
    # The attacker reuses the victim's request ID under its own requester ID.
    attacker["request_id"] = victim["request_id"]
    attacker["decision"]["requestId"] = victim["decision"]["requestId"]
    assert _subject(victim) != _subject(attacker)
    assert _subject(victim) == provider_decision_subject(
        str(victim["requester_id"]), str(victim["request_id"])
    )
    # The attacker's withdrawal commits with a gap during custody outage.
    work._close(cast(Any, ScriptedConnection()), attacker, "withdrawn", "x")
    assert capture.gaps == {("work_tasks", _subject(attacker))}
    # The victim's own negative decision is still recorded and published normally.
    capture.custody = True
    work._close(cast(Any, ScriptedConnection()), victim, "declined", "busy")
    decision = dict(victim["decision"])
    work._request_decision = lambda *args: decision  # type: ignore[method-assign]
    assert work.request(cast(Any, None), victim["request_id"])["decision"] == "declined"
    assert capture.prepared[-1].subjectId == str(_subject(victim))
    # The attacker's own reads stay denied by its gap.
    blocked = dict(attacker["decision"])
    work._request_decision = lambda *args: blocked  # type: ignore[method-assign]
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.request(cast(Any, None), attacker["request_id"])


def test_provider_decline_is_captured_as_closed_facts_without_free_text() -> None:
    capture = FakeCapture()
    work = _work(capture)
    row = _request()
    work._close(cast(Any, ScriptedConnection()), row, "declined", "policy_denied")
    plan = capture.prepared[-1]
    assert plan.operation == "provider_decision_closed" and plan.mandatory
    assert isinstance(plan.before, ProviderDecisionState) and plan.before.decision == "pending"
    (_, after, published) = capture.relays[UUID(plan.changeId)]
    assert after.decision == "declined" and after.declineCode == "policy_denied"
    assert after.revision == 2 and not published
    assert "message" not in after.model_dump()
    # The release decision of ticket 44 C2 is left to accounting, unchanged.
    assert work.saved[-1]["reserved"] is True  # type: ignore[attr-defined]


def test_withdrawal_and_expiry_commit_with_a_gap_during_outage() -> None:
    capture = FakeCapture(custody=False)
    work = _work(capture)
    withdrawn, expired = _request(), _request()
    # Without a tombstone (capture-gap delivery) the closure still records.
    work._close(cast(Any, ScriptedConnection(tombstone=False)), withdrawn, "withdrawn", "x")
    work._close(cast(Any, ScriptedConnection()), expired, "expired", "deadline_elapsed")
    assert capture.prepared[0].operation == "request_withdrawn"
    assert capture.prepared[1].operation == "provider_decision_closed"
    assert ("work_tasks", _subject(withdrawn)) in capture.gaps
    assert ("work_tasks", _subject(expired)) in capture.gaps
    assert withdrawn["decision"]["decision"] == "withdrawn"
    assert expired["decision"]["decision"] == "expired"


def test_closing_a_request_changed_by_another_owner_is_a_conflict() -> None:
    capture = FakeCapture()
    work = _work(capture)
    row = _request()
    with pytest.raises(ServiceFault, match="^conflict$"):
        work._close(cast(Any, ScriptedConnection(decision_revision=2)), row, "expired", "x")
    assert row["decision"]["decision"] == "pending" and not work.saved  # type: ignore[attr-defined]


def test_request_read_returns_a_negative_decision_only_after_its_terminal() -> None:
    capture = FakeCapture()
    work = _work(capture)
    row = _request()
    work._close(cast(Any, ScriptedConnection()), row, "declined", "busy")
    decision = dict(row["decision"])
    work._request_decision = lambda *args: decision  # type: ignore[method-assign]
    capture.custody = False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.request(cast(Any, None), row["request_id"])
    capture.custody = True
    assert work.request(cast(Any, None), row["request_id"])["decision"] == "declined"
    # A pending decision needs no N3 terminal.
    pending = _request()
    work._request_decision = lambda *args: dict(pending["decision"])  # type: ignore[method-assign]
    capture.gaps.add(("work_tasks", _subject(pending)))
    assert work.request(cast(Any, None), pending["request_id"])["decision"] == "pending"


def test_tombstone_projection_binds_the_withdrawal_message() -> None:
    requester, request = uuid4(), uuid4()
    row: dict[str, Any] = {
        "requester_id": requester,
        "request_id": request,
        "message_sha256": "e" * 64,
    }
    state = provider_decision_state(
        row,
        {"decision": "withdrawn", "revision": 1, "decidedAt": "2026-11-21T12:00:00Z"},
        withdrawal_recorded=True,
    )
    assert state.messageSha256 == "e" * 64 and state.withdrawalRecorded
    pending = provider_decision_state(row, {"decision": "pending", "revision": 0})
    plan = ChildChangePlan(
        operation="request_withdrawn",
        changeId=str(change_key(request, "request_withdrawn", pending)),
        subjectId=str(provider_decision_subject(requester, request)),
        mandatory=True,
        before=pending,
    )
    plan.validate_completion(state)


def _open_task(**cancellation: Any) -> dict[str, Any]:
    task = _task(**cancellation)
    task.update(input_received=True, input_delete_by=None)
    task["record"].update(
        acceptedTerms={"completeBy": PAST},
        executionObservation={"state": "running"},
    )
    return task


def test_expiry_sets_mandatory_intent_and_keeps_an_original_reason() -> None:
    capture = FakeCapture(custody=False)
    work = _work(capture)
    work.input_expiry = lambda connection, row: None  # type: ignore[method-assign]
    saved: list[dict[str, Any]] = []
    work._save_task = lambda connection, row: saved.append(copy.deepcopy(row["record"]))  # type: ignore[method-assign]
    fresh = _open_task()
    work._advance_task(cast(Any, ScriptedConnection()), fresh)
    assert saved[-1]["lifecycle"] == "expired"
    assert saved[-1]["cancellation"]["reason"] == "deadline_elapsed"
    assert ("work_tasks", fresh["task_id"]) in capture.gaps

    capture.custody = True
    existing = _open_task(state="requested", reason="owner_cancelled", updatedAt=PAST)
    work._advance_task(cast(Any, ScriptedConnection()), existing)
    cancellation = saved[-1]["cancellation"]
    assert cancellation == {
        "state": "requested",
        "reason": "owner_cancelled",
        "updatedAt": PAST,
        "childrenStopState": "none",
    }
    plan = capture.prepared[-1]
    assert plan.operation == "task_cancel_requested"
    assert capture.relays[UUID(plan.changeId)][1].reason == "owner_cancelled"


def test_expiry_legacy_path_still_overwrites_when_capture_is_inactive() -> None:
    work = _work(FakeCapture(enabled=False))
    work.input_expiry = lambda connection, row: None  # type: ignore[method-assign]
    work._save_task = lambda connection, row: None  # type: ignore[method-assign]
    task = _open_task(state="requested", reason="owner_cancelled", updatedAt=PAST)
    work._advance_task(cast(Any, ScriptedConnection()), task)
    assert task["record"]["cancellation"]["reason"] == "deadline_elapsed"


def test_parent_history_guard_covers_the_task_and_every_child_attempt() -> None:
    capture = FakeCapture()
    work = _work(capture)
    parent, connection = _task(), ScriptedConnection()
    action = _attempt(connection, parent)
    work.require_child_history(cast(Any, connection), parent)
    capture.gaps.add(("work_attempts", action))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.require_child_history(cast(Any, connection), parent)
    capture.gaps.clear()
    capture.gaps.add(("work_tasks", parent["task_id"]))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.require_child_history(cast(Any, connection), parent)
    work.store.child.enabled = False  # type: ignore[attr-defined]
    work.require_child_history(cast(Any, connection), parent)


def test_unrepresentable_mandatory_facts_still_restrict_with_a_gap() -> None:
    capture = FakeCapture()
    store = cast(Any, SimpleNamespace(child=capture))
    task = _task()
    task["requester_id"] = UUID(int=1)  # Not a UUIDv4 identity.
    step = begin_child_change(
        store,
        cast(Any, ScriptedConnection()),
        "task_cancel_requested",
        task["task_id"],
        lambda: task_cancellation_state(task),
        fallback="1",
    )
    assert step is not None and step.prepared is None and step.mandatory
    complete_child_change(store, cast(Any, None), step, lambda: task_cancellation_state(task))
    assert ("work_tasks", task["task_id"]) in capture.gaps
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        begin_child_change(
            store,
            cast(Any, ScriptedConnection()),
            "task_cancel_settled",
            task["task_id"],
            lambda: task_cancellation_state(task),
            fallback="1",
        )


def test_real_capture_gaps_mandatory_cancel_intent_without_custody() -> None:
    @dataclass
    class Recorder:
        statements: list[tuple[str, Any]] = field(default_factory=list)

        def execute(self, statement: Any, parameters: Any = None) -> _Result:
            self.statements.append((str(statement), parameters))
            return _Result(0)

    settings = SimpleNamespace(kind="agent", recovery_journal_profile="/nonexistent/child.json")
    capture = ChildCapture(cast(Any, SimpleNamespace(settings=settings)))
    task = _task()
    connection = Recorder()
    step = begin_child_change(
        cast(Any, SimpleNamespace(child=capture)),
        cast(Any, connection),
        "task_cancel_requested",
        task["task_id"],
        lambda: task_cancellation_state(task),
        fallback="1",
    )
    assert step is not None and step.prepared is not None and step.prepared.receipt is None
    task["record"]["cancellation"].update(
        state="requested", reason="goal_cancelled", updatedAt="2026-11-21T12:00:00Z"
    )
    task["record"].update(revision=2, updatedAt="2026-11-21T12:00:00Z")
    connection.statements.clear()
    complete_child_change(
        cast(Any, SimpleNamespace(child=capture)),
        cast(Any, connection),
        step,
        lambda: task_cancellation_state(task),
    )
    assert len(connection.statements) == 1
    sql, parameters = connection.statements[0]
    assert "recovery_child_gaps" in sql and parameters["family"] == "work_tasks"
    assert CHILD_OPERATIONS["task_cancel_requested"][0] == "work_tasks"
