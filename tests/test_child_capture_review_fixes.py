"""Check ticket 46 review fixes with the real ``ChildCapture`` (F1, F3, F4, F7).

The capture under test is the real :class:`ChildCapture`. Only its storage and
custody edges are replaced: an in-memory relay table that answers the fixed SQL
the capture issues, an in-memory custodian that issues receipts, and a profile
whose signatures are not checked. Ordering bugs between the owning transaction,
publication and the dependent aggregate (F3, F4) are therefore exercised with
the same ``pending``/``require``/``publish`` code that runs in production.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest

from mycelial.services import recovery_child_changes as child_module
from mycelial.services.cancellation import TaskCancellation
from mycelial.services.delegation_tracker import DelegationTracker
from mycelial.services.goal_work import (
    GoalWorkStore,
    GoalWorkTracker,
    _GoalWorkRow,
)
from mycelial.services.recovery_child_change_types import DelegationState, ProviderDecisionState
from mycelial.services.recovery_child_changes import (
    MAX_PENDING_RELAYS,
    ChildCapture,
    _Relay,
)
from mycelial.services.recovery_journal import (
    AppendReceipt,
    AuthorityRef,
    ChildChangeCapsule,
    ChildChangeIntent,
)
from mycelial.services.settings import ServiceFault

PAST = "2020-01-01T00:00:00Z"
DIGEST = "d" * 64


@dataclass
class _Result:
    value: Any = None
    rows: list[Any] = field(default_factory=list)

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def one(self) -> Any:
        return self.value

    def one_or_none(self) -> Any:
        if self.rows:
            return self.rows[0]
        return self.value

    def mappings(self) -> _Result:
        return self

    def scalars(self) -> _Result:
        return self

    def all(self) -> list[Any]:
        return list(self.rows)

    def __iter__(self) -> Iterator[Any]:
        return iter(self.rows)


@dataclass
class _Database:
    """Answer the capture's fixed relay SQL plus the owners' domain queries."""

    relays: list[dict[str, Any]] = field(default_factory=list)
    gaps: dict[tuple[str, str], str] = field(default_factory=dict)
    # Requester of a peer-originated unknown-subject gap, keyed like ``gaps``.
    gap_requesters: dict[tuple[str, str], str] = field(default_factory=dict)
    tasks: dict[str, dict[str, Any]] = field(default_factory=dict)
    attempts: dict[str, dict[str, Any]] = field(default_factory=dict)
    goal_work_updates: list[dict[str, Any]] = field(default_factory=list)
    log: list[str] = field(default_factory=list)
    info: dict[str, Any] = field(default_factory=dict)

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        yield

    def raw_relay(self, family: str, subject: UUID, *, published: bool) -> None:
        """Seed a relay row that only the pending and count queries look at."""
        self.relays.append(
            {
                "ordinal": len(self.relays) + 1,
                "change_id": str(uuid4()),
                "family": family,
                "subject": str(subject),
                "profile_sha256": DIGEST,
                "capsule": {},
                "intent_receipt": {},
                "terminal_receipt": {} if published else None,
            }
        )

    def _scope(self, parameters: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            row
            for row in self.relays
            if row["family"] == parameters["family"]
            and row["subject"] == str(parameters["subject"])
        ]

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        self.log.append(sql)
        values = parameters or {}
        result = self._relay_sql(sql, values)
        if result is None:
            result = self._domain_sql(sql, values)
        return result

    def _relay_sql(self, sql: str, values: dict[str, Any]) -> _Result | None:
        if sql.startswith("INSERT INTO control.recovery_child_changes"):
            self.relays.append(
                {
                    "ordinal": len(self.relays) + 1,
                    "change_id": str(values["change"]),
                    "family": values["family"],
                    "subject": str(values["subject"]),
                    "profile_sha256": values["digest"],
                    "capsule": json.loads(values["capsule"]),
                    "intent_receipt": json.loads(values["intent"]),
                    "terminal_receipt": None,
                }
            )
            return _Result()
        if sql.startswith("INSERT INTO control.recovery_child_gaps"):
            scope = (values["family"], str(values["subject"]))
            if scope not in self.gaps:
                self.gaps[scope] = str(values["change"])
                if values.get("requester") is not None:
                    self.gap_requesters[scope] = str(values["requester"])
            return _Result()
        if sql.startswith("UPDATE control.recovery_child_changes SET terminal_receipt"):
            for row in self.relays:
                if row["change_id"] == str(values["change"]) and row["terminal_receipt"] is None:
                    row["terminal_receipt"] = json.loads(values["receipt"])
            return _Result()
        if "WHERE first_change_id=:key" in sql:
            found = str(values["key"]) in self.gaps.values()
            return _Result(1 if found else None)
        if "FROM control.recovery_relay_tombstones" in sql:
            return _Result()  # No attempt in these cases has a marker (ticket 62).
        if "recovery_child_changes" not in sql and "recovery_child_gaps" not in sql:
            return None
        if sql.startswith("SELECT count(*) FROM control.recovery_child_changes"):
            unpublished = sum(1 for row in self.relays if row["terminal_receipt"] is None)
            return _Result(unpublished)
        if "FILTER (WHERE requester_id=:requester)" in sql:
            requester = str(values["requester"])
            owned = sum(1 for owner in self.gap_requesters.values() if owner == requester)
            return _Result((owned, len(self.gaps)))
        if "unnest(CAST(:subjects AS uuid[]))" in sql:
            return _Result(rows=self._latest_delegations(values["subjects"]))
        if "unnest" in sql:
            wanted = set(zip(values["families"], values["subjects"], strict=True))
            if "recovery_child_gaps g" in sql:
                return _Result(any(key in wanted for key in self.gaps))
            rows = [row for row in self.relays if (row["family"], row["subject"]) in wanted]
            return _Result(rows=rows[: values["limit"]])
        if "EXISTS(SELECT FROM control.recovery_child_gaps WHERE family" in sql:
            scope = (values["family"], str(values["subject"]))
            unpublished = any(row["terminal_receipt"] is None for row in self._scope(values))
            return _Result(scope in self.gaps or unpublished)
        if "WHERE change_id=:change" in sql:
            rows = [row for row in self.relays if row["change_id"] == str(values["change"])]
            return _Result(rows=rows)
        if sql.startswith("SELECT change_id FROM"):
            rows = self._scope(values) if "family=:family" in sql else self.relays
            keys = [UUID(row["change_id"]) for row in rows if row["terminal_receipt"] is None]
            return _Result(rows=keys[: values["limit"]])
        rows = self._scope(values)
        if "'kind'='delegation'" in sql:
            rows = [
                row for row in rows if row["capsule"].get("after", {}).get("kind") == "delegation"
            ]
        latest = rows[-1:] if rows else []
        if "providerRevision" in sql:
            if not latest:
                return _Result(None)
            after = latest[0]["capsule"]["after"]
            revision = after.get("providerRevision")
            return _Result(
                (None if revision is None else str(revision), after.get("providerSha256"))
            )
        return _Result(rows=latest)

    def _latest_delegations(self, subjects: list[str]) -> list[dict[str, Any]]:
        """Return each subject's newest delegation relay unless it is gapped or pending."""
        selected: list[dict[str, Any]] = []
        for subject in subjects:
            rows = self._scope({"family": "work_attempts", "subject": subject})
            if ("work_attempts", subject) in self.gaps or any(
                row["terminal_receipt"] is None for row in rows
            ):
                continue
            rows = [r for r in rows if r["capsule"].get("after", {}).get("kind") == "delegation"]
            selected.extend(row | {"subject": UUID(subject)} for row in rows[-1:])
        return selected

    def _domain_sql(self, sql: str, values: dict[str, Any]) -> _Result:
        if sql.startswith("SELECT requester_id FROM control.work_tasks"):
            task = self.tasks.get(str(values["task"]))
            return _Result(None if task is None else task["requester_id"])
        if "FROM control.work_tasks" in sql and "FOR UPDATE" in sql:
            return _Result(self.tasks[str(values["task"])]["record"]["revision"])
        if sql.startswith("SELECT a.action_id,a.record->>'childState'"):
            rows = [
                {"action_id": UUID(action), "child_state": row["record"].get("childState")}
                for action, row in sorted(self.attempts.items())
                if row["parent"] == values["task"]
            ]
            return _Result(rows=rows[: values["limit"]])
        if "control.worker_jobs" in sql:
            return _Result(None)
        if sql.startswith("UPDATE control.work_attempts SET record"):
            self.attempts[str(values["action"])]["record"] = json.loads(values["record"])
            return _Result()
        if sql.startswith("UPDATE control.goal_work"):
            self.goal_work_updates.append(dict(values))
            return _Result()
        raise AssertionError(sql)


class _Custodian:
    """Issue intent and commit receipts; a named key or an outage fails."""

    def __init__(self) -> None:
        self.sequence = 0
        self.down = False
        self.failing: set[str] = set()
        self.committed: list[str] = []
        self.reserve_fault: ServiceFault | None = None
        self.reserve_failing: set[str] = set()

    def __call__(self, path: Path, *, deadline: float | None = None) -> _Custodian:
        return self

    def __enter__(self) -> _Custodian:
        if self.down:
            raise OSError("custody unavailable")
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def _receipt(self, phase: str, transaction: str, binding: str) -> AppendReceipt:
        self.sequence += 1
        return AppendReceipt(
            authorityRef=AuthorityRef(kind="agent", id=str(uuid4())),
            streamId=str(uuid4()),
            epoch=1,
            transactionId=transaction,
            phase=cast(Any, phase),
            sequence=self.sequence,
            recordHash=hashlib.sha256(f"{phase}:{transaction}".encode()).hexdigest(),
            bindingSha256=binding,
            keyId="test-key",
        )

    def reserve_child_change(self, intent: ChildChangeIntent) -> AppendReceipt:
        if self.reserve_fault is not None:
            raise self.reserve_fault
        if intent.plan.operation in self.reserve_failing:
            raise ServiceFault("journal_unavailable")
        return self._receipt("intent", intent.transactionId, intent.bindingSha256)

    def commit_intent(self, receipt: AppendReceipt, capsule: ChildChangeCapsule) -> AppendReceipt:
        if capsule.plan.changeId in self.failing:
            raise ServiceFault("journal_conflict", 409)
        self.committed.append(capsule.plan.changeId)
        return self._receipt("commit", receipt.transactionId, receipt.bindingSha256)


def _validate(row: Any, profile: Any) -> _Relay:
    """Parse a stored relay; signatures are out of scope for these ordering tests."""
    terminal = row["terminal_receipt"]
    return _Relay(
        ChildChangeCapsule.model_validate(row["capsule"]),
        AppendReceipt.model_validate(row["intent_receipt"]),
        None if terminal is None else AppendReceipt.model_validate(terminal),
    )


@dataclass
class _Pool:
    database: _Database

    @contextmanager
    def begin(self) -> Iterator[_Database]:
        yield self.database


@dataclass
class _Harness:
    database: _Database
    custodian: _Custodian
    store: Any
    capture: ChildCapture


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> _Harness:
    database, custodian = _Database(), _Custodian()
    settings = SimpleNamespace(
        kind="agent",
        recovery_journal_profile="/unused/child-profile.json",
        instance_id=str(uuid4()),
        network_id=str(uuid4()),
    )
    pool = _Pool(database)
    store = SimpleNamespace(settings=settings, pools=SimpleNamespace(control=pool, ordinary=pool))
    capture = ChildCapture(cast(Any, store))
    profile = SimpleNamespace(
        path=Path("/unused/child-profile.json"),
        digest=DIGEST,
        transaction=lambda plan: str(uuid5(NAMESPACE_URL, plan.changeId)),
    )
    monkeypatch.setattr(capture, "_profile", lambda connection, enroll=False: profile)
    monkeypatch.setattr(capture, "_validate_relay", _validate)
    monkeypatch.setattr(child_module, "JournalClient", custodian)
    monkeypatch.setattr("mycelial.services.store.charge", lambda *args, **kwargs: None)
    store.child = capture
    return _Harness(database, custodian, store, capture)


def _decision() -> tuple[UUID, ProviderDecisionState]:
    state = ProviderDecisionState(
        requesterId=str(uuid4()),
        requestId=str(uuid4()),
        messageSha256="c" * 64,
        decision="pending",
        revision=1,
    )
    return uuid4(), state


# -- F1: only pending relays are capped -----------------------------------------


def test_many_published_relays_do_not_block_a_new_prepare(harness: _Harness) -> None:
    connection = cast(Any, harness.database)
    for _ in range(MAX_PENDING_RELAYS + 10):
        harness.database.raw_relay("work_tasks", uuid4(), published=True)
    task = uuid4()
    prepared = harness.capture.prepare(
        connection,
        "task_cancel_settled",
        task,
        uuid4(),
        _cancellation_state(task),
    )
    assert prepared is not None and prepared.receipt is not None
    # Unrelated published history never counts against a subject's history scan.
    harness.capture.require_child_history(connection, [("work_tasks", task)])


def test_pending_relays_are_capped_globally(harness: _Harness) -> None:
    connection = cast(Any, harness.database)
    for _ in range(MAX_PENDING_RELAYS):
        harness.database.raw_relay("work_tasks", uuid4(), published=False)
    task = uuid4()
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        harness.capture.prepare(
            connection, "task_cancel_settled", task, uuid4(), _cancellation_state(task)
        )


def _cancellation_state(task: UUID) -> Any:
    from mycelial.services.recovery_child_change_types import TaskCancellationState

    return TaskCancellationState(
        taskId=str(task),
        requesterId=str(uuid4()),
        requestId=str(uuid4()),
        revision=2,
        lifecycle="open",
        cancellationState="requested",
        reason="owner_cancelled",
        cancellationUpdatedAt=PAST,
        childrenStopState="none",
        updatedAt=PAST,
    )


# -- F7: one failing relay does not block the others ----------------------------


def _committed_relays(harness: _Harness, count: int) -> list[UUID]:
    connection = cast(Any, harness.database)
    keys = []
    for _ in range(count):
        task = uuid4()
        before = _cancellation_state(task)
        prepared = harness.capture.prepare(connection, "task_cancel_settled", task, uuid4(), before)
        assert prepared is not None
        after = before.model_copy(
            update={
                "cancellationState": "unconfirmed",
                "revision": 3,
                "childrenStopState": "unconfirmed",
            }
        )
        harness.capture.save(connection, prepared, after)
        keys.append(prepared.key)
    return keys


def test_publish_due_continues_past_a_failing_key_then_reports_it(harness: _Harness) -> None:
    keys = _committed_relays(harness, 3)
    harness.custodian.failing.add(str(keys[0]))
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        harness.capture.publish_due()
    assert harness.custodian.committed == [str(key) for key in keys[1:]]
    # The failing relay stays pending, so its dependents stay denied.
    pending = [row for row in harness.database.relays if row["terminal_receipt"] is None]
    assert [row["change_id"] for row in pending] == [str(keys[0])]
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        harness.capture.require(
            cast(Any, harness.database), "work_tasks", UUID(pending[0]["subject"])
        )


def test_publish_scope_continues_past_a_failing_key(harness: _Harness) -> None:
    connection = cast(Any, harness.database)
    task = uuid4()
    first = _cancellation_state(task)
    keys = []
    for revision in (2, 3):
        before = first.model_copy(update={"revision": revision})
        prepared = harness.capture.prepare(
            connection, "task_cancel_requested", task, uuid4(), before
        )
        assert prepared is not None
        harness.capture.save(
            connection, prepared, before.model_copy(update={"revision": revision + 1})
        )
        keys.append(prepared.key)
    harness.custodian.failing.add(str(keys[0]))
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        harness.capture.publish_scope("work_tasks", task)
    assert harness.custodian.committed == [str(keys[1])]


# -- F3: the parent settles after the child's relay is published ----------------


@dataclass
class _Work:
    """Owner seams the delegation tracker and real TaskCancellation call."""

    store: Any
    database: _Database
    remote: dict[UUID, Any] = field(default_factory=dict)
    roots: dict[UUID, Any] = field(default_factory=dict)
    released: list[Any] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.policy = SimpleNamespace(_lock_authority=lambda connection: None)
        self.cancellation = TaskCancellation(cast(Any, self))

    def fence(self, connection: Any, generation: Any) -> int:
        return 1

    def _task_row(self, connection: Any, sender: Any, task: Any) -> dict[str, Any]:
        return copy.deepcopy(self.database.tasks[str(task)])

    def _advance_task(self, connection: Any, task: dict[str, Any]) -> None:
        return None

    def _save_task(self, connection: Any, task: dict[str, Any]) -> None:
        self.database.tasks[str(task["task_id"])] = copy.deepcopy(task)

    def _membership(self, requester: Any) -> None:
        return None

    def _load(self, connection: Any, sender: Any, request: Any) -> dict[str, Any]:
        return {"requester_id": sender, "request_id": request}

    def _release(self, connection: Any, row: dict[str, Any]) -> None:
        self.released.append(row["request_id"])

    def _save(self, connection: Any, row: dict[str, Any]) -> None:
        return None


@dataclass
class _Provider:
    decision: dict[str, Any]
    delivered: list[Any] = field(default_factory=list)
    requests: int = 0

    def deliver(self, message: Any) -> None:
        self.delivered.append(message)

    def request(self, request: Any) -> dict[str, Any]:
        self.requests += 1
        return self.decision


def _delegation(
    harness: _Harness, record: dict[str, Any]
) -> tuple[DelegationTracker, _Work, UUID, UUID]:
    parent, action, provider = uuid4(), uuid4(), uuid4()
    harness.database.tasks[str(parent)] = {
        "task_id": parent,
        "requester_id": uuid4(),
        "request_id": uuid4(),
        "record": {
            "revision": 4,
            "updatedAt": PAST,
            "lifecycle": "open",
            "progress": "recovering",
            "waitReasons": [],
            "cancellation": {
                "state": "unconfirmed",
                "reason": "owner_cancelled",
                "updatedAt": PAST,
                "childrenStopState": "unconfirmed",
            },
        },
    }
    harness.database.attempts[str(action)] = {
        "parent": str(parent),
        "action_id": action,
        "request_id": uuid4(),
        "provider_id": provider,
        "record": record,
    }
    work = _Work(harness.store, harness.database)
    work.remote[provider] = _Provider({"decision": "declined"})
    tracker = DelegationTracker(cast(Any, work))

    def load(connection: Any, owner: UUID, child: UUID) -> dict[str, Any]:
        row = copy.deepcopy(harness.database.attempts[str(child)])
        return row | {"message": None}

    cast(Any, tracker)._load = load
    return tracker, work, parent, action


def _parent(harness: _Harness, parent: UUID) -> dict[str, Any]:
    return cast(dict[str, Any], harness.database.tasks[str(parent)]["record"]["cancellation"])


def test_unclaimed_stop_confirms_the_parent_after_publication(harness: _Harness) -> None:
    tracker, work, parent, action = _delegation(harness, {"state": "prepared"})
    tracker.reconcile(parent, action)
    assert _parent(harness, parent)["childrenStopState"] == "confirmed"
    assert _parent(harness, parent)["state"] == "confirmed"
    assert harness.database.tasks[str(parent)]["record"]["lifecycle"] == "cancelled"
    assert all(row["terminal_receipt"] is not None for row in harness.database.relays)
    # The confirmed settlement released the parent's request hold.
    assert harness.database.tasks[str(parent)]["request_id"] in work.released
    operations = [row["capsule"]["plan"]["operation"] for row in harness.database.relays]
    assert operations[0] == "child_stop_intent" and operations[-1] == "task_cancel_settled"
    assert harness.database.relays[-1]["capsule"]["after"]["cancellationState"] == "confirmed"


def test_claimed_child_observation_confirms_the_parent_after_publication(
    harness: _Harness,
) -> None:
    stop = {"kind": "work.withdraw", "messageId": str(uuid4()), "payload": {}}
    tracker, _, parent, action = _delegation(
        harness, {"state": "prepared", "claimId": str(uuid4()), "stopMessage": stop}
    )
    tracker.reconcile(parent, action)
    observed = harness.database.relays[0]["capsule"]
    assert observed["plan"]["operation"] == "child_observed"
    assert observed["after"]["childState"] == "never_accepted"
    assert _parent(harness, parent) | {"updatedAt": None} == {
        "state": "confirmed",
        "reason": "owner_cancelled",
        "updatedAt": None,
        "childrenStopState": "confirmed",
    }


def test_unpublished_child_relay_keeps_parent_open_until_a_later_pass(harness: _Harness) -> None:
    tracker, _, parent, action = _delegation(harness, {"state": "prepared"})
    real_publish = harness.capture.publish

    def down(key: UUID, *, deadline: float | None = None) -> None:
        raise ServiceFault("journal_unavailable")

    harness.capture.publish = down  # type: ignore[method-assign]
    tracker.reconcile(parent, action)
    assert _parent(harness, parent)["childrenStopState"] == "unconfirmed"
    assert _parent(harness, parent)["state"] == "unconfirmed"
    # The child's relay is still pending, which is what _poll keeps selecting.
    assert harness.capture.pending(cast(Any, harness.database), "work_attempts", action)
    harness.capture.publish = real_publish  # type: ignore[method-assign]
    tracker.reconcile(parent, action)
    assert _parent(harness, parent)["state"] == "confirmed"
    assert not harness.capture.pending(cast(Any, harness.database), "work_attempts", action)


def test_deferred_follow_up_settlement_keeps_the_parent_selectable(harness: _Harness) -> None:
    tracker, _, parent, action = _delegation(harness, {"state": "prepared"})
    harness.custodian.reserve_failing.add("task_cancel_settled")
    tracker.reconcile(parent, action)
    # Settlement was deferred, so the stored aggregate is not advanced on its
    # own: the poll's "parent not yet confirmed" selection still matches.
    assert _parent(harness, parent) | {"updatedAt": None} == {
        "state": "unconfirmed",
        "reason": "owner_cancelled",
        "updatedAt": None,
        "childrenStopState": "unconfirmed",
    }
    harness.custodian.reserve_failing.clear()
    tracker.reconcile(parent, action)
    assert _parent(harness, parent)["state"] == "confirmed"


def test_reselected_stopped_child_only_drives_the_parent_settlement(harness: _Harness) -> None:
    stop = {"kind": "work.withdraw", "messageId": str(uuid4()), "payload": {}}
    tracker, work, parent, action = _delegation(
        harness, {"state": "prepared", "claimId": str(uuid4()), "stopMessage": stop}
    )
    provider = cast(_Provider, next(iter(work.remote.values())))
    harness.custodian.reserve_failing.add("task_cancel_settled")
    tracker.reconcile(parent, action)
    assert provider.delivered == [stop] and provider.requests == 1
    assert _parent(harness, parent)["state"] == "unconfirmed"
    # The published S1 record shows the child stopped; the parent is still
    # unconfirmed, so the poll re-selects the child.
    observed = harness.database.relays[0]
    assert observed["terminal_receipt"] is not None
    assert observed["capsule"]["after"]["childState"] == "never_accepted"
    harness.custodian.reserve_failing.clear()
    tracker.reconcile(parent, action)
    # No second stop message. The root's capacity reconciliation is still
    # outstanding (rootReconciled false), so the read-only observation repeats.
    assert provider.delivered == [stop] and provider.requests == 2
    assert _parent(harness, parent)["state"] == "confirmed"
    assert _parent(harness, parent)["childrenStopState"] == "confirmed"


def test_reselected_reconciled_stopped_child_queries_no_provider(harness: _Harness) -> None:
    stop = {"kind": "work.withdraw", "messageId": str(uuid4()), "payload": {}}
    tracker, work, parent, action = _delegation(
        harness, {"state": "prepared", "claimId": str(uuid4()), "stopMessage": stop}
    )
    # A retained request without a capacity unit makes the root reconciled.
    loader = cast(Any, tracker)._load
    cast(Any, tracker)._load = lambda connection, owner, child: (
        loader(connection, owner, child) | {"message": {"payload": {}}}
    )
    provider = cast(_Provider, next(iter(work.remote.values())))
    harness.custodian.reserve_failing.add("task_cancel_settled")
    tracker.reconcile(parent, action)
    assert _parent(harness, parent)["state"] == "unconfirmed"
    harness.custodian.reserve_failing.clear()
    tracker.reconcile(parent, action)
    assert provider.delivered == [stop] and provider.requests == 1
    assert harness.database.attempts[str(action)]["record"]["rootReconciled"] is True
    # Only the parent's follow-up settlement ran on the re-selection.
    assert provider.delivered == [stop] and provider.requests == 1
    assert _parent(harness, parent)["state"] == "confirmed"


def test_poll_keeps_selecting_captured_children_until_the_parent_confirms() -> None:
    import inspect

    source = " ".join(inspect.getsource(DelegationTracker._poll).split())
    assert "c.terminal_receipt IS NULL OR EXISTS(" in source
    assert "'childrenStopState'<>'confirmed'" in source


# -- F4: a journal fault is never recorded as provider unavailability -----------


def _goal_work(harness: _Harness) -> tuple[GoalWorkTracker, Any, UUID, UUID]:
    """Stage an accepted, cancel-requested root attempt whose provider answers."""
    agent, provider, action, goal, request = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    task_ref = {"agentId": str(provider), "taskId": str(uuid4())}
    goals = SimpleNamespace(
        store=harness.store,
        agent=agent,
        lock=lambda connection: None,
        load=lambda connection, goal: {"record": {"goalRef": {"agentId": str(agent)}}},
        advance=lambda connection, root: None,
    )
    work = GoalWorkStore(cast(Any, goals))
    stored = {
        "goalRef": {"agentId": str(agent), "goalId": str(goal)},
        "requestId": str(request),
        "providerAgentId": str(provider),
        "revision": 1,
        "updatedAt": PAST,
        "requestState": "accepted",
        "withdrawalState": "none",
        "cancellationState": "requested",
        "cancelRequested": True,
        "availability": "unknown",
        "taskRef": task_ref,
    }
    cancel = {"kind": "task.cancel", "messageId": str(uuid4()), "payload": {"taskRef": task_ref}}
    row = {
        "action_id": action,
        "provider_id": provider,
        "request_id": request,
        "message": None,
        "record": {"claimId": str(uuid4()), "terms": {}},
    }

    def ensure(connection: Any, current: Any) -> _GoalWorkRow:
        staged = _GoalWorkRow(
            action=action,
            stored_record=dict(stored),
            stored_withdraw=None,
            stored_cancel=dict(cancel),
            stored_revision=None,
            stored_sha256=None,
        )
        staged.record, staged.saved = dict(stored), dict(stored)
        staged.cancel = dict(cancel)
        return staged

    view = {
        "taskRef": task_ref,
        "revision": 3,
        "lifecycle": "open",
        "progress": "running",
        "acceptedTerms": {},
        "executionObservation": {"state": "running"},
        "cancellation": {"state": "requested", "childrenStopState": "none"},
        "externalEffectState": "unknown",
    }
    client = SimpleNamespace(
        requester=agent,
        provider=provider,
        request=lambda request: {"decision": "accepted", "acceptedTerms": {}, "taskRef": task_ref},
        task=lambda task: view,
        deliver=lambda message: None,
    )
    cast(Any, work)._attempt = lambda connection, g, r: row
    cast(Any, work)._ensure = ensure
    return GoalWorkTracker(work, cast(Any, {provider: client})), client, goal, request


def _unavailable_recorded(harness: _Harness) -> bool:
    return any(
        '"availability":"unavailable"' in update.get("record", "")
        for update in harness.database.goal_work_updates
    )


@pytest.mark.parametrize("fault", ["outage", "capacity"])
def test_journal_fault_from_the_observation_commit_is_not_provider_unavailability(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    monkeypatch.setattr("mycelial.services.goal_work.validate_record", lambda name, value: None)
    tracker, _, goal, request = _goal_work(harness)
    if fault == "outage":
        harness.custodian.reserve_fault = ServiceFault("journal_unavailable")
    else:
        for _ in range(MAX_PENDING_RELAYS):
            harness.database.raw_relay("work_tasks", uuid4(), published=False)
    expected = "journal_unavailable" if fault == "outage" else "journal_capacity_exceeded"
    with pytest.raises(ServiceFault, match=f"^{expected}$"):
        tracker.reconcile(goal, request)
    # The provider answered. Nothing records it as unavailable, and no
    # fabricated mandatory restriction leaves a permanent gap on the row.
    assert not _unavailable_recorded(harness)
    assert harness.database.goal_work_updates == [] and harness.database.gaps == {}


def test_provider_failure_is_still_recorded_as_unavailable(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("mycelial.services.goal_work.validate_record", lambda name, value: None)
    tracker, client, goal, request = _goal_work(harness)

    def offline(request: Any) -> Any:
        raise ServiceFault("peer_unavailable")

    client.request = offline
    with pytest.raises(ServiceFault, match="^peer_unavailable$"):
        tracker.reconcile(goal, request)
    assert _unavailable_recorded(harness)
    assert all(row["terminal_receipt"] is not None for row in harness.database.relays)


# -- F6: an equal provider revision must carry the same view digest -------------


def test_delegation_state_rejects_a_conflicting_view_at_an_equal_revision() -> None:
    from mycelial.services.recovery_child_change_types import ChildChangePlan

    before = DelegationState(
        parentTaskId=str(uuid4()),
        actionId=str(uuid4()),
        requestId=str(uuid4()),
        providerId=str(uuid4()),
        claimed=True,
        stopKind="none",
        childState="accepted",
        childTaskId=str(uuid4()),
        providerRevision=5,
        providerSha256="a" * 64,
    )
    with pytest.raises(ValueError, match="child_delegation_provider_facts"):
        DelegationState.model_validate(before.model_dump() | {"providerSha256": None})
    plan = ChildChangePlan(
        operation="child_observed",
        changeId=str(uuid5(NAMESPACE_URL, "f6")),
        subjectId=before.actionId,
        mandatory=False,
        before=before,
    )
    plan.validate_completion(before.model_copy(update={"childExternalEffectState": "none"}))
    plan.validate_completion(
        before.model_copy(update={"providerRevision": 6, "providerSha256": "b" * 64})
    )
    with pytest.raises(ValueError, match="child_delegation_revision_conflict"):
        plan.validate_completion(before.model_copy(update={"providerSha256": "b" * 64}))
