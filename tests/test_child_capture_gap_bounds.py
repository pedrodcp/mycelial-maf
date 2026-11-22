"""Check ticket 46 standards review fixes S-1 (gap bounds) and S-2 (root first).

S-1: gaps are sticky until ticket 49 reconciliation, so they must not consume
the capacity ordinary work needs, and one peer must not be able to grow them
without bound. The capture under test is the real :class:`ChildCapture` over
the in-memory relay table of ``test_child_capture_review_fixes``. The N3
tombstone path drives the real ``WorkStore._receive_withdrawal`` with only its
peer, admission and quota edges replaced, inside a pool whose transaction rolls
the in-memory state back on an exception exactly as PostgreSQL would.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import work as work_module
from mycelial.services.cancellation import begin_child_change, complete_child_change
from mycelial.services.recovery_child_change_types import provider_decision_subject
from mycelial.services.recovery_child_changes import (
    MAX_GAPS,
    MAX_PENDING_RELAYS,
    MAX_REQUESTER_GAPS,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.work import WorkStore
from tests.test_child_capture_review_fixes import (
    _cancellation_state,
    _Database,
    _Harness,
    _Result,
)
from tests.test_child_capture_review_fixes import (
    harness as harness,  # noqa: F401 -- re-exported pytest fixture.
)

# -- S-1(a)/(c): only unpublished relays bound ordinary work ----------------------


def test_published_relays_and_gaps_do_not_block_an_ordinary_prepare(harness: _Harness) -> None:
    connection = cast(Any, harness.database)
    for _ in range(MAX_PENDING_RELAYS):
        harness.database.raw_relay("work_tasks", uuid4(), published=True)
    for _ in range(MAX_PENDING_RELAYS - 1):
        harness.database.raw_relay("work_tasks", uuid4(), published=False)
    for _ in range(MAX_GAPS):
        harness.database.gaps[("goal_work", str(uuid4()))] = str(uuid4())
    task = uuid4()
    prepared = harness.capture.prepare(
        connection, "task_cancel_settled", task, uuid4(), _cancellation_state(task)
    )
    assert prepared is not None and prepared.receipt is not None


def test_a_capacity_refusal_never_mints_a_gap_for_a_mandatory_change(harness: _Harness) -> None:
    connection = cast(Any, harness.database)
    for _ in range(MAX_PENDING_RELAYS):
        harness.database.raw_relay("work_tasks", uuid4(), published=False)
    task = uuid4()
    # Ordinary work is refused at the cap ...
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        harness.capture.prepare(
            connection, "task_cancel_settled", task, uuid4(), _cancellation_state(task)
        )
    # ... but a mandatory restriction reserves normally instead of becoming a gap.
    prepared = harness.capture.prepare(
        connection, "task_cancel_requested", task, uuid4(), _cancellation_state(task)
    )
    assert prepared is not None and prepared.mandatory and prepared.receipt is not None
    assert harness.database.gaps == {}


def test_existing_subject_restriction_commits_with_a_gap_past_every_bound(
    harness: _Harness,
) -> None:
    connection = cast(Any, harness.database)
    requester = uuid4()
    for _ in range(MAX_GAPS):
        scope = ("work_tasks", str(uuid4()))
        harness.database.gaps[scope] = str(uuid4())
        harness.database.gap_requesters[scope] = str(requester)
    harness.custodian.down = True
    task = uuid4()
    requested = _cancellation_state(task)
    before = requested.model_copy(
        update={"cancellationState": "none", "reason": None, "revision": 1}
    )
    step = begin_child_change(
        harness.store, connection, "task_cancel_requested", task, lambda: before, fallback="x"
    )
    assert step is not None and step.mandatory
    complete_child_change(harness.store, connection, step, lambda: requested)
    assert ("work_tasks", str(task)) in harness.database.gaps
    assert len(harness.database.gaps) == MAX_GAPS + 1


# -- S-1(b): per-requester budget on the N3 tombstone path -------------------------


@dataclass
class _WorkDatabase(_Database):
    """Add the withdrawal owner's domain rows to the in-memory relay table."""

    withdrawals: set[tuple[str, str]] = field(default_factory=set)
    requests: set[tuple[str, str]] = field(default_factory=set)

    def _domain_sql(self, sql: str, values: dict[str, Any]) -> _Result:
        key = (str(values.get("sender")), str(values.get("request")))
        if sql.startswith("SELECT 1 FROM control.inbox"):
            return _Result(None)
        if sql.startswith("SELECT 1 FROM control.work_withdrawals"):
            return _Result(1 if key in self.withdrawals else None)
        if sql.startswith("SELECT 1 FROM control.work_requests"):
            return _Result(1 if key in self.requests else None)
        if sql.startswith("INSERT INTO control.work_withdrawals"):
            self.withdrawals.add(key)
            return _Result(datetime(2026, 11, 21, 12, tzinfo=UTC))
        return super()._domain_sql(sql, values)

    def snapshot(self) -> dict[str, Any]:
        return {
            name: copy.deepcopy(getattr(self, name))
            for name in ("relays", "gaps", "gap_requesters", "withdrawals")
        }

    def restore(self, state: dict[str, Any]) -> None:
        for name, value in state.items():
            setattr(self, name, value)


@dataclass
class _TransactionalPool:
    """Roll the in-memory state back when the owning transaction raises."""

    database: _WorkDatabase

    @contextmanager
    def begin(self) -> Iterator[_WorkDatabase]:
        state = self.database.snapshot()
        try:
            yield self.database
        except BaseException:
            self.database.restore(state)
            raise


@dataclass
class _Withdrawals:
    harness: _Harness
    database: _WorkDatabase
    work: WorkStore
    closed: list[UUID] = field(default_factory=list)

    def withdraw(self, sender: UUID, request: UUID) -> None:
        message = {
            "kind": "work.withdraw",
            "messageId": str(uuid4()),
            "senderAgentId": str(sender),
            "payload": {"requestId": str(request)},
        }
        identity = cast(Any, SimpleNamespace(principal_id=sender))
        self.work._receive_withdrawal(identity, message, b"{}")


@pytest.fixture
def withdrawals(harness: _Harness, monkeypatch: pytest.MonkeyPatch) -> _Withdrawals:
    database = _WorkDatabase()
    pool = _TransactionalPool(database)
    harness.store.pools = SimpleNamespace(control=pool, ordinary=pool)
    monkeypatch.setattr(
        work_module,
        "require_peer",
        lambda store, connection, identity, permission, agent: UUID(agent),
    )
    monkeypatch.setattr(work_module, "bind_quota_owner", lambda *args: None)
    monkeypatch.setattr(work_module, "charge_publisher", lambda *args, **kwargs: None)
    monkeypatch.setattr(work_module, "charge", lambda *args, **kwargs: None)
    work = object.__new__(WorkStore)
    work.store = harness.store
    work.delivery = cast(
        Any, SimpleNamespace(admission=lambda *args: SimpleNamespace(key=str(uuid4())))
    )
    result = _Withdrawals(harness, database, work)
    monkeypatch.setattr(work, "_stop_receipt", lambda *args, **kwargs: {})
    monkeypatch.setattr(
        work,
        "_load",
        lambda connection, sender, request: {"decision": {"decision": "pending"}, "id": request},
    )
    monkeypatch.setattr(
        work, "_close", lambda connection, row, *args: result.closed.append(row["id"])
    )
    return result


def test_unknown_subject_withdrawals_are_bounded_per_requester(
    withdrawals: _Withdrawals,
) -> None:
    database = withdrawals.database
    withdrawals.harness.custodian.down = True
    noisy, other = uuid4(), uuid4()
    for _ in range(MAX_REQUESTER_GAPS):
        withdrawals.withdraw(noisy, uuid4())
    assert len(database.gaps) == MAX_REQUESTER_GAPS
    assert set(database.gap_requesters.values()) == {str(noisy)}
    before = database.snapshot()
    refused = uuid4()
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$") as raised:
        withdrawals.withdraw(noisy, refused)
    assert raised.value.status == 429
    # No tombstone, relay or gap was committed for the refused withdrawal.
    assert database.snapshot() == before
    assert ("work_tasks", str(provider_decision_subject(noisy, refused))) not in database.gaps
    # Another requester still gets its fail-closed tombstone and gap.
    request = uuid4()
    withdrawals.withdraw(other, request)
    assert (str(other), str(request)) in database.withdrawals
    assert database.gap_requesters[("work_tasks", str(provider_decision_subject(other, request)))]
    # Once custody returns the refused withdrawal commits without needing a gap.
    withdrawals.harness.custodian.down = False
    withdrawals.withdraw(noisy, refused)
    assert (str(noisy), str(refused)) in database.withdrawals
    assert len(database.gaps) == MAX_REQUESTER_GAPS + 1


def test_the_global_gap_bound_refuses_only_unknown_subject_growth(
    withdrawals: _Withdrawals,
) -> None:
    database = withdrawals.database
    withdrawals.harness.custodian.down = True
    for _ in range(MAX_GAPS):
        database.gaps[("work_attempts", str(uuid4()))] = str(uuid4())
    fresh = uuid4()
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        withdrawals.withdraw(fresh, uuid4())
    assert database.withdrawals == set() and len(database.gaps) == MAX_GAPS
    # A withdrawal of an existing request is never refused at the bounds.
    request = uuid4()
    database.requests.add((str(fresh), str(request)))
    withdrawals.withdraw(fresh, request)
    assert withdrawals.closed == [request]


# -- S-2: delegation authority authorizes the root before any custody work ---------


def test_delegation_authority_hides_the_task_before_custody_side_effects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, intruder, task = uuid4(), uuid4(), uuid4()
    calls: list[str] = []

    @contextmanager
    def begin() -> Iterator[None]:
        yield None

    row = {
        "requester_id": uuid4(),
        "record": {"acceptedTerms": {"rootGoalRef": {"agentId": str(root)}}},
    }
    child = SimpleNamespace(publish_scope=lambda *args: calls.append("publish_scope"))
    work = object.__new__(WorkStore)
    work.store = cast(
        Any,
        SimpleNamespace(pools=SimpleNamespace(ordinary=SimpleNamespace(begin=begin)), child=child),
    )
    work.cancellation = cast(Any, SimpleNamespace(load=lambda connection, task_id: row))
    monkeypatch.setattr(
        work_module, "require_peer", lambda store, connection, identity, permission: intruder
    )
    monkeypatch.setattr(work, "_membership", lambda requester: calls.append("membership"))
    with pytest.raises(ServiceFault, match="^not_found$") as raised:
        work.delegation_authority(cast(Any, SimpleNamespace()), task)
    assert raised.value.status == 404
    assert calls == []
