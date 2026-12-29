"""Replayed goal changes keep cumulative usage and join the allocation history."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    AccountingOperation,
)
from mycelial.services.recovery_goal_accounting_types import (
    GoalAccountingState,
    PlanAccountingState,
)
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    RecoverableAllocationIssuedCapsule,
)
from mycelial.services.restore_allocation_projection import AllocationReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

AGENT, OWNER, GOAL, INPUT, NETWORK = (str(uuid4()) for _ in range(5))
CLOCK, LATER = "2026-12-29T00:00:00Z", "2026-12-29T01:00:00Z"
CLOSED = "2026-12-29T02:00:00Z"


def _goal(
    revision: int, used: int, lifecycle: str = "active", revisions: int = 0, **changes: Any
) -> GoalAccountingState:
    return GoalAccountingState.model_validate(
        {
            "goalId": GOAL,
            "goalKind": "finite",
            "goalRevision": revision,
            "lifecycle": lifecycle,
            "satisfactionState": "unknown",
            "updatedAt": LATER,
            "budget": {
                "requestLimit": 10,
                "requestsUsed": used,
                "revisionLimit": 5,
                "revisionsUsed": revisions,
            },
            "inheritedLimits": dict.fromkeys(
                (
                    "rootOutstandingLimit",
                    "completionSeconds",
                    "acceptanceSeconds",
                    "inputDeliverySeconds",
                    "delegationDepth",
                    "methodDepth",
                    "expandedPlanSteps",
                    "plannerSeconds",
                    "runningTaskLimit",
                ),
                7,
            ),
        }
        | changes
    )


def _change(
    before: Any, after: Any, operation: AccountingOperation = "goal_change"
) -> AccountingChangeCapsule:
    return AccountingChangeCapsule(
        intentHash="a" * 64,
        plan=AccountingChangePlan(
            operation=operation, changeId=str(uuid4()), subjectId=GOAL, before=before
        ),
        after=after,
    )


def _issue(before: tuple[int, int], after: tuple[int, int]) -> Any:
    """Name one new allocation by its goal revision and usage only."""
    # The allocation row has its own tests. This case checks the goal that it joins.
    return RecoverableAllocationIssuedCapsule.model_construct(
        kind="allocation_issued",
        goalId=GOAL,
        allocationId=str(uuid4()),
        beforeGoalRevision=before[0],
        beforeRequestsUsed=before[1],
        afterGoalRevision=after[0],
        afterRequestsUsed=after[1],
        issuedAt=LATER,
        replayFacts=SimpleNamespace(binding={"scope": "goal_plan"}),
    )


def _row(revision: int, used: int, lifecycle: str = "active") -> dict[str, Any]:
    return {
        "goal_id": GOAL,
        "input_id": INPUT,
        "scope_closed_at": None,
        "inherited_limits": {"rootOutstandingLimit": 7},
        "record": {
            "goalRef": {"agentId": AGENT, "goalId": GOAL},
            "ownerId": OWNER,
            "kind": "finite",
            "revision": revision,
            "updatedAt": CLOCK,
            "lifecycle": lifecycle,
            "satisfaction": {"state": "unknown"},
            "workBudget": {
                "requestLimit": 10,
                "requestsUsed": used,
                "revisionLimit": 5,
                "revisionsUsed": 0,
            },
            "priority": 1,
        },
    }


def _replay(
    capsules: list[Any], row: dict[str, Any] | None, monkeypatch: pytest.MonkeyPatch | None = None
) -> tuple[AllocationReplay, dict[str, Any] | None]:
    if monkeypatch is not None:
        monkeypatch.setattr(
            "mycelial.services.restore_allocation_projection._allocation",
            lambda *_: {"record": {"authorityAgentId": AGENT, "binding": {"networkId": NETWORK}}},
        )
    instance = {"instance_id": AGENT, "owner_id": OWNER, "network_id": NETWORK}
    rows: list[tuple[str, dict[str, Any]]] = [("instance", instance)]
    if row is not None:
        rows.append(("goals", row))
    records = [
        SimpleNamespace(
            record=SimpleNamespace(
                phase="commit", data=value, sequence=index + 2, transactionId=str(uuid4())
            )
        )
        for index, value in enumerate(capsules)
    ]
    snapshot = SimpleNamespace(
        suffix=records,
        journal=SimpleNamespace(
            records=records,
            checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(kind="agent", id=AGENT)),
        ),
        baseline=SimpleNamespace(
            baseline=SimpleNamespace(
                iter_records=lambda: iter(copy.deepcopy(rows)),
                manifest=SimpleNamespace(headSequence=1),
            )
        ),
    )
    replay = AllocationReplay(cast(RecoverySnapshot, snapshot))
    if row is not None:
        result = replay.project("goals", copy.deepcopy(row))
    else:
        result = next((value for family, value in replay.additions() if family == "goals"), {})
    if result:
        validate_control_record("goals", result)
    return replay, result or None


def test_the_latest_goal_state_replaces_the_gate_and_the_budget() -> None:
    suspended = _goal(4, 3, "suspended", scopeClosedAt=CLOSED)
    replay, row = _replay([_change(_goal(3, 3), suspended)], _row(3, 3))
    assert row is not None and row["scope_closed_at"] == CLOSED
    assert (row["record"]["revision"], row["record"]["lifecycle"]) == (4, "suspended")
    assert row["record"]["priority"] == 1 and row["input_id"] == INPUT
    assert replay.deferred_count == 0


def test_a_change_in_the_baseline_is_applied_once_and_lower_usage_is_refused() -> None:
    capsule = _change(_goal(3, 3), _goal(4, 3, "blocked"))
    for baseline in (_row(4, 3, "blocked"), _row(6, 5)):
        _, row = _replay([capsule], baseline)
        assert row == baseline
    for wrong in (_row(3, 4), _row(4, 2, "blocked"), _row(4, 3), _row(6, 2)):
        with pytest.raises(ServiceFault, match="restore_projection_conflict"):
            _replay([capsule], wrong)


def test_a_goal_change_between_two_allocations_joins_the_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, last = _issue((3, 3), (4, 4)), _issue((5, 4), (6, 5))
    change = _change(_goal(4, 4), _goal(5, 4, revisions=1), "goal_change")
    _, row = _replay([last, change, first], _row(3, 3), monkeypatch)
    assert row is not None and row["record"]["revision"] == 6
    assert row["record"]["workBudget"]["requestsUsed"] == 5
    assert row["record"]["workBudget"]["revisionsUsed"] == 1
    # Without that change the history has a hole, so the whole replay stops.
    with pytest.raises(ServiceFault, match="restore_allocation_replay_incomplete"):
        _replay([last, first], _row(3, 3), monkeypatch)


def test_a_new_goal_keeps_only_signed_facts() -> None:
    replay, row = _replay(
        [_change(None, _goal(1, 0), "goal_submit"), _change(_goal(1, 0), _goal(2, 0, "cancelled"))],
        None,
    )
    assert row is not None and row["input_id"] is None
    assert (row["record"]["revision"], row["record"]["lifecycle"]) == (2, "cancelled")
    assert "goalTypeRef" not in row["record"] and replay.deferred_count == 0


def test_a_goal_without_its_start_is_not_invented() -> None:
    replay, row = _replay([_change(_goal(1, 0), _goal(2, 0, "cancelled"))], None)
    assert row is None and replay.deferred_count == 1


def test_a_plan_change_spends_its_revision_and_stays_deferred() -> None:
    plan = PlanAccountingState(
        goal=_goal(4, 3, revisions=1),
        attemptId=str(uuid4()),
        planId=str(uuid4()),
        holderId=str(uuid4()),
        attemptState="planning",
        revision=1,
        createdAt=CLOCK,
        completeBy=LATER,
    )
    replay, row = _replay([_change(_goal(3, 3), plan, "plan_begin")], _row(3, 3))
    assert row is not None and row["record"]["workBudget"]["revisionsUsed"] == 1
    assert replay.deferred_count == 1
