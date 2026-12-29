"""Replayed plan facts keep spent steps and checks and never open an attempt again."""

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
from mycelial.services.recovery_journal import AccountingChangeCapsule
from mycelial.services.restore_plan_projection import PlanReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault
from mycelial.services.work import digest

AGENT, GOAL, FIRST, SECOND, PLAN, HOLDER = (str(uuid4()) for _ in range(6))
OPERATION, INVOCATION, RENEWAL = (str(uuid4()) for _ in range(3))
AT = [f"2026-12-29T0{hour}:00:00Z" for hour in range(6)]
LIMITS = (
    "rootOutstandingLimit",
    "completionSeconds",
    "acceptanceSeconds",
    "inputDeliverySeconds",
    "delegationDepth",
    "methodDepth",
    "expandedPlanSteps",
    "plannerSeconds",
    "runningTaskLimit",
)
Rows = list[tuple[str, dict[str, Any]]]
GOALS: Rows = [("goals", {"goal_id": GOAL})]


def _goal(limit: int = 10, **changes: Any) -> GoalAccountingState:
    budget = {"requestLimit": limit, "requestsUsed": 3, "revisionLimit": 5, "revisionsUsed": 2}
    values = {
        "goalId": GOAL,
        "goalKind": "finite",
        "goalRevision": 4,
        "lifecycle": "active",
        "satisfactionState": "unknown",
        "updatedAt": AT[1],
        "budget": budget,
        "inheritedLimits": dict.fromkeys(LIMITS, 7),
    }
    return GoalAccountingState.model_validate(values | changes)


def _attempt(attempt: str = FIRST, state: str = "active", **changes: Any) -> PlanAccountingState:
    values = {
        "goal": _goal(),
        "attemptId": attempt,
        "planId": PLAN,
        "holderId": HOLDER,
        "attemptState": state,
        "revision": 1 if attempt == FIRST else 2,
        "createdAt": AT[1],
        "completeBy": AT[5],
    }
    return PlanAccountingState.model_validate(values | changes)


def _step(released: bool = False, label: str = "collect") -> dict[str, Any]:
    clocks = {"startedAt": AT[1], "acceptBy": AT[2], "inputDueBy": AT[2], "completeBy": AT[4]}
    return {
        "stepSha256": digest(label),
        "operationId": OPERATION,
        "released": released,
    } | clocks


def _check(state: str) -> dict[str, Any]:
    return {
        "stepSha256": digest("verify"),
        "invocationId": INVOCATION,
        "checkCount": 2,
        "checkRefsSha256": "b" * 64,
        "inputSha256": "c" * 64,
        "startedAt": AT[1],
        "completeBy": AT[4],
        "state": state,
    }


def _change(after: Any, operation: AccountingOperation, before: Any = None) -> Any:
    start = _goal() if operation == "plan_begin" else _attempt()
    if operation == "plan_check_complete":
        start = after.model_copy(
            update={"check": after.check.model_copy(update={"state": "checking"})}
        )
    plan = AccountingChangePlan(
        operation=operation, changeId=str(uuid4()), subjectId=GOAL, before=before or start
    )
    return AccountingChangeCapsule(intentHash="a" * 64, plan=plan, after=after)


def _replay(changes: list[Any], rows: Rows, *, cut: int = 0) -> tuple[int, Rows]:
    def record(phase: str, index: int) -> Any:
        fields = {"sequence": index + 1, "phase": phase, "data": changes[index]}
        return SimpleNamespace(record=SimpleNamespace(**fields, transactionId=str(index)))

    order = range(len(changes))
    commits = [record("commit", index) for index in reversed(order)]
    baseline = SimpleNamespace(
        iter_records=lambda: iter(copy.deepcopy(rows)),
        manifest=SimpleNamespace(headSequence=cut),
    )
    snapshot = SimpleNamespace(
        suffix=commits,
        journal=SimpleNamespace(
            records=[record("intent", index) for index in order] + commits,
            checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(kind="agent", id=AGENT)),
        ),
        baseline=SimpleNamespace(baseline=baseline),
    )
    replay = PlanReplay(cast(RecoverySnapshot, snapshot))
    result = [
        (family, replay.project(family, copy.deepcopy(row)))
        for family, row in rows
        if family != "goals"
    ]
    result.extend(replay.additions())
    for family, row in result:
        validate_control_record(family, row)
    return replay.deferred_count, result


def _started() -> list[Any]:
    return [
        _change(_attempt(state="planning"), "plan_begin"),
        _change(_attempt(), "plan_activate"),
        _change(_attempt(step=_step()), "plan_step_prepare"),
        _change(_attempt(check=_check("checking")), "plan_check_begin"),
    ]


def test_new_plan_work_stays_spent_without_its_label() -> None:
    deferred, rows = _replay(_started(), GOALS)
    found = dict(rows)
    assert deferred == 0 and len(rows) == 3
    assert (found["plan_runs"]["state"], found["plan_runs"]["revision"]) == ("active", 1)
    assert (found["plan_steps"]["step_id"], found["plan_steps"]["released"]) == (None, False)
    assert found["plan_steps"]["operation_id"] == OPERATION
    assert found["plan_checks"]["state"] == "checking"
    assert len(found["plan_checks"]["check_invocations"]) == 2
    assert _replay(_started(), GOALS + rows) == (0, rows)


def test_a_new_attempt_carries_the_spent_work_and_closes_the_earlier_one() -> None:
    _, rows = _replay(_started(), GOALS)
    dict(rows)["plan_steps"]["step_id"] = "collect"
    activate = _attempt(
        SECOND,
        predecessorAttemptId=FIRST,
        retainedOperations=[OPERATION],
        retainedCheckInvocations=[INVOCATION],
    )
    changes = [
        _change(activate, "plan_activate"),
        _change(_attempt(SECOND, step=_step(released=True)), "plan_step_release"),
        _change(_attempt(SECOND, check=_check("matched")), "plan_check_complete"),
    ]
    deferred, result = _replay(changes, GOALS + rows)
    assert deferred == 0
    states = {row["attempt_id"]: row["state"] for family, row in result if family == "plan_runs"}
    assert states == {FIRST: "superseded", SECOND: "active"}
    steps = [row for family, row in result if family == "plan_steps"]
    assert {row["attempt_id"] for row in steps} == {FIRST, SECOND}
    assert all(row["released"] and row["step_id"] == "collect" for row in steps)
    checks = [row["state"] for family, row in result if family == "plan_checks"]
    assert checks == ["matched", "matched"]
    # The earlier facts do not open the closed attempt, step or check again.
    assert _replay(_started(), GOALS + result) == (0, result)


def test_a_missing_first_fact_is_counted_and_not_invented() -> None:
    assert _replay(_started()[:1], GOALS, cut=1) == (1, [])
    activate = _attempt(SECOND, predecessorAttemptId=FIRST, retainedOperations=[OPERATION])
    deferred, rows = _replay([_change(activate, "plan_activate")], GOALS)
    assert deferred == 1 and [family for family, _ in rows] == ["plan_runs"]
    # The goal replay counts the change of a goal that it does not know.
    assert _replay(_started(), []) == (0, [])


def test_two_different_facts_for_one_step_or_check_are_refused() -> None:
    _, rows = _replay(_started(), GOALS)
    wrong_step = copy.deepcopy(rows)
    dict(wrong_step)["plan_steps"]["step_id"] = "other"
    wrong_clock = copy.deepcopy(rows)
    dict(wrong_clock)["plan_runs"]["complete_by"] = AT[4]
    for baseline in (wrong_step, wrong_clock):
        with pytest.raises(ServiceFault, match="restore_projection_conflict"):
            _replay(_started(), GOALS + baseline)
    failed = copy.deepcopy(rows)
    dict(failed)["plan_checks"]["state"] = "unverified"
    matched = _change(_attempt(check=_check("matched")), "plan_check_complete")
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([matched], GOALS + failed)


def _renewal(operation: AccountingOperation, clock: str, **changes: Any) -> Any:
    facts = {"policySha256": "d" * 64, "intervalIndex": 2, "recordedAt": clock}
    return _change(_goal(12, renewal=facts | changes), operation, _goal())


def test_a_renewal_interval_stays_used() -> None:
    policy = _renewal("goal_renewal_policy", AT[2])
    renewal = _renewal(
        "goal_renewal",
        AT[3],
        renewalId=RENEWAL,
        targetRequestRemaining=9,
        targetRevisionRemaining=1,
    )
    deferred, rows = _replay([policy, renewal], GOALS)
    found = dict(rows)
    assert deferred == 0
    assert found["goal_renewals"]["interval_index"] == 2
    assert found["goal_renewals"]["record"]["requestsBefore"] == {"ceiling": 10, "used": 3}
    assert found["goal_renewals"]["record"]["requestsAfter"] == {"ceiling": 12, "used": 3}
    assert found["goal_renewal_policies"]["interval_floor"] == 2
    assert _replay([policy, renewal], GOALS + rows)[1] == rows
    reference = {"name": "monthly", "version": "1", "sha256": "d" * 64}
    for clock, floor in ((AT[4], 7), (AT[1], 2)):
        row = {"goal_id": GOAL, "activated_at": clock, "interval_floor": 7, "policy_ref": reference}
        _, [(_, result)] = _replay([policy], [*GOALS, ("goal_renewal_policies", row)])
        assert (result["interval_floor"], result["policy_ref"]) == (floor, reference)
