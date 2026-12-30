"""Replayed child work keeps used requests used and unproven stops unconfirmed."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_child_change_types import (
    AttemptState,
    ChildChangePlan,
    DelegationState,
    GoalWorkState,
    ParentBindingState,
    ProviderDecisionState,
    TaskCancellationState,
    provider_decision_subject,
)
from mycelial.services.recovery_journal import ChildChangeCapsule, TaskAcceptedCapsule
from mycelial.services.restore_child_projection import ChildReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

AGENT, PEER, GOAL, OPERATION, SCOPE, ACTION, REQUEST = (str(uuid4()) for _ in range(7))
TASK, CHILD, CLAIM, PRINCIPAL, POLICY, UNIT, MESSAGE = (str(uuid4()) for _ in range(7))
AT = [f"2026-12-29T0{hour}:00:00Z" for hour in range(10)]
SHA = "a" * 64
DRAFT = "d" * 64
Rows = list[tuple[str, dict[str, Any]]]


def _change(operation: Any, before: Any, after: Any, *, mandatory: bool = False) -> Any:
    if isinstance(after, ProviderDecisionState):
        subject = str(provider_decision_subject(after.requesterId, after.requestId))
    elif isinstance(after, ParentBindingState):
        subject = after.parentTaskId
    elif isinstance(after, TaskCancellationState):
        subject = after.taskId
    else:
        subject = after.actionId
    plan = ChildChangePlan(
        operation=operation,
        changeId=str(uuid4()),
        subjectId=subject,
        mandatory=mandatory,
        before=before,
    )
    return ChildChangeCapsule(intentHash=SHA, plan=plan, after=after)


def _attempt(state: str, used: int, search: str, **changes: Any) -> AttemptState:
    return AttemptState.model_validate(
        {
            "actionId": ACTION,
            "requestId": REQUEST,
            "providerId": PEER,
            "goalId": GOAL,
            "operationId": OPERATION,
            "scopeId": SCOPE,
            "rootGoalAgentId": AGENT,
            "rootGoalId": GOAL,
            "state": state,
            "messageSha256": SHA,
            "policyActivationId": POLICY,
            "policyRevision": 1,
            "search": {
                "state": search,
                "candidateCount": 1,
                "requestCount": 1,
                "attemptsUsed": used,
                "startedAt": AT[0],
                "acceptBy": AT[7],
                "inputDueBy": AT[8],
                "completeBy": AT[9],
            },
        }
        | changes
    )


def _attempts() -> list[ChildChangeCapsule]:
    """Start, prepare, send and then lose the attempt to a signed refusal."""
    ready = {"allocationId": UNIT, "termsSha256": SHA}
    sent = ready | {"claimId": CLAIM, "dispatchedAt": AT[2], "attemptCharged": True}
    states = [
        # The budget unit is not in the message yet, so its digest is another one.
        _attempt("preparing", 0, "pending", messageSha256=DRAFT),
        _attempt("prepared", 0, "pending", **ready),
        _attempt("uncertain", 1, "pending", **sent),
        _attempt(
            "declined",
            0,
            "seeking",
            **sent,
            decision="declined",
            decisionRevision=2,
            decisionAuthenticated=True,
        ),
    ]
    names = ["attempt_started", "attempt_prepared", "dispatch_claimed", "decision_observed"]
    return [
        _change(name, before, after)
        for name, before, after in zip(names, [None, *states], states, strict=False)
    ]


def _accepted() -> TaskAcceptedCapsule:
    return TaskAcceptedCapsule.model_validate(
        {
            "kind": "task_accepted",
            "intentHash": SHA,
            "providerAgentId": AGENT,
            "requesterAgentId": PEER,
            "requesterPrincipalId": PRINCIPAL,
            "requestId": REQUEST,
            "taskRef": {"agentId": AGENT, "taskId": TASK},
            "rootGoalAgentId": PEER,
            "rootGoalId": GOAL,
            "allocationId": UNIT,
            "operationId": OPERATION,
            "parentTaskRef": None,
            "requestSha256": SHA,
            "claimedAllocationSha256": SHA,
            "acceptedTermsSha256": SHA,
            "capabilitySha256": SHA,
            "beforeDecisionRevision": 1,
            "beforeDecisionSha256": SHA,
            "policyActivationId": POLICY,
            "policyRevision": 1,
            "inheritedLimitsSha256": SHA,
            "receivedAt": AT[0],
            "acceptEndsAt": AT[3],
            "completeBy": AT[9],
            "inputMode": "inline",
            "inputRequired": True,
            "acceptedAt": AT[1],
            "afterDecisionRevision": 2,
            "afterDecisionSha256": SHA,
            "initialTaskSha256": SHA,
            "coordinatorGeneration": 1,
        }
    )


def _stop(revision: int, state: str, lifecycle: str = "open") -> TaskCancellationState:
    return TaskCancellationState(
        taskId=TASK,
        requesterId=PEER,
        requestId=REQUEST,
        revision=revision,
        lifecycle=cast(Any, lifecycle),
        cancellationState=cast(Any, state),
        reason=None if state == "none" else "owner_cancelled",
        cancellationUpdatedAt=AT[min(revision, 9)],
        childrenStopState="none",
        updatedAt=AT[min(revision, 9)],
    )


def _decision(decision: str, revision: int, **changes: Any) -> ProviderDecisionState:
    return ProviderDecisionState.model_validate(
        {
            "requesterId": PEER,
            "requestId": REQUEST,
            "messageSha256": SHA,
            "decision": decision,
            "revision": revision,
            "decidedAt": None if decision == "pending" else AT[2],
        }
        | changes
    )


def _delegation(**changes: Any) -> DelegationState:
    return DelegationState.model_validate(
        {
            "parentTaskId": TASK,
            "actionId": ACTION,
            "requestId": REQUEST,
            "providerId": PEER,
            "claimed": True,
            "stopKind": "none",
        }
        | changes
    )


def _goal_work(revision: int, **changes: Any) -> GoalWorkState:
    return GoalWorkState.model_validate(
        {
            "actionId": ACTION,
            "goalId": GOAL,
            "requestId": REQUEST,
            "providerId": PEER,
            "revision": revision,
            "requestState": "uncertain",
            "withdrawalState": "none",
            "cancellationState": "none",
            "availability": "unknown",
        }
        | changes
    )


def _replay(capsules: list[Any], rows: Rows, *, late: bool = False) -> tuple[ChildReplay, Rows]:
    """Replay the changes; ``late`` puts the terminals in the opposite order."""

    def record(sequence: int, phase: str, value: Any) -> Any:
        return SimpleNamespace(
            record=SimpleNamespace(
                sequence=sequence,
                phase=phase,
                data=value,
                transactionId=str(capsules.index(value)),
            )
        )

    intents = [record(index + 1, "intent", value) for index, value in enumerate(capsules)]
    commits = [
        record(100 + index, "commit", value)
        for index, value in enumerate(reversed(capsules) if late else capsules)
    ]
    snapshot = cast(
        RecoverySnapshot,
        SimpleNamespace(
            suffix=commits,
            journal=SimpleNamespace(
                records=[*intents, *commits],
                checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(kind="agent", id=AGENT)),
            ),
            baseline=SimpleNamespace(
                baseline=SimpleNamespace(iter_records=lambda: iter(copy.deepcopy(rows)))
            ),
        ),
    )
    replay = ChildReplay(snapshot)
    result = [(family, replay.project(family, copy.deepcopy(row))) for family, row in rows]
    result.extend(replay.additions())
    for family, row in result:
        validate_control_record(family, row)
    return replay, result


def test_an_attempt_keeps_its_claim_and_gets_no_unit_back() -> None:
    changes = _attempts()
    replay, rows = _replay(changes, [], late=True)
    found = dict(rows)
    record = found["work_attempts"]["record"]
    assert (record["state"], record["claimId"]) == ("declined", CLAIM)
    assert record["attemptCharged"] is True and record["decision"]["decision"] == "declined"
    search = found["work_searches"]["record"]
    assert (search["state"], search["attemptsUsed"]) == ("seeking", 1)
    assert record["messageSha256"] == SHA
    assert replay.deferred_count == 0
    _, again = _replay(changes, rows)
    assert again == rows
    # The digest of a message that is ready to send never changes.
    changed = copy.deepcopy(rows)
    dict(changed)["work_attempts"]["record"]["messageSha256"] = DRAFT
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay(changes[1:2], changed)
    found["work_attempts"]["record"]["claimId"] = str(uuid4())
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay(changes[2:3], rows)
    replay, rows = _replay(changes[1:2], [])
    assert rows == [] and replay.deferred_count == 1


def test_an_accepted_request_has_one_task_that_did_not_start() -> None:
    accepted = _accepted()
    _, rows = _replay([accepted], [])
    found = dict(rows)
    assert found["work_requests"]["task_id"] == TASK
    assert found["work_requests"]["reserved"] is True
    task = found["work_tasks"]["record"]
    assert (task["revision"], task["executionObservation"]["state"]) == (1, "not_started")
    _, again = _replay([accepted], rows)
    assert again == rows
    found["work_requests"]["task_id"] = str(uuid4())
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([accepted], rows)


def test_a_stop_request_stays_and_only_a_signed_settlement_confirms_it() -> None:
    ask = _change("task_cancel_requested", _stop(1, "none"), _stop(2, "requested"), mandatory=True)
    settle = _change(
        "task_cancel_settled", _stop(2, "requested"), _stop(3, "confirmed", "cancelled")
    )
    _, rows = _replay([_accepted(), ask], [])
    task = dict(rows)["work_tasks"]["record"]
    assert (task["lifecycle"], task["cancellation"]["state"]) == ("open", "requested")
    for order in (False, True):
        _, after = _replay([_accepted(), ask, settle], [], late=order)
        task = dict(after)["work_tasks"]["record"]
        assert (task["lifecycle"], task["cancellation"]["state"]) == ("cancelled", "confirmed")
        assert "progress" not in task
        _, again = _replay([ask], after)
        assert again == after
    lost = copy.deepcopy(rows)
    dict(lost)["work_tasks"]["record"]["cancellation"]["state"] = "none"
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([ask], lost)


def test_a_new_child_moves_the_parent_and_stays_visible() -> None:
    before = ParentBindingState(
        parentTaskId=TASK,
        parentRevision=1,
        parentAcceptanceTransactionId=str(uuid4()),
        inheritedLimitsSha256=SHA,
        parentCompleteBy=AT[9],
        childrenStopState="none",
    )
    after = before.model_copy(
        update={
            "parentRevision": 2,
            "childrenStopState": "unconfirmed",
            "childActionId": ACTION,
            "childRequestId": REQUEST,
            "childCompleteBy": AT[8],
        }
    )
    _, rows = _replay([_accepted(), _change("child_bound", before, after)], [])
    task = dict(rows)["work_tasks"]["record"]
    assert (task["revision"], task["cancellation"]["childrenStopState"]) == (2, "unconfirmed")


def test_a_closed_request_stays_closed_and_a_withdrawal_keeps_its_mark() -> None:
    closed = _change(
        "provider_decision_closed",
        _decision("pending", 1),
        _decision("declined", 2, declineCode="busy"),
        mandatory=True,
    )
    _, rows = _replay([closed], [])
    assert dict(rows)["work_requests"]["decision"]["decline"] == {"code": "busy"}
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([closed, _accepted()], rows)
    mark = _change(
        "request_withdrawn",
        _decision("pending", 0),
        _decision("withdrawn", 1, withdrawalRecorded=True),
        mandatory=True,
    )
    _, rows = _replay([mark], [])
    assert [family for family, _ in rows] == ["work_withdrawals"]


def test_a_child_with_two_different_ends_is_uncertain() -> None:
    start = _attempts()[0]
    stop = _delegation(stopKind="work.withdraw", stopMessageId=MESSAGE)
    ask = _change("child_stop_intent", _delegation(), stop, mandatory=True)
    proof = {"childTaskId": CHILD, "providerRevision": 3, "providerSha256": SHA}
    done = stop.model_copy(update=proof | {"childState": "finished"})
    seen = _change("child_observed", stop, done)
    _, rows = _replay([start, ask, seen], [], late=True)
    record = dict(rows)["work_attempts"]["record"]
    assert record["childState"] == "finished" and record["stopMessage"]["messageId"] == MESSAGE
    record["childState"] = "never_accepted"
    _, rows = _replay([seen], rows)
    assert dict(rows)["work_attempts"]["record"]["childState"] == "uncertain"


def test_the_root_view_keeps_its_newest_revision_and_stop_message() -> None:
    first = _goal_work(1)
    asked = _goal_work(2, withdrawalState="requested", withdrawMessageId=MESSAGE)
    ask = _change("goal_work_changed", first, asked, mandatory=True)
    _, rows = _replay([ask], [])
    row = dict(rows)["goal_work"]
    assert row["record"]["withdrawalState"] == "requested"
    assert row["withdraw_message"]["messageId"] == MESSAGE
    row["record"].update(revision=4, withdrawalState="confirmed")
    _, again = _replay([ask], rows)
    assert dict(again)["goal_work"]["record"]["withdrawalState"] == "confirmed"
    row["withdraw_message"]["messageId"] = str(uuid4())
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([ask], rows)
