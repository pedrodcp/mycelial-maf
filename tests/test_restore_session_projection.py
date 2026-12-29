"""Replayed worker jobs stay closed, and a place in the queue stays held."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_capacity_accounting_types import CapacityAccountingState
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    ObservationTaskRef,
    SessionChangeCapsule,
    WorkerCapacity,
    WorkerLaunchClaimedCapsule,
    WorkerReturnedCapsule,
    WorkerSessionReplacedCapsule,
    WorkerStoppedCapsule,
)
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    CheckpointState,
    DecisionJobState,
    JobChannelState,
    StopEvidenceFacts,
)
from mycelial.services.restore_child_projection import ChildReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_session_projection import SessionReplay
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault

AGENT, PEER, REQUEST, TASK, JOB, SESSION, RESULT = (str(uuid4()) for _ in range(7))
HOLDER, ATTEMPT, EVIDENCE, NEXT_JOB, NEXT_SESSION, SAVED = (str(uuid4()) for _ in range(6))
AT = [f"2026-12-29T0{hour}:00:00Z" for hour in range(10)]
SHA = "a" * 64
REF = ObservationTaskRef(agentId=AGENT, taskId=TASK)
Rows = list[tuple[str, dict[str, Any]]]


def _capacity(pending: int, running: int, revision: int) -> tuple[str, dict[str, Any]]:
    return "work_capacity", {
        "singleton": True,
        "pending": pending,
        "running": running,
        "return_reserved": running,
        "revision": revision,
    }


def _admission(revision: int, pending: int, reserved: bool) -> AccountingChangeCapsule:
    state = CapacityAccountingState(
        requestId=REQUEST,
        requesterId=PEER,
        principalId=PEER,
        requestSha256=SHA,
        offeredAcceptBy=AT[8],
        revision=revision,
        pending=pending,
        running=0,
        returnReserved=0,
        reserved=reserved,
        receivedAt=AT[0],
        acceptEndsAt=AT[8],
        deleteBy=AT[9],
        decisionRevision=1,
        decision="pending",
    )
    return AccountingChangeCapsule.model_construct(after=state)


def _launch(task_revision: int = 2, capacity_revision: int = 4) -> WorkerLaunchClaimedCapsule:
    task = {
        "task_id": TASK,
        "requester_id": PEER,
        "request_id": REQUEST,
        "input_received": True,
        "input_sha256": None,
        "input_delete_by": AT[9],
        "input_collected_at": AT[0],
        "record": {
            "taskRef": REF.model_dump(),
            "requesterAgentId": PEER,
            "revision": task_revision,
            "acceptedTerms": {"requestId": REQUEST, "completeBy": AT[9]},
            "lifecycle": "open",
            "progress": "running",
            "waitReasons": [],
            "executionObservation": {"state": "unknown", "sourceAgentId": AGENT},
            "cancellation": {"state": "none", "childrenStopState": "none"},
        },
    }
    controls = SimpleNamespace(
        afterTask=task,
        job={"jobId": JOB, "agentId": AGENT, "generation": 1, "state": "starting"},
        session={"sessionId": SESSION, "jobId": JOB, "generation": 1, "state": "active"},
        beforeCapacityRevision=capacity_revision - 1,
        afterCapacityRevision=capacity_revision,
        controlChargeBytes=100,
        payloadChargeBytes=10,
        afterStorage=SimpleNamespace(controlBytes=150, payloadBytes=10),
    )
    return WorkerLaunchClaimedCapsule.model_construct(
        providerAgentId=AGENT,
        taskRef=REF,
        jobId=JOB,
        sessionId=SESSION,
        resultId=RESULT,
        supervisorId=HOLDER,
        coordinatorGeneration=1,
        inputDeleteBy=AT[9],
        afterTaskRevision=task_revision,
        afterCapacity=WorkerCapacity(pending=0, running=1, returnReserved=1),
        controls=cast(Any, controls),
    )


def _stop(kind: Any, execution: str, revision: int = 3, **changes: Any) -> Any:
    return kind.model_construct(
        providerAgentId=AGENT,
        taskRef=REF,
        jobId=JOB,
        generation=1,
        executionState=execution,
        stopEvidenceId=EVIDENCE,
        observedAt=AT[3],
        stopRecordedAt=AT[3],
        afterTaskRevision=revision,
        requesterAgentId=PEER,
        requestId=REQUEST,
        **changes,
    )


def _channel(job: str, generation: int, state: str, revision: int, **changes: Any) -> Any:
    return JobChannelState.model_validate(
        {
            "jobId": job,
            "taskId": TASK,
            "attemptId": ATTEMPT,
            "resultId": RESULT,
            "sessionId": NEXT_SESSION,
            "generation": generation,
            "holderId": HOLDER,
            "coordinatorGeneration": 1,
            "jobState": state,
            "sessionState": "active",
            "jobSha256": SHA,
            "sessionRecordSha256": SHA,
            "taskRevision": revision,
            "taskSha256": SHA,
            "taskLifecycle": "open",
            "taskProgress": "running",
            "executionObservation": "unknown",
            "cancellationState": "none",
            "jobCreatedAt": AT[4],
            "sessionIssuedAt": AT[4],
            "expiresAt": AT[8],
            "capacity": CapacityFacts(pending=0, running=1, returnReserved=1),
        }
        | changes
    )


def _change(after: Any, checkpoint: str | None = None) -> SessionChangeCapsule:
    continuation = None if checkpoint is None else SimpleNamespace(checkpointId=checkpoint)
    plan = cast(Any, SimpleNamespace(continuation=continuation))
    return SessionChangeCapsule.model_construct(plan=plan, after=after)


def _replay(capsules: list[Any], rows: Rows, *, late: bool = False) -> tuple[int, dict[str, Any]]:
    """Return the deferred count and the single projected row of each family."""

    def record(sequence: int, phase: str, index: int) -> Any:
        return SimpleNamespace(
            record=SimpleNamespace(
                sequence=sequence, phase=phase, data=capsules[index], transactionId=str(index)
            )
        )

    order = list(range(len(capsules)))
    intents = [record(index + 1, "intent", index) for index in order]
    commits = [
        record(100 + place, "commit", index)
        for place, index in enumerate(reversed(order) if late else order)
    ]
    storage_row = {"singleton": True, "control_bytes": 100, "payload_bytes": 0}
    rows = [*rows, ("storage_usage", storage_row)]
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
    storage = StorageHolds(snapshot)
    sessions, children = SessionReplay(snapshot, storage), ChildReplay(snapshot)
    storage.finish()
    result: dict[str, Any] = {}
    projected = [
        (family, sessions.project(family, children.project(family, storage.project(family, row))))
        for family, row in rows
    ]
    for family, row in [*projected, *children.additions(), *sessions.additions()]:
        if family != "storage_usage":
            validate_control_record(family, row)
        assert family not in result
        result[family] = row
    return sessions.deferred_count + children.deferred_count, result


def test_a_task_that_started_after_the_baseline_gets_its_rows() -> None:
    changes = [_admission(3, 1, True), _launch()]
    for late in (False, True):
        deferred, found = _replay(changes, [_capacity(0, 0, 2)], late=late)
        assert deferred == 0
        assert found["work_tasks"]["record"]["progress"] == "running"
        assert found["worker_jobs"]["job_id"] == JOB
        assert found["worker_jobs"]["session_active"] is False
        assert found["work_requests"]["reserved"] is False
        assert found["work_capacity"]["running"] == 1
        assert found["work_capacity"]["revision"] == 4
        assert found["storage_usage"]["control_bytes"] == 200
    again = [(family, row) for family, row in found.items() if family != "storage_usage"]
    _, twice = _replay(changes, again)
    assert {family: twice[family] for family, _ in again} == dict(again)


def test_a_missing_counter_revision_does_not_stop_the_restore() -> None:
    _, found = _replay([_launch(capacity_revision=9)], [_capacity(5, 0, 2)])
    assert found["work_capacity"]["revision"] == 9
    _, found = _replay([_launch(capacity_revision=4)], [_capacity(5, 3, 7)])
    assert (found["work_capacity"]["pending"], found["work_capacity"]["running"]) == (5, 3)


def test_a_signed_stop_closes_the_job_and_keeps_the_place() -> None:
    stop = _stop(WorkerStoppedCapsule, "completed")
    for late in (False, True):
        _, found = _replay([_launch(), stop], [_capacity(0, 0, 2)], late=late)
        assert found["worker_jobs"]["job"]["state"] == "stopped"
        assert found["worker_evidence"]["record"]["state"] == "stopped"
        assert found["work_tasks"]["record"]["lifecycle"] == "completed"
        assert "progress" not in found["work_tasks"]["record"]
        assert found["work_capacity"]["running"] == 1
    _, found = _replay(
        [
            _admission(3, 1, True),
            _launch(),
            _stop(WorkerReturnedCapsule, "stopped", returnPending=True),
        ],
        [_capacity(0, 0, 2)],
    )
    assert found["work_requests"]["reserved"] is True
    assert found["work_tasks"]["record"]["lifecycle"] == "open"
    assert found["work_tasks"]["record"]["progress"] == "recovering"


def test_a_stop_without_its_job_is_deferred() -> None:
    deferred, found = _replay([_stop(WorkerStoppedCapsule, "failed")], [_capacity(0, 1, 2)])
    assert deferred == 1 and "worker_jobs" not in found


def test_a_new_session_has_no_place_for_another_job() -> None:
    replaced = WorkerSessionReplacedCapsule.model_construct(
        providerAgentId=AGENT,
        taskRef=REF,
        jobId=JOB,
        afterGeneration=2,
        nextSessionId=NEXT_SESSION,
        replacedAt=AT[2],
    )
    _, found = _replay([_launch(), replaced], [_capacity(0, 0, 2)])
    assert found["worker_jobs"]["session"]["sessionId"] == NEXT_SESSION
    wrong = replaced.model_copy(update={"jobId": NEXT_JOB})
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([_launch(), wrong], [_capacity(0, 0, 2)])


def test_a_continued_job_keeps_the_old_job_and_spends_its_checkpoint() -> None:
    saved = CheckpointState(
        checkpointId=SAVED,
        jobId=JOB,
        taskId=TASK,
        generation=1,
        stateSha256=SHA,
        inputSha256=SHA,
        ledgerSha256=SHA,
        profileSha256=SHA,
        actionReceiptRefsSha256=SHA,
        createdAt=AT[2],
        deleteBy=AT[9],
        chargedBytes=8192,
    )
    changes = [
        _launch(),
        _change(saved),
        _stop(WorkerReturnedCapsule, "stopped", returnPending=True),
        _change(_channel(NEXT_JOB, 2, "starting", 4), SAVED),
    ]
    _, found = _replay(changes, [_capacity(0, 0, 2)])
    assert found["worker_jobs"]["job_id"] == NEXT_JOB
    assert found["worker_history"]["job_id"] == JOB
    assert found["worker_history"]["job"]["state"] == "stopped"
    assert found["worker_checkpoints"]["consumed"] is True
    lost = _channel(
        NEXT_JOB,
        2,
        "lost",
        5,
        sessionState="revoked",
        revokedAt=AT[5],
        taskProgress="recovering",
    )
    _, found = _replay([*changes, _change(lost)], [_capacity(0, 0, 2)], late=True)
    assert found["worker_jobs"]["job"]["state"] == "lost"
    assert found["work_tasks"]["record"]["executionObservation"]["state"] == "unknown"
    assert found["work_capacity"]["running"] == 1


def _decision(state: str, **changes: Any) -> DecisionJobState:
    return DecisionJobState.model_validate(
        {
            "jobId": JOB,
            "role": "goal_check",
            "holderId": HOLDER,
            "sessionId": SESSION,
            "quotaOwnerId": str(uuid4()),
            "handlerSha256": SHA,
            "contextSha256": SHA,
            "jobState": state,
            "sessionState": "active",
            "occupied": True,
            "outcome": "running",
            "jobSha256": SHA,
            "sessionRecordSha256": SHA,
            "createdAt": AT[1],
            "expiresAt": AT[5],
        }
        | changes
    )


def test_a_decision_slot_is_free_only_after_a_signed_stop() -> None:
    revoked = {"sessionState": "revoked", "revokedAt": AT[2]}
    start = _change(_decision("running"))
    lost = _change(_decision("lost", outcome="error", **revoked))
    _, found = _replay([start, lost], [], late=True)
    assert (found["decision_jobs"]["occupied"], found["decision_jobs"]["outcome"]) == (
        True,
        "error",
    )
    proof = StopEvidenceFacts(
        evidenceId=EVIDENCE,
        evidenceSha256=SHA,
        state="stopped",
        generation=1,
        observedAt=AT[3],
        workerInstanceSha256=SHA,
    )
    closed = _change(
        _decision("stopped", outcome="interrupted", occupied=False, stopEvidence=proof, **revoked)
    )
    _, found = _replay([start, lost, closed], [], late=True)
    assert found["decision_jobs"]["occupied"] is False
    assert found["worker_evidence"]["record"]["observationId"] == EVIDENCE
