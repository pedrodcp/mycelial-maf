"""Replay worker jobs, checkpoints on continued jobs, decision jobs and capacity.

No restored session is ever active: the publisher revokes each one. Only a signed stop
observation makes a job ``stopped``; an interruption or an expiry does not. A place in
the queue stays held until a signed total of a later revision releases it.
"""

from __future__ import annotations

import copy
import time
from collections.abc import Iterator
from functools import partial

from mycelial.services.recovery_capacity_accounting_types import CapacityAccountingState
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    JournalModel,
    SessionChangeCapsule,
    WorkerLaunchClaimedCapsule,
    WorkerReturnedCapsule,
    WorkerSessionReplacedCapsule,
    WorkerStoppedCapsule,
    WorkerStopReconciledCapsule,
)
from mycelial.services.recovery_session_change_types import (
    CheckpointState,
    DecisionJobState,
    JobChannelState,
)
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_row_replay import Row, RowReplay, intent_order, restore_conflict
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault

StoppedCapsules = WorkerStoppedCapsule | WorkerReturnedCapsule | WorkerStopReconciledCapsule
_KEYS = {
    # A task has one current job row. A continued job replaces the job in that row.
    "worker_jobs": ("task_id",),
    "decision_jobs": ("job_id",),
    "worker_checkpoints": ("checkpoint_id",),
    "worker_evidence": ("observation_id",),
}
_JOB_RANK = {"prepared": 0, "starting": 0, "running": 1, "stop_requested": 1, "lost": 2}
_COUNTERS = {"pending": "pending", "running": "running", "return_reserved": "returnReserved"}


def capacity_state(capsule: object) -> CapacityAccountingState | None:
    """Return the signed queue counters and the request hold of one change."""
    if isinstance(capsule, AccountingChangeCapsule) and isinstance(
        capsule.after, CapacityAccountingState
    ):
        return capsule.after
    return None


def replays_session(capsule: object) -> bool:
    """Say whether this replay and the child replay own the change completely."""
    if isinstance(capsule, WorkerLaunchClaimedCapsule):
        return capsule.controls is not None  # An older launch has digests only.
    return capacity_state(capsule) is not None or isinstance(
        capsule, (SessionChangeCapsule, WorkerSessionReplacedCapsule, StoppedCapsules)
    )


def _rank(state: str) -> int:
    return _JOB_RANK.get(state, 3)


def _launched(row: Row | None, cap: WorkerLaunchClaimedCapsule, launch: Row) -> Row:
    """Add the first job of a task, or keep the newer job that the baseline has."""
    if row is None:
        return copy.deepcopy(launch)
    if row["job"]["generation"] == 1 and row["job_id"] != cap.jobId:
        raise restore_conflict()
    return row


def _replaced(row: Row | None, cap: WorkerSessionReplacedCapsule) -> Row | None:
    """Move the same job to its next session identity."""
    if row is None:
        return None
    if row["job"]["generation"] >= cap.afterGeneration:
        return row
    if row["job_id"] != cap.jobId:
        raise restore_conflict()
    row["job"].update(generation=cap.afterGeneration, updatedAt=cap.replacedAt)
    row["session"].update(
        sessionId=cap.nextSessionId, generation=cap.afterGeneration, issuedAt=cap.replacedAt
    )
    return row


def _stopped(row: Row | None, cap: StoppedCapsules) -> Row | None:
    """Close a job that its supervisor saw stopped."""
    if row is None:
        return None
    job = row["job"]
    if job["generation"] > cap.generation or _rank(job["state"]) == 3:
        return row
    if row["job_id"] != cap.jobId:
        raise restore_conflict()
    job.update(
        generation=cap.generation,
        state="stopped",
        updatedAt=cap.stopRecordedAt,
        supervisorEvidenceRef={
            "ownerAgentId": cap.providerAgentId,
            "artifactId": cap.stopEvidenceId,
        },
    )
    return row


def _evidence(row: Row | None, record: Row) -> Row:
    """Add one signed stop observation; an observation never changes."""
    return row or {"observation_id": record["observationId"], "record": record}


def _channel(
    row: Row | None, after: JobChannelState, agent: str, retired: dict[str, Row]
) -> Row | None:
    """Apply the state of a job, and keep the job that a continued job replaced."""
    if row is not None and row["job"]["generation"] > after.generation:
        return row
    if row is None or row["job_id"] != after.jobId:
        if after.jobState != "starting":
            return None
        if row is not None:
            if row["job"]["generation"] == after.generation:
                raise restore_conflict()
            retired[row["job_id"]] = {
                "job_id": row["job_id"],
                "task_id": row["task_id"],
                "job": row["job"],
                "session": row["session"],
            }
        context = {"kind": "task", "taskRef": {"agentId": agent, "taskId": after.taskId}}
        row = {
            "job_id": after.jobId,
            "task_id": after.taskId,
            "holder": after.holderId,
            "coordinator_generation": after.coordinatorGeneration,
            "session_sha256": None,
            "session_active": False,
            "result_id": after.resultId,
            "delete_by": None,
            "job": {
                "jobId": after.jobId,
                "agentId": agent,
                "attemptId": after.attemptId,
                "generation": after.generation,
                "context": context,
                "role": "capability",
                "state": after.jobState,
                "createdAt": after.jobCreatedAt,
                "completeBy": after.expiresAt,
            },
            "session": {
                "agentId": agent,
                "jobId": after.jobId,
                "context": context,
                "role": "capability",
            },
        }
    job, session = row["job"], row["session"]
    if job["generation"] == after.generation and _rank(job["state"]) > _rank(after.jobState):
        return row
    job.update(generation=after.generation, state=after.jobState)
    session.update(
        sessionId=after.sessionId,
        generation=after.generation,
        issuedAt=after.sessionIssuedAt,
        expiresAt=after.expiresAt,
        state=after.sessionState,
    )
    if after.revokedAt is not None:
        session["revokedAt"] = after.revokedAt
    if after.stopEvidence is not None:
        job["supervisorEvidenceRef"] = {
            "ownerAgentId": agent,
            "artifactId": after.stopEvidence.evidenceId,
        }
    return row


def _saved(row: Row | None, after: CheckpointState, agent: str) -> Row:
    """Add the control row of a checkpoint; its state bytes are not in the journal."""
    if row is not None:
        if (row["job_id"], row["record"]["stateSha256"]) != (after.jobId, after.stateSha256):
            raise restore_conflict()
        return row
    return {
        "checkpoint_id": after.checkpointId,
        "task_id": after.taskId,
        "job_id": after.jobId,
        "input_sha256": after.inputSha256,
        "ledger_sha256": after.ledgerSha256,
        "profile_sha256": after.profileSha256,
        "delete_by": after.deleteBy,
        "consumed": False,
        "source_ids": None,
        "record": {
            "checkpointId": after.checkpointId,
            "agentId": agent,
            "jobId": after.jobId,
            "taskRef": {"agentId": agent, "taskId": after.taskId},
            "stateSha256": after.stateSha256,
            "createdAt": after.createdAt,
        },
    }


def _decision(row: Row | None, after: DecisionJobState, agent: str) -> Row | None:
    """Apply the state of a decision job; its slot stays held without a stop proof."""
    if row is None:
        if after.jobState != "running":
            return None
        row = {
            "job_id": after.jobId,
            "holder": after.holderId,
            "session_sha256": None,
            "job": {
                "jobId": after.jobId,
                "agentId": agent,
                "generation": after.generation,
                "role": after.role,
                "state": "running",
                "createdAt": after.createdAt,
            },
            "session": {
                "sessionId": after.sessionId,
                "agentId": agent,
                "jobId": after.jobId,
                "generation": after.generation,
                "role": after.role,
                "issuedAt": after.createdAt,
                "expiresAt": after.expiresAt,
            },
        }
    job, session = row["job"], row["session"]
    if session["sessionId"] != after.sessionId or row["holder"] != after.holderId:
        raise restore_conflict()
    if _rank(job["state"]) > _rank(after.jobState):
        return row
    row.update(occupied=after.occupied, outcome=after.outcome)
    job["state"] = after.jobState
    session["state"] = after.sessionState
    if after.revokedAt is not None:
        session["revokedAt"] = after.revokedAt
    if after.stopEvidence is not None:
        job["supervisorEvidenceRef"] = {
            "ownerAgentId": agent,
            "artifactId": after.stopEvidence.evidenceId,
        }
    return row


class SessionReplay:
    """Prepare worker rows and queue holds before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot, storage: StorageHolds) -> None:
        """Join each signed job change to its row; a failure keeps the earlier view."""
        self._replay = RowReplay(_KEYS)
        self._retired: dict[str, Row] = {}
        self._consumed: set[str] = set()
        self._capacity: Row | None = None
        self._agent = snapshot.journal.checkpoint.authorityRef.id
        order = intent_order(snapshot)
        changes: list[tuple[int, JournalModel]] = []
        for signed in snapshot.suffix:
            self._replay.guard()
            if signed.record.phase == "commit" and replays_session(signed.record.data):
                if snapshot.journal.checkpoint.authorityRef.kind != "agent":
                    raise restore_conflict()
                position = order.get(str(signed.record.transactionId), signed.record.sequence)
                changes.append((position, signed.record.data))
        for position, capsule in changes:
            self._collect(position, capsule)
        self.deferred_count = self._replay.run(snapshot)
        if not changes:
            return
        jobs: set[str] = set()
        history: set[str] = set()
        baseline: Row | None = None
        deadline = time.monotonic() + 300
        for family, row in snapshot.baseline.baseline.iter_records():
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")
            if family == "worker_jobs":
                jobs.add(row["job_id"])
            elif family == "worker_history":
                history.add(row["job_id"])
            elif family == "work_capacity":
                if baseline is not None:
                    raise restore_conflict()
                baseline = copy.deepcopy(row)
        self._retired = {
            job: row for job, row in sorted(self._retired.items()) if job not in history
        }
        self._capacity = self._held(baseline, sorted(changes, key=lambda value: value[0]))
        for _, capsule in changes:
            if (
                isinstance(capsule, WorkerLaunchClaimedCapsule)
                and capsule.controls is not None
                and capsule.jobId not in jobs | history
            ):
                controls = capsule.controls
                storage.retain(
                    "worker_jobs",
                    capsule.jobId,
                    control=controls.controlChargeBytes,
                    payload=controls.payloadChargeBytes,
                    observed_control=controls.afterStorage.controlBytes,
                    observed_payload=controls.afterStorage.payloadBytes,
                )

    def _collect(self, order: int, capsule: object) -> None:
        add, agent = partial(self._replay.add, order=order), self._agent
        if isinstance(capsule, WorkerLaunchClaimedCapsule):
            if capsule.controls is None or capsule.providerAgentId != agent:
                raise restore_conflict()
            row = {
                "job_id": capsule.jobId,
                "task_id": capsule.taskRef.taskId,
                "holder": capsule.supervisorId,
                "coordinator_generation": capsule.coordinatorGeneration,
                "session_sha256": None,
                "session_active": False,
                "result_id": capsule.resultId,
                "delete_by": capsule.inputDeleteBy,
                "job": capsule.controls.job,
                "session": capsule.controls.session,
            }
            step = partial(_launched, cap=capsule, launch=row)
            add("worker_jobs", (capsule.taskRef.taskId,), step)
        elif isinstance(capsule, WorkerSessionReplacedCapsule):
            add("worker_jobs", (capsule.taskRef.taskId,), partial(_replaced, cap=capsule))
        elif isinstance(capsule, StoppedCapsules):
            add("worker_jobs", (capsule.taskRef.taskId,), partial(_stopped, cap=capsule))
            record = {
                "observationId": capsule.stopEvidenceId,
                "agentId": agent,
                "jobId": capsule.jobId,
                "generation": capsule.generation,
                "observedAt": capsule.observedAt,
                "state": "never_started" if capsule.executionState == "not_started" else "stopped",
            }
            add("worker_evidence", (capsule.stopEvidenceId,), partial(_evidence, record=record))
        elif isinstance(capsule, SessionChangeCapsule):
            self._collect_session(order, capsule)

    def _collect_session(self, order: int, capsule: SessionChangeCapsule) -> None:
        add, agent, after = partial(self._replay.add, order=order), self._agent, capsule.after
        if isinstance(after, JobChannelState):
            if capsule.plan.continuation is not None:
                # One checkpoint starts at most one continued job.
                self._consumed.add(capsule.plan.continuation.checkpointId)
            step = partial(_channel, after=after, agent=agent, retired=self._retired)
            add("worker_jobs", (after.taskId,), step)
        elif isinstance(after, CheckpointState):
            add(
                "worker_checkpoints",
                (after.checkpointId,),
                partial(_saved, after=after, agent=agent),
            )
        else:
            add("decision_jobs", (after.jobId,), partial(_decision, after=after, agent=agent))
        evidence = None if isinstance(after, CheckpointState) else after.stopEvidence
        if evidence is not None and not isinstance(after, CheckpointState):
            record = {
                "observationId": evidence.evidenceId,
                "agentId": agent,
                "jobId": after.jobId,
                "generation": evidence.generation,
                "observedAt": evidence.observedAt,
                "state": evidence.state,
            }
            add("worker_evidence", (evidence.evidenceId,), partial(_evidence, record=record))

    @staticmethod
    def _held(baseline: Row | None, changes: list[tuple[int, JournalModel]]) -> Row | None:
        """Use the newest signed counters, and never release a place after them.

        A stop has no counter revision, so its release is not repeated here. The place
        stays held until live checks release it.
        """
        if baseline is None:
            if any(not isinstance(value, SessionChangeCapsule) for _, value in changes):
                raise restore_conflict()
            return None  # Decision jobs do not use the queue.
        held, last = baseline, -1
        for order, capsule in changes:
            state = capacity_state(capsule)
            if state is not None:
                revision, counters = state.revision, state.model_dump()
            elif isinstance(capsule, WorkerLaunchClaimedCapsule) and capsule.controls is not None:
                revision = capsule.controls.afterCapacityRevision
                counters = capsule.afterCapacity.model_dump()
            else:
                continue
            if revision >= held["revision"]:
                held = held | {name: counters[field] for name, field in _COUNTERS.items()}
                held["revision"], last = revision, order
        for order, capsule in changes:
            if order > last and isinstance(capsule, SessionChangeCapsule):
                if isinstance(capsule.after, JobChannelState) and capsule.plan.continuation:
                    counters = capsule.after.capacity.model_dump()
                    held = held | {
                        name: max(held[name], counters[field]) for name, field in _COUNTERS.items()
                    }
        return held

    def project(self, family: str, row: Row) -> Row:
        """Return the replayed worker row; the publisher revokes its session."""
        if family == "work_capacity" and self._capacity is not None:
            return self._capacity
        row = self._replay.project(family, row)
        if family == "worker_checkpoints" and row["checkpoint_id"] in self._consumed:
            return {**row, "consumed": True}
        return row

    def additions(self) -> Iterator[tuple[str, Row]]:
        """Yield the jobs, checkpoints and observations that came after the baseline."""
        for family, row in self._replay.additions():
            yield family, self.project(family, row)
        for row in self._retired.values():
            yield "worker_history", row
