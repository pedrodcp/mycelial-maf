"""Project capability jobs into closed session facts for mandatory interruption (ticket 47).

``WorkerStore.interrupted`` revokes a job's channel and marks its execution
``unknown`` (I1/I2/I3). These helpers build the closed ``JobChannelState``
facts that the ``job_interrupted`` session change binds, and check the
published interruption that ``TaskCancellation.settle_pending`` needs (I5).

Only identities, generations, revisions, SHA-256 digests, closed states and
the original UTC clocks leave the owning rows. The channel token verifier
(``worker_jobs.session_sha256``), task input and output, and free-text
reasons never enter a state. Interruption never proves that a worker stopped,
so nothing here releases capacity or settles cancellation by itself.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    JobChannelState,
    SessionFamily,
    StopEvidenceFacts,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

JOB_FAMILY: SessionFamily = "worker_jobs"
# Decision 7: the restart sweep handles at most this many jobs per transaction,
# ordered by job ID, and at most this many pages per poll. This bounds the
# custody calls made while the storage and coordinator locks are held.
INTERRUPT_BATCH = 16
INTERRUPT_PAGES = 16


def _sha256(value: Any) -> str:
    """Digest the exact canonical JSON of an owning record; the record stays in SQL."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def interrupt_key(job_id: UUID, generation: int, session_id: str) -> UUID:
    """Return the stable change key of one channel generation's interruption.

    Decision 7: ``uuid5(jobId, f"interrupt:{generation}:{sessionId}")``. An
    exact retry or a restart in the middle of a sweep reuses the same key, so
    custody never records two interruptions of one channel.
    """
    return uuid5(job_id, f"interrupt:{int(generation)}:{UUID(str(session_id))}")


def capacity_facts(connection: Connection) -> CapacityFacts:
    """Read the aggregate capacity counters that interruption must leave unchanged."""
    row = (
        connection.execute(
            text(
                "SELECT pending,running,return_reserved FROM control.work_capacity WHERE singleton"
            )
        )
        .mappings()
        .one()
    )
    return CapacityFacts(
        pending=row["pending"], running=row["running"], returnReserved=row["return_reserved"]
    )


def job_channel_state(
    row: Mapping[str, Any],
    task: Mapping[str, Any],
    capacity: CapacityFacts,
    stop_evidence: StopEvidenceFacts | None = None,
) -> JobChannelState:
    """Project one ``worker_jobs`` row and its task into closed channel facts.

    ``jobSha256``, ``sessionRecordSha256`` and ``taskSha256`` digest the exact
    stored JSON, so the next owned transition binds the precise before state,
    including the ``running`` step that ``run_prepared`` records without a
    change of its own (W6, decision 9). ``stop_evidence`` is the installed stop
    observation of a ``stopped`` job (ticket 47 W3-W5). Raises ``ValueError`` or ``KeyError``
    for facts that the closed type cannot represent; mandatory callers then
    commit their restriction with a gap instead.
    """
    job, session, record = row["job"], row["session"], task["record"]
    return JobChannelState(
        jobId=str(row["job_id"]),
        taskId=str(row["task_id"]),
        attemptId=job["attemptId"],
        resultId=str(row["result_id"]),
        sessionId=session["sessionId"],
        generation=job["generation"],
        holderId=str(row["holder"]),
        coordinatorGeneration=row["coordinator_generation"],
        jobState=job["state"],
        sessionState=session["state"],
        jobSha256=_sha256(job),
        sessionRecordSha256=_sha256(session),
        taskRevision=record["revision"],
        taskSha256=_sha256(record),
        taskLifecycle=record["lifecycle"],
        taskProgress=record.get("progress"),
        executionObservation=record["executionObservation"]["state"],
        cancellationState=record["cancellation"]["state"],
        jobCreatedAt=job["createdAt"],
        sessionIssuedAt=session["issuedAt"],
        expiresAt=session["expiresAt"],
        revokedAt=session.get("revokedAt"),
        capacity=capacity,
        stopEvidence=stop_evidence,
    )


def interruption_published(store: ControlStore, connection: Connection, job_row: Any) -> bool:
    """Report whether a ``lost`` job's exact interruption carries a published terminal (I5).

    With session capture inactive this keeps legacy behaviour and returns
    ``True``. Otherwise the latest session change of the job must be published
    and authenticated, and it must describe this exact lost job: the same
    channel generation and session, and the same stored job and session JSON.
    A pending or gapped interruption, a legacy lost job without any record, or
    an unauthenticated relay all return ``False``, which keeps cancellation
    unsettled and every hold in place (decision 6).
    """
    capture = store.session
    if not capture.active(connection):
        return True
    try:
        state = capture.latest_state(connection, JOB_FAMILY, UUID(str(job_row["job_id"])))
    except ServiceFault:
        return False
    job, session = job_row["job"], job_row["session"]
    return (
        isinstance(state, JobChannelState)
        and state.jobState == "lost"
        and state.sessionState == "revoked"
        and state.generation == job["generation"]
        and state.sessionId == session["sessionId"]
        and state.jobSha256 == _sha256(job)
        and state.sessionRecordSha256 == _sha256(session)
    )
