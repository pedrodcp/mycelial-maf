"""Capture a continued job's chain from its K1 root (ticket 47 K1, K2, W1-W5, I4).

A checkpoint continuation (K1, ``job_continued``) creates the next stable job
of the original attempt. Ticket 31's tables allow one launch and one stop per
task, so the continued job's transitions (W1 replacement, W2 checkpoint, W3
finish, W4 return, W5 reconciled stop) are typed session changes rooted at
its K1 record (decision 3). A first job keeps ticket 31's capture unchanged.

Every helper here reads and authenticates retained source rows and receipts;
none of them writes a job, re-issues a channel or releases a hold. Owners call
``begin_job_change`` under their locks before the owning SQL and
``complete_job_change`` after it, in the same transaction, then publish the
change key before acknowledgement.

Security constraints:

- States carry only identities, digests, generations, closed states and
  original clocks. The channel token verifier (``worker_jobs.session_sha256``),
  task input, checkpoint bytes, worker output and the worker instance string
  never enter a state; the instance is kept only as its SHA-256 digest.
- The custodian does not compare a capsule's before-state digests with the
  previous after-state (WP0 finding). ``verify_continued_row`` therefore
  checks on the source side that the owning row is exactly the latest
  published after-state, allowing only the untracked W6 ``starting`` to
  ``running`` step (decision 9).
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    CheckpointState,
    JobChannelState,
    SessionOperation,
    StopEvidenceFacts,
    continuation_change_key,
    derived_identity,
)
from mycelial.services.recovery_session_changes import JobChain, PreparedSession, SessionRelay
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

# Continued-job operations that release a running and return hold. Only these
# end a continued job with installed stop evidence, so only they can authorize
# a later continuation (K2) or aggregate capacity reuse.
STOP_OPERATIONS: frozenset[str] = frozenset({"job_finished", "job_returned", "job_stop_reconciled"})
JobOperation = Literal[
    "session_replaced", "job_finished", "job_returned", "job_stop_reconciled", "checkpoint_saved"
]
# The changes that open one channel generation of a continued job.
_CHANNEL_STARTS = frozenset({"job_continued", "session_replaced"})
_CONFLICT = "worker_session_evidence_conflict"
# Source rows are SQLAlchemy mappings or plain dicts of the same columns.
Row = Any


def _hash(value: Any) -> str:
    """Fingerprint canonical JSON exactly as the ticket 31 capsules do."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _clock(value: datetime) -> str:
    """Serialize a trusted UTC instant the way the owners do."""
    return value.isoformat().replace("+00:00", "Z")


def _conflict() -> ServiceFault:
    return ServiceFault(_CONFLICT, 409)


# -- Deterministic identities -------------------------------------------------------


@dataclass(frozen=True)
class ContinuationIdentities:
    """The new job's identities, fixed by the consumed checkpoint (K1 exact retry)."""

    key: UUID
    job: UUID
    session: UUID
    result: UUID
    decision: UUID


def continuation_identities(checkpoint: UUID) -> ContinuationIdentities:
    """Derive K1's change key and new IDs from the checkpoint it consumes.

    A checkpoint is consumed at most once, so ``uuid5(checkpointId,
    "continuation")`` names exactly one continuation. An exact retry or
    restart after interrupted SQL reuses the same key and the same new job,
    session, result and decision identities.
    """
    return ContinuationIdentities(
        key=continuation_change_key(checkpoint),
        job=derived_identity(checkpoint, "continuation-job"),
        session=derived_identity(checkpoint, "continuation-session"),
        result=derived_identity(checkpoint, "continuation-result"),
        decision=derived_identity(checkpoint, "continuation-decision"),
    )


def change_key(job: UUID, operation: SessionOperation, generation: int, session: str) -> UUID:
    """Name one transition of one exact channel generation of a continued job.

    Two callers racing for the same transition of the same generation use the
    same key, so custody holds one intent and the owning row lock picks one
    SQL winner.
    """
    return uuid5(job, f"{operation}:{generation}:{UUID(session)}")


def stop_evidence_id(job: UUID, generation: int) -> UUID:
    """Name the single installed stop observation of a continued job generation."""
    return derived_identity(job, f"stop-evidence:{generation}")


def replacement_session_id(job: UUID, generation: int) -> UUID:
    """Name the next channel issued when generation ``generation`` is replaced."""
    return derived_identity(job, f"session:{generation + 1}")


def saved_checkpoint_id(job: UUID, generation: int, binding: str) -> UUID:
    """Name the checkpoint of identical state, profile and ledger on one generation.

    ``binding`` is a SHA-256 hex digest computed by the owner, never caller
    text, so concurrent saves of the same state share one checkpoint.
    """
    if len(binding) != 64 or any(character not in "0123456789abcdef" for character in binding):
        raise ServiceFault("invalid_request", 400)
    return derived_identity(job, f"checkpoint:{generation}:{binding}")


def checkpoint_change_key(checkpoint: UUID) -> UUID:
    """Name the single W2 creation change of a continued job's checkpoint."""
    return uuid5(checkpoint, "checkpoint_saved")


# -- Typed source facts --------------------------------------------------------------


def capacity_facts(row: Row) -> CapacityFacts:
    """Type the aggregate capacity counters read under the owner's lock."""
    return CapacityFacts(
        pending=row["pending"], running=row["running"], returnReserved=row["return_reserved"]
    )


def read_capacity(connection: Connection, *, lock: bool) -> CapacityFacts:
    """Read the aggregate counters, optionally locking them for the owning transaction.

    Owners lock before they compute a before-state so that the before and
    after counters of one change differ only by their own update.
    """
    query = "SELECT pending,running,return_reserved FROM control.work_capacity WHERE singleton"
    if lock:
        query += " FOR UPDATE"
    return capacity_facts(connection.execute(text(query)).mappings().one())


def stop_evidence(evidence: Row) -> StopEvidenceFacts:
    """Type an installed stop observation; the instance string is kept only as a digest."""
    instance = evidence.get("workerInstanceId")
    try:
        return StopEvidenceFacts(
            evidenceId=evidence["observationId"],
            evidenceSha256=_hash(dict(evidence)),
            state=evidence["state"],
            generation=evidence["generation"],
            observedAt=evidence["observedAt"],
            workerInstanceSha256=hashlib.sha256(instance.encode()).hexdigest()
            if isinstance(instance, str)
            else None,
        )
    except ValidationError, KeyError, TypeError, AttributeError:
        # ``yielded`` or a malformed record is never accepted as stop evidence.
        raise _conflict() from None


def job_evidence(connection: Connection, job: Row) -> dict[str, Any] | None:
    """Load the installed stop evidence a stopped job names, if any."""
    reference = job.get("supervisorEvidenceRef")
    if reference is None:
        return None
    evidence = connection.execute(
        text("SELECT record FROM control.worker_evidence WHERE observation_id=:id"),
        {"id": UUID(reference["artifactId"])},
    ).scalar_one_or_none()
    if not isinstance(evidence, dict):
        raise _conflict()
    return evidence


def channel_state(
    row: Row,
    task: Row,
    capacity: CapacityFacts,
    evidence: Row | None = None,
) -> JobChannelState:
    """Type one worker job row, its task view and capacity as a closed channel state.

    ``task`` is the task view (``work_tasks.record``). This reuses the
    interruption projection (``job_channel_state``) so every job-channel
    change digests the same stored JSON; the session verifier column is never
    read.
    """
    from mycelial.services.recovery_worker_interruption import job_channel_state

    facts = stop_evidence(evidence) if evidence is not None else None
    try:
        return job_channel_state(row, {"record": task}, capacity, facts)
    except ValidationError, ValueError, KeyError, TypeError:
        # A job state or clock outside the closed types (for example the
        # producer-less ``yielded``) is refused rather than recorded.
        raise _conflict() from None


def read_channel(
    connection: Connection, job_id: UUID, *, lock_capacity: bool = False
) -> JobChannelState:
    """Read a job's committed row, task view and capacity as a channel state."""
    row = (
        connection.execute(
            text(
                "SELECT j.*,t.record AS task_record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.job_id=:id"
            ),
            {"id": job_id},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise _conflict()
    capacity = read_capacity(connection, lock=lock_capacity)
    return channel_state(row, row["task_record"], capacity, job_evidence(connection, row["job"]))


# -- Chain resolution and source checks -----------------------------------------------


def continued_chain(store: ControlStore, connection: Connection, job_id: UUID) -> JobChain | None:
    """Return the K1-rooted chain of a continued job, or ``None`` for any other job.

    A job with a ticket 31 launch relay, or with the marker that replaced it
    (ticket 62), is a first job and keeps ticket 31's capture. Otherwise the job
    is continued only if its first session change is a K1 root
    (``SessionCapture.chain`` refuses a second root).
    """
    first = connection.execute(
        text(
            "SELECT 1 FROM control.recovery_worker_launches WHERE job_id=:id UNION "
            "SELECT 1 FROM control.recovery_relay_tombstones "
            "WHERE relay_kind='worker_stop' AND subject=:id"
        ),
        {"id": job_id},
    ).scalar_one_or_none()
    if first is not None:
        return None
    chain = store.session.chain(connection, "worker_jobs", job_id)
    if chain is None or chain.root.origin != "job_continued":
        return None
    return chain


def verify_continued_row(latest: JobChannelState, row: Row, task: Row) -> None:
    """Require the owning row to be exactly the latest published after-state.

    The only untracked transition is W6 (decision 9): ``run_prepared`` moves a
    ``starting`` job to ``running`` and updates ``updatedAt`` without a record.
    Projecting that step back must reproduce the published job digest. The
    session record, identities, holder and coordinator generation must be
    unchanged, and the task may only have advanced.
    """
    job, session = row["job"], row["session"]
    if _hash(job) != latest.jobSha256:
        projected = dict(job)
        projected.update(state="starting", updatedAt=session.get("issuedAt"))
        if not (
            latest.jobState == "starting"
            and job.get("state") == "running"
            and _hash(projected) == latest.jobSha256
        ):
            raise _conflict()
    if (
        str(row["job_id"]),
        str(row["task_id"]),
        job.get("attemptId"),
        str(row["result_id"]),
        session.get("sessionId"),
        job.get("generation"),
        session.get("generation"),
        str(row["holder"]),
        row["coordinator_generation"],
    ) != (
        latest.jobId,
        latest.taskId,
        latest.attemptId,
        latest.resultId,
        latest.sessionId,
        latest.generation,
        latest.generation,
        latest.holderId,
        latest.coordinatorGeneration,
    ):
        raise _conflict()
    if (
        _hash(session) != latest.sessionRecordSha256
        or row["session_active"] is not (latest.sessionState == "active")
        or task["revision"] < latest.taskRevision
        or (task["revision"] == latest.taskRevision and _hash(dict(task)) != latest.taskSha256)
    ):
        raise _conflict()


def verify_missed_interruption(latest: JobChannelState, row: Row, task: Row) -> None:
    """Require a lost row to be the published active channel plus only its revocation.

    Custody missed the interruption and a planned stop closed its gap. The record is
    not made up afterwards. Instead the known edits of the revocation are undone, and
    the result must be exactly the signed channel. Any other change denies.
    """
    job, session = dict(row["job"]), dict(row["session"])
    if (
        latest.sessionState != "active"
        or job.get("state") != "lost"
        or session.get("state") != "revoked"
        or session.pop("revokedAt", None) is None
        or row["session_active"]
        or task["revision"] <= latest.taskRevision
    ):
        raise _conflict()
    session["state"] = "active"
    job.update(state=latest.jobState, updatedAt=session.get("issuedAt"))
    active = {**row, "job": job, "session": session, "session_active": True}
    verify_continued_row(latest, active, task)


def continued_head(
    store: ControlStore, connection: Connection, chain: JobChain, job_id: UUID
) -> SessionRelay:
    """Return the published head relay of a fully published continued chain."""
    chain.require_published()
    relays = store.session.relays(connection, "worker_jobs", job_id)
    if not relays or relays[-1].terminal is None:
        raise ServiceFault("journal_capture_pending")
    head = relays[-1]
    if head.terminal is None or head.terminal.recordHash != chain.head_hash:
        raise ServiceFault("journal_capture_pending")
    if not isinstance(head.capsule.after, JobChannelState):
        raise _conflict()
    return head


def require_continued_job(
    store: ControlStore, connection: Connection, row: Row, task: Row
) -> JobChannelState:
    """Deny fresh use of a continued job until its whole chain is published and matches.

    This generalizes ``require_launch_publication`` to the job root: the
    returned channel, ``run_prepared``, ``context/guard/action`` and task reads
    need the K1 root and every later link published, and the current row must
    be the latest published after-state.
    """
    job_id = UUID(str(row["job_id"]))
    chain = continued_chain(store, connection, job_id)
    if chain is None:
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    head = continued_head(store, connection, chain, job_id)
    latest = head.capsule.after
    if not isinstance(latest, JobChannelState):
        raise _conflict()
    verify_continued_row(latest, row, task)
    return latest


# -- Owning transitions ----------------------------------------------------------------


@dataclass(frozen=True)
class ContinuedChange:
    """A continued-job change prepared or committed by its owner, named by its key.

    Owners return it from their first (lock-only) pass so the public method can
    run the mutation pass, and from the mutation pass so it can publish the
    change before acknowledgement.
    """

    key: UUID
    operation: JobOperation
    task_id: UUID | None = None


def begin_job_change(
    store: ControlStore,
    connection: Connection,
    chain: JobChain,
    operation: SessionOperation,
    row: Row,
    task: Row,
    capacity: CapacityFacts,
    *,
    head_operations: Sequence[str] | None = None,
    head_key: UUID | None = None,
) -> PreparedSession:
    """Bind a continued-job transition to the exact published head before owning SQL.

    The before-state is the current row, which must equal the latest published
    after-state (or its untracked W6 ``running`` projection). The plan names
    the K1 root and the head as its parent (``JobChain.link``). ``head_operations``
    restricts the head's operation and ``head_key`` names the exact head
    record, as W5 requires this channel's published interruption (I4). The only
    other head is the signed active channel whose interruption custody missed and
    whose gap a planned stop closed (``verify_missed_interruption``).
    Custody failure raises (ordinary rows), so the legacy row stays unchanged.
    """
    job_id = UUID(str(row["job_id"]))
    head = continued_head(store, connection, chain, job_id)
    missed = head_key is not None and head.capsule.plan.operation in _CHANNEL_STARTS
    if missed:
        head_operations = head_key = None
    if head_operations is not None and head.capsule.plan.operation not in head_operations:
        raise ServiceFault("journal_capture_pending")
    if head_key is not None and head.capsule.plan.changeId != str(head_key):
        # I4: the head must be the exact record of this channel's interruption.
        raise _conflict()
    head_root = head.capsule.plan.root
    if head_root is not None and head_root.state != "published":
        # An interruption that committed over an unpublished root (I3) keeps
        # its proof explicit but never authorizes a later transition.
        raise ServiceFault("journal_capture_pending")
    latest = head.capsule.after
    if not isinstance(latest, JobChannelState):
        raise _conflict()
    if missed:
        verify_missed_interruption(latest, row, task)
    else:
        verify_continued_row(latest, row, task)
    before = channel_state(row, task, capacity, job_evidence(connection, row["job"]))
    root, parent = chain.link()
    prepared = store.session.prepare(
        connection,
        operation,
        job_id,
        change_key(job_id, operation, before.generation, before.sessionId),
        before,
        root=root,
        parent_hash=parent,
    )
    if prepared is None:
        # A K1 root exists, so capture cannot be inactive: fail closed.
        raise ServiceFault("journal_profile_required")
    return prepared


def complete_job_change(
    store: ControlStore, connection: Connection, prepared: PreparedSession
) -> JobChannelState:
    """Record the committed after-state of a continued-job change in the same transaction.

    The after-state is read back from the rows the owner just wrote, so the
    relay describes exactly what commits. ``SessionCapture.save`` validates the
    closed transition (one hold released, revocation clock kept, and so on).
    """
    after = read_channel(connection, UUID(prepared.plan.subjectId))
    store.session.save(connection, prepared, after)
    return after


def bind_change_quota(connection: Connection, prepared: PreparedSession) -> None:
    """Bind the owning transaction's storage charge to the reserved session intent."""
    from mycelial.services.recovery_quota_accounting import bind_quota_owner

    if prepared.receipt is None:
        raise ServiceFault("journal_capture_pending")
    bind_quota_owner(
        connection, UUID(prepared.receipt.transactionId), prepared.receipt.bindingSha256
    )


# -- Checkpoints and continuation evidence ---------------------------------------------


def checkpoint_state(
    checkpoint: Row,
    generation: int,
    charged_bytes: int,
    *,
    state_bytes: int | None = None,
    provider_agent_id: str | None = None,
    handler_sha256: str | None = None,
) -> CheckpointState:
    """Type a saved checkpoint's metadata row; custody never holds its state bytes.

    ``state_bytes`` and ``provider_agent_id`` are the removal join facts of
    decision 40. The W2 producer always binds both; only the byte count of the
    state, never the state, enters the record. ``handler_sha256`` is the
    handler registration digest K1 requires (decision 53); the W2 producer
    always binds it.
    """
    record = checkpoint["record"]
    try:
        return CheckpointState(
            checkpointId=str(checkpoint["checkpoint_id"]),
            jobId=str(checkpoint["job_id"]),
            taskId=str(checkpoint["task_id"]),
            generation=generation,
            stateSha256=record["stateSha256"],
            inputSha256=checkpoint["input_sha256"],
            ledgerSha256=checkpoint["ledger_sha256"],
            profileSha256=checkpoint["profile_sha256"],
            actionReceiptRefsSha256=_hash(record["actionReceiptRefs"]),
            createdAt=record["createdAt"],
            deleteBy=_clock(checkpoint["delete_by"]),
            chargedBytes=charged_bytes,
            consumed=bool(checkpoint["consumed"]),
            stateBytes=state_bytes,
            providerAgentId=provider_agent_id,
            handlerSha256=handler_sha256,
        )
    except ValidationError, KeyError, TypeError, AttributeError:
        raise ServiceFault("checkpoint_evidence_conflict", 409) from None


def verify_saved_checkpoint(state: CheckpointState, checkpoint: Row) -> None:
    """Authenticate a W2 checkpoint row against its published creation state.

    Retention may only shorten ``delete_by``; payload removal leaves the
    metadata, which keeps authenticating (K5).
    """
    record = checkpoint["record"]
    content = checkpoint.get("content")
    if (
        str(checkpoint["checkpoint_id"]) != state.checkpointId
        or str(checkpoint["job_id"]) != state.jobId
        or str(checkpoint["task_id"]) != state.taskId
        or checkpoint["input_sha256"] != state.inputSha256
        or checkpoint["ledger_sha256"] != state.ledgerSha256
        or checkpoint["profile_sha256"] != state.profileSha256
        or record.get("checkpointId") != state.checkpointId
        or record.get("jobId") != state.jobId
        or record.get("stateSha256") != state.stateSha256
        or record.get("createdAt") != state.createdAt
        or _hash(record.get("actionReceiptRefs")) != state.actionReceiptRefsSha256
        or checkpoint["delete_by"] > datetime.fromisoformat(state.deleteBy)
        or (content is not None and hashlib.sha256(bytes(content)).hexdigest() != state.stateSha256)
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)


def saved_checkpoint(
    store: ControlStore, connection: Connection, checkpoint: Row
) -> tuple[str, CheckpointState]:
    """Return the published W2 creation hash and state of a continued job's checkpoint."""
    identifier = UUID(str(checkpoint["checkpoint_id"]))
    if store.session.pending(connection, "worker_checkpoints", identifier):
        raise ServiceFault("journal_capture_pending")
    relays = store.session.relays(connection, "worker_checkpoints", identifier)
    if not relays:
        raise ServiceFault("checkpoint_capture_required", 409)
    creation = relays[0]
    state = creation.capsule.after
    if (
        len(relays) != 1
        or creation.capsule.plan.operation != "checkpoint_saved"
        or not isinstance(state, CheckpointState)
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    if creation.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_saved_checkpoint(state, checkpoint)
    return creation.terminal.recordHash, state


@dataclass(frozen=True)
class PreviousStop:
    """The previous job's published stop that a continuation consumes (K2)."""

    record_hash: str
    generation: int


def continued_stop(
    store: ControlStore, connection: Connection, chain: JobChain, old: Row
) -> PreviousStop:
    """Require a continued previous job's published W3/W4/W5 stop with matching evidence."""
    job_id = UUID(str(old["job_id"]))
    head = continued_head(store, connection, chain, job_id)
    latest = head.capsule.after
    task = connection.execute(
        text("SELECT record FROM control.work_tasks WHERE task_id=:id"), {"id": old["task_id"]}
    ).scalar_one()
    if (
        head.capsule.plan.operation not in STOP_OPERATIONS
        or not isinstance(latest, JobChannelState)
        or latest.stopEvidence is None
        or latest.stopEvidence.generation != latest.generation
        or latest.holderId != str(old["holder"])
        or head.terminal is None
    ):
        raise ServiceFault("supervisor_stop_unknown", 409)
    verify_continued_row(latest, old, task)
    return PreviousStop(head.terminal.recordHash, latest.generation)


def _current_or_archived(connection: Connection, job_id: UUID) -> tuple[Row, Row, bool] | None:
    """Return a job row and its task view, or its continuation archive."""
    row = (
        connection.execute(
            text(
                "SELECT j.*,t.record AS task_record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.job_id=:id"
            ),
            {"id": job_id},
        )
        .mappings()
        .one_or_none()
    )
    if row is not None:
        return row, row["task_record"], False
    archived = (
        connection.execute(
            text(
                "SELECT h.job,h.session,t.record AS task_record FROM control.worker_history h "
                "JOIN control.work_tasks t USING(task_id) WHERE h.job_id=:id"
            ),
            {"id": job_id},
        )
        .mappings()
        .one_or_none()
    )
    if archived is None:
        return None
    return archived, archived["task_record"], True


def require_continued_stop(
    store: ControlStore, connection: Connection, job_id: UUID
) -> JobChannelState:
    """Authenticate one continued job's published W3/W4/W5 stop and its source row.

    The row may be current, or archived by a later continuation; an archive
    keeps the exact stopped job and revoked session records.
    """
    chain = continued_chain(store, connection, job_id)
    if chain is None:
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    head = continued_head(store, connection, chain, job_id)
    latest = head.capsule.after
    if head.capsule.plan.operation not in STOP_OPERATIONS or not isinstance(
        latest, JobChannelState
    ):
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    source = _current_or_archived(connection, job_id)
    if source is None:
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    row, task, archived = source
    if archived:
        if (
            _hash(row["job"]) != latest.jobSha256
            or _hash(row["session"]) != latest.sessionRecordSha256
        ):
            raise ServiceFault("worker_stop_evidence_conflict", 409)
    else:
        verify_continued_row(latest, row, task)
    return latest


def require_continued_stops(store: ControlStore, connection: Connection, limit: int) -> None:
    """Authenticate every continued job's stop before aggregate free capacity is reused.

    This covers every W3/W4/W5 change still awaiting its terminal (relays are
    immutable and a terminal is set once, so a published stop stays published)
    and every current stopped continued job, so capacity released by a stop
    without its published relay denies. Exceeding ``limit`` denies rather
    than checking a prefix.
    """
    if not store.session.active(connection):
        return
    jobs = (
        connection.execute(
            text("""
            SELECT c.subject FROM control.recovery_session_changes c
            WHERE c.family='worker_jobs' AND c.terminal_receipt IS NULL
                AND c.capsule->'plan'->>'operation'
                    IN ('job_finished','job_returned','job_stop_reconciled')
            UNION
            SELECT j.job_id FROM control.worker_jobs j
            WHERE j.job->>'state'='stopped'
                AND NOT EXISTS(SELECT 1 FROM control.recovery_worker_launches l
                    WHERE l.job_id=j.job_id)
                AND NOT EXISTS(SELECT 1 FROM control.recovery_relay_tombstones s
                    WHERE s.relay_kind='worker_stop' AND s.subject=j.job_id)
                AND EXISTS(SELECT 1 FROM control.recovery_session_changes c
                    WHERE c.family='worker_jobs' AND c.subject=j.job_id)
            ORDER BY 1 LIMIT :limit
        """),
            {"limit": limit + 1},
        )
        .scalars()
        .all()
    )
    if len(jobs) > limit:
        raise ServiceFault("journal_capacity_exceeded", 429)
    for job in jobs:
        require_continued_stop(store, connection, UUID(str(job)))


@dataclass(frozen=True)
class ContinuedJob:
    """First-pass marker: the job is continued, so its owner runs the session path.

    The marker carries no custody receipt. The mutation pass reserves the
    session intent under the owner's locks and re-derives every fact.
    """

    job_id: UUID


def committed_change(
    store: ControlStore, connection: Connection, job_id: UUID, key: UUID
) -> SessionRelay | None:
    """Return one committed (possibly still unpublished) change of a job by its key.

    An exact retry after the owning commit uses this to publish the original
    relay instead of repeating the mutation. ``None`` means no such change
    committed, so the retry does not match the original transition.
    """
    for relay in store.session.relays(connection, "worker_jobs", job_id):
        if relay.capsule.plan.changeId == str(key):
            return relay
    return None
