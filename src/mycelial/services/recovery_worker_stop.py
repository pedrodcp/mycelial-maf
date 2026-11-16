"""Retain genuine supervisor stopping before completion acknowledgement or capacity reuse.

A stop capsule is historical evidence, never permission to repeat a job or an
external effect. Output bytes and channel secrets stay outside independent custody.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.recovery_journal import (
    AppendReceipt,
    JournalClient,
    TransactionState,
    WorkerCapacity,
    WorkerStopIntent,
    WorkerStoppedCapsule,
    WorkerStopPlan,
    validate_worker_stop_parent,
    verify_append_receipt,
    worker_stop_entities,
    worker_stop_transaction_id,
)
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.recovery_worker_launch import launch_evidence
from mycelial.services.recovery_worker_session import verify_session_history
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.trusted_process import ProcessOutcome

MAX_STOPS = 4096
RELAY_BYTES = 24576


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _capacity(connection: Connection) -> WorkerCapacity:
    row = (
        connection.execute(text("SELECT * FROM control.work_capacity WHERE singleton"))
        .mappings()
        .one()
    )
    return WorkerCapacity(
        pending=row["pending"], running=row["running"], returnReserved=row["return_reserved"]
    )


@dataclass(frozen=True)
class StopProposal:
    """Keep one observed outcome and source CAS across the independent reservation."""

    profile: WorkCaptureProfile
    plan: WorkerStopPlan


@dataclass(frozen=True)
class PreparedStop:
    """Retain the exact independently durable stop intent."""

    proposal: StopProposal
    intent: AppendReceipt


def propose_stop(
    store: ControlStore,
    connection: Connection,
    row: Any,
    task: dict[str, Any],
    outcome: ProcessOutcome,
    schema: str,
    encoded: bytes | None,
    prepared: PreparedStop | None = None,
) -> StopProposal | None:
    """Observe original job/session metadata after genuine local supervisor stopping."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    profile = work_capture_profile(store, connection)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    head_hash, previous = verify_session_history(profile, connection, initial, initial_hash, row)
    if initial_hash is None or head_hash is None:
        raise ServiceFault("journal_capture_pending")
    if outcome.worker_instance is None or row["job"]["state"] not in {"starting", "running"}:
        raise ServiceFault("supervisor_stop_unknown")
    old = prepared.proposal.plan if prepared else None
    try:
        plan = WorkerStopPlan.model_validate(
            dict(
                providerAgentId=store.settings.instance_id,
                taskRef=initial.taskRef,
                jobId=initial.jobId,
                attemptId=initial.attemptId,
                resultId=initial.resultId,
                sessionId=row["session"]["sessionId"],
                generation=row["job"]["generation"],
                supervisorId=str(row["holder"]),
                coordinatorGeneration=row["coordinator_generation"],
                initialLaunchRecordHash=initial_hash,
                previousRecordHash=head_hash,
                beforeJobSha256=_hash(row["job"]),
                beforeSessionSha256=_hash(row["session"]),
                beforeTaskRevision=task["record"]["revision"],
                beforeTaskSha256=_hash(task["record"]),
                jobCreatedAt=row["job"]["createdAt"],
                sessionIssuedAt=row["session"]["issuedAt"],
                expiresAt=row["session"]["expiresAt"],
                observedAt=old.observedAt if old else datetime.now(UTC).isoformat(),
                stopEvidenceId=old.stopEvidenceId if old else str(uuid4()),
                workerInstanceId=outcome.worker_instance,
                executionState=outcome.execution,
                schemaState=schema,
                outputSha256=hashlib.sha256(encoded).hexdigest() if encoded is not None else None,
            )
        )
        validate_worker_stop_parent(plan, initial, previous, initial_hash, head_hash)
    except ValueError, TypeError:
        raise ServiceFault("worker_stop_evidence_conflict", 409) from None
    if prepared is not None and (profile.sha256 != prepared.proposal.profile.sha256 or plan != old):
        raise ServiceFault("worker_stop_plan_stale", 409)
    return StopProposal(profile, plan)


def reserve_stop(proposal: StopProposal) -> PreparedStop:
    """Obtain durable custody without holding the owning SQL transaction open."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        receipt = client.reserve_worker_stop(
            WorkerStopIntent(
                transactionId=worker_stop_transaction_id(profile.value.authorityRef, plan.jobId),
                bindingSha256=plan.transition_binding(),
                scopes=["accounting", "child", "session"],
                entities=worker_stop_entities(plan),
                stopping=plan,
            )
        )
    verify_append_receipt(profile.value, receipt)
    return PreparedStop(proposal, receipt)


def retain_stop(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedStop,
    task: dict[str, Any],
    before_capacity: WorkerCapacity,
) -> None:
    """Retain immutable stop evidence atomically with task outcome and queue release."""
    plan = prepared.proposal.plan
    if work_capture_profile(store, connection).sha256 != prepared.proposal.profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)
    if (
        connection.execute(text("SELECT count(*) FROM control.recovery_worker_stops")).scalar_one()
        >= MAX_STOPS
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    row = (
        connection.execute(
            text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": UUID(plan.jobId)}
        )
        .mappings()
        .one()
    )
    evidence = connection.execute(
        text("SELECT record FROM control.worker_evidence WHERE observation_id=:id"),
        {"id": UUID(plan.stopEvidenceId)},
    ).scalar_one()
    cap = WorkerStoppedCapsule(
        **plan.model_dump(),
        kind="worker_stopped",
        intentHash=prepared.intent.recordHash,
        stopEvidenceSha256=_hash(evidence),
        afterJobSha256=_hash(row["job"]),
        afterSessionSha256=_hash(row["session"]),
        afterTaskRevision=task["record"]["revision"],
        afterTaskSha256=_hash(task["record"]),
        beforeCapacity=before_capacity,
        afterCapacity=_capacity(connection),
        stopRecordedAt=evidence["observedAt"],
    )
    charge(connection, RELAY_BYTES, 0)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_stops "
            "(job_id,task_id,transaction_id,capsule,intent_receipt) "
            "VALUES(:job,:task,:tx,CAST(:cap AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "job": UUID(plan.jobId),
            "task": UUID(plan.taskRef.taskId),
            "tx": UUID(prepared.intent.transactionId),
            "cap": cap.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


@dataclass(frozen=True)
class _Relay:
    cap: WorkerStoppedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _relay(connection: Connection, job: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text("SELECT * FROM control.recovery_worker_stops WHERE job_id=:id"), {"id": job}
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        cap = WorkerStoppedCapsule.model_validate(row["capsule"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        if (
            cap.jobId != str(job)
            or cap.taskRef.taskId != str(row["task_id"])
            or intent.transactionId != str(row["transaction_id"])
        ):
            raise ValueError("invalid_worker_stop_key")
        return _Relay(
            cap,
            intent,
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"]
            else None,
        )
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(profile: WorkCaptureProfile, relay: _Relay, *, pending: bool = False) -> None:
    cap, intent = relay.cap, relay.intent
    try:
        WorkerStopIntent(
            transactionId=intent.transactionId,
            bindingSha256=intent.bindingSha256,
            scopes=["accounting", "child", "session"],
            entities=worker_stop_entities(cap.plan()),
            stopping=cap.plan(),
        )
        TransactionState(
            state="committed" if relay.terminal else "pending",
            intentReceipt=intent,
            terminalReceipt=relay.terminal,
        )
        if (
            cap.intentHash != intent.recordHash
            or intent.transactionId
            != worker_stop_transaction_id(profile.value.authorityRef, cap.jobId)
        ):
            raise ValueError("invalid_worker_stop_intent")
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def _source(
    store: ControlStore, profile: WorkCaptureProfile, connection: Connection, relay: _Relay
) -> None:
    cap = relay.cap
    row = (
        connection.execute(
            text(
                "SELECT j.*, t.record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.job_id=:id"
            ),
            {"id": UUID(cap.jobId)},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    if initial_hash is None:
        raise ServiceFault("journal_capture_pending")
    head, previous = verify_session_history(profile, connection, initial, initial_hash, row)
    try:
        validate_worker_stop_parent(cap.plan(), initial, previous, initial_hash, head or "")
    except ValueError:
        raise ServiceFault("worker_stop_evidence_conflict", 409) from None
    evidence = connection.execute(
        text("SELECT record FROM control.worker_evidence WHERE observation_id=:id"),
        {"id": UUID(cap.stopEvidenceId)},
    ).scalar_one_or_none()
    if not isinstance(evidence, dict):
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    if (
        row["session_active"]
        or row["job"]["state"] != "stopped"
        or _hash(row["job"]) != cap.afterJobSha256
        or _hash(row["session"]) != cap.afterSessionSha256
        or _hash(evidence) != cap.stopEvidenceSha256
        or evidence["observedAt"] != cap.stopRecordedAt
        or evidence["generation"] != cap.generation
        or evidence["supervisorId"] != cap.supervisorId
        or evidence["jobId"] != cap.jobId
        or (
            evidence.get("workerInstanceId") != cap.workerInstanceId
            if cap.executionState != "not_started"
            else evidence.get("launchClosed") is not True
        )
        or evidence["state"]
        != ("never_started" if cap.executionState == "not_started" else "stopped")
        or row["job"].get("supervisorEvidenceRef")
        != {"ownerAgentId": cap.providerAgentId, "artifactId": cap.stopEvidenceId}
        or row["record"]["revision"] < cap.afterTaskRevision
        or (
            row["record"]["revision"] == cap.afterTaskRevision
            and _hash(row["record"]) != cap.afterTaskSha256
        )
    ):
        raise ServiceFault("worker_stop_evidence_conflict", 409)


def require_stop_publication(store: ControlStore, connection: Connection, job: UUID) -> None:
    """Block completion acknowledgement and released capacity use until exact custody."""
    if not require_work_profile(store, connection):
        return
    relay = _relay(connection, job)
    if relay is None:
        raise ServiceFault("worker_stop_capture_required", 409)
    profile = work_capture_profile(store, connection)
    _verify(profile, relay)
    _source(store, profile, connection, relay)


def require_capacity_publication(store: ControlStore, connection: Connection) -> None:
    """Authenticate every captured stopped job before aggregate free capacity is reused."""
    if not require_work_profile(store, connection):
        return
    jobs = (
        connection.execute(
            text(
                "SELECT job_id FROM control.recovery_worker_stops UNION "
                "SELECT j.job_id FROM control.worker_jobs j "
                "JOIN control.recovery_worker_launches l USING(task_id) "
                "WHERE j.job->>'state'='stopped' ORDER BY job_id LIMIT :limit"
            ),
            {"limit": MAX_STOPS + 1},
        )
        .scalars()
        .all()
    )
    if len(jobs) > MAX_STOPS:
        raise ServiceFault("journal_capacity_exceeded", 429)
    for job in jobs:
        require_stop_publication(store, connection, job)


def publish_stop(store: ControlStore, job: UUID) -> None:
    """Publish only original historical evidence; never create output, a process or refund."""
    with store.pools.ordinary.begin() as connection:
        profile = work_capture_profile(store, connection)
        relay = _relay(connection, job)
        if relay is None:
            return
        _verify(profile, relay, pending=True)
        _source(store, profile, connection, relay)
    if relay.terminal is not None:
        return
    with JournalClient(profile.path) as client:
        receipt = client.commit_intent(relay.intent, relay.cap)
    with store.pools.ordinary.begin() as connection:
        if work_capture_profile(store, connection).sha256 != profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        connection.execute(
            text(
                "UPDATE control.recovery_worker_stops "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE job_id=:job AND terminal_receipt IS NULL"
            ),
            {"job": job, "receipt": receipt.model_dump_json()},
        )
        require_stop_publication(store, connection, job)


def publish_pending_stop(store: ControlStore) -> None:
    """Retry one pending original stop after mandatory interruption handling."""
    with store.pools.ordinary.begin() as connection:
        job = connection.execute(
            text(
                "SELECT job_id FROM control.recovery_worker_stops "
                "WHERE terminal_receipt IS NULL ORDER BY job_id LIMIT 1"
            )
        ).scalar_one_or_none()
    if job is not None:
        publish_stop(store, job)
