"""Retain genuine supervisor stopping before completion acknowledgement or capacity reuse.

A stop capsule is historical evidence, never permission to repeat a job or an
external effect. Output bytes and channel secrets stay outside independent custody.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.recovery_journal import (
    AppendReceipt,
    JournalClient,
    TransactionState,
    WorkerCapacity,
    WorkerReconcileStopIntent,
    WorkerReconcileStopPlan,
    WorkerReturnedCapsule,
    WorkerReturnIntent,
    WorkerReturnPlan,
    WorkerStopIntent,
    WorkerStoppedCapsule,
    WorkerStoppedCapsules,
    WorkerStopPlan,
    WorkerStopReconciledCapsule,
    validate_worker_stop_parent,
    verify_append_receipt,
    worker_stop_entities,
    worker_stop_transaction_id,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.recovery_session_change_types import JobChannelState
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.recovery_worker_launch import launch_evidence
from mycelial.services.recovery_worker_session import MIN_RECLAIM_RELAYS, verify_session_history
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


def propose_return(
    store: ControlStore,
    connection: Connection,
    row: Any,
    task: dict[str, Any],
    request: dict[str, Any],
    outcome: ProcessOutcome,
    prepared: PreparedStop | None = None,
) -> StopProposal | None:
    """Pin the same accepted request before returning its still-held pending place."""
    if prepared is not None and not isinstance(prepared.proposal.plan, WorkerReturnPlan):
        raise ServiceFault("worker_stop_plan_stale", 409)
    proposal = propose_stop(store, connection, row, task, outcome, "absent", None)
    if proposal is None:
        return None
    if (
        request["reserved"]
        or request["decision"].get("decision") != "accepted"
        or request["decision"].get("taskRef") != task["record"]["taskRef"]
        or str(request["request_id"]) != row["job"]["context"]["requestId"]
        or request["requester_id"] != task["requester_id"]
    ):
        raise ServiceFault("worker_return_evidence_conflict", 409)
    facts = proposal.plan.model_dump()
    if prepared is not None:
        # Reuse the first observed clock/identity only. Every source/request fact
        # below must still equal the independently reserved original proposal.
        facts.update(
            observedAt=prepared.proposal.plan.observedAt,
            stopEvidenceId=prepared.proposal.plan.stopEvidenceId,
        )
    plan = WorkerReturnPlan.model_validate(
        dict(
            **facts,
            requesterAgentId=str(request["requester_id"]),
            requestId=str(request["request_id"]),
            taskCompleteBy=task["record"]["acceptedTerms"]["completeBy"],
            acceptedDecisionSha256=_hash(request["decision"]),
            beforeRequestReservationHeld=False,
        )
    )
    if prepared is not None and (
        proposal.profile.sha256 != prepared.proposal.profile.sha256
        or plan != prepared.proposal.plan
    ):
        raise ServiceFault("worker_stop_plan_stale", 409)
    return StopProposal(proposal.profile, plan)


def propose_reconciled_stop(
    store: ControlStore,
    connection: Connection,
    row: Any,
    task: dict[str, Any],
    request: dict[str, Any],
    outcome: ProcessOutcome,
    supervisor: UUID,
    coordinator_generation: int,
    prepared: PreparedStop | None = None,
) -> StopProposal | None:
    """Pin an actual lost-job stop without pretending its revoked channel is active."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    if prepared is not None and not isinstance(prepared.proposal.plan, WorkerReconcileStopPlan):
        raise ServiceFault("worker_stop_plan_stale", 409)
    profile = work_capture_profile(store, connection)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    head, previous = verify_session_history(profile, connection, initial, initial_hash, row)
    if initial_hash is None or head is None:
        raise ServiceFault("journal_capture_pending")
    if (
        outcome.execution not in {"stopped", "not_started"}
        or not outcome.worker_instance
        or row["job"]["state"] != "lost"
        or row["session_active"]
        or row["session"]["state"] != "revoked"
        or request["reserved"]
        or request["decision"].get("decision") != "accepted"
        or request["decision"].get("taskRef") != task["record"]["taskRef"]
        or str(request["request_id"]) != row["job"]["context"]["requestId"]
        or request["requester_id"] != task["requester_id"]
    ):
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
    # Ticket 47 I4: bind the published interruption that revoked this channel.
    interrupt = published_interrupt(store, connection, row)
    # The source really is revoked. Only this separate parent digest projects
    # the original active session; beforeSessionSha256 retains the actual source CAS.
    active = dict(row["session"])
    active["state"] = "active"
    active.pop("revokedAt", None)
    old = prepared.proposal.plan if prepared else None
    try:
        plan = WorkerReconcileStopPlan(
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
            previousRecordHash=head,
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
            executionState="not_started" if outcome.execution == "not_started" else "stopped",
            schemaState="absent",
            outputSha256=None,
            requesterAgentId=str(request["requester_id"]),
            requestId=str(request["request_id"]),
            taskCompleteBy=task["record"]["acceptedTerms"]["completeBy"],
            acceptedDecisionSha256=_hash(request["decision"]),
            beforeJobState="lost",
            beforeSessionState="revoked",
            beforeSessionRevokedAt=row["session"]["revokedAt"],
            activeSessionSha256=_hash(active),
            reconcilingSupervisorId=old.reconcilingSupervisorId
            if isinstance(old, WorkerReconcileStopPlan)
            else str(supervisor),
            reconcilingCoordinatorGeneration=old.reconcilingCoordinatorGeneration
            if isinstance(old, WorkerReconcileStopPlan)
            else coordinator_generation,
            recoveryDecisionId=old.recoveryDecisionId
            if isinstance(old, WorkerReconcileStopPlan)
            else str(uuid4()),
            interruptRecordHash=interrupt,
        )
        validate_worker_stop_parent(plan, initial, previous, initial_hash, head)
    except ValueError, KeyError:
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409) from None
    if prepared is not None and (
        profile.sha256 != prepared.proposal.profile.sha256 or plan != prepared.proposal.plan
    ):
        raise ServiceFault("worker_stop_plan_stale", 409)
    return StopProposal(profile, plan)


def published_interrupt(store: ControlStore, connection: Connection, row: Any) -> str | None:
    """Return the published I1/I2 record that revoked a lost first job's channel (I4).

    A pending or gapped session change of the job denies with
    ``journal_capture_pending`` and keeps every hold (decision 6). An
    interruption whose job root was itself unpublished or uncaptured when it
    committed (I3) never authorizes a reconciled stop. ``None`` means the job
    was interrupted before session capture existed (ticket 31 behaviour).
    """
    from mycelial.services.recovery_worker_interruption import interrupt_key

    job = UUID(str(row["job_id"]))
    if store.session.pending(connection, "worker_jobs", job):
        raise ServiceFault("journal_capture_pending")
    key = interrupt_key(job, row["job"]["generation"], row["session"]["sessionId"])
    relay = store.session.relay(connection, key)
    relays = store.session.relays(connection, "worker_jobs", job)
    if relay is None:
        if any(item.capsule.plan.operation == "job_interrupted" for item in relays):
            # An interruption of another channel generation never matches.
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        return None
    after = relay.capsule.after
    root = relay.capsule.plan.root
    if (
        relay.capsule.plan.operation != "job_interrupted"
        or relay.capsule.plan.subjectId != str(job)
        or not relays
        or relays[-1].capsule.plan.changeId != str(key)
    ):
        # A lost channel is interrupted once and never changes before its stop.
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
    if root is None or root.state != "published" or relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    if (
        not isinstance(after, JobChannelState)
        or after.jobId != str(job)
        or after.jobState != "lost"
        or after.sessionState != "revoked"
        or after.generation != row["job"]["generation"]
        or after.sessionId != row["session"]["sessionId"]
        or after.revokedAt != row["session"].get("revokedAt")
        or after.jobSha256 != _hash(row["job"])
        or after.sessionRecordSha256 != _hash(row["session"])
    ):
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
    return relay.terminal.recordHash


def _bound_interrupt(
    store: ControlStore, connection: Connection, cap: WorkerStopReconciledCapsule
) -> None:
    """Authenticate the interruption a reconciled stop names, after the stop committed."""
    if cap.interruptRecordHash is None:
        return
    relays = store.session.relays(connection, "worker_jobs", UUID(cap.jobId))
    if not any(
        item.capsule.plan.operation == "job_interrupted"
        and item.terminal is not None
        and item.terminal.recordHash == cap.interruptRecordHash
        and isinstance(item.capsule.after, JobChannelState)
        and item.capsule.after.generation == cap.generation
        and item.capsule.after.sessionId == cap.sessionId
        and item.capsule.after.revokedAt == cap.beforeSessionRevokedAt
        for item in relays
    ):
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)


def reserve_stop(proposal: StopProposal) -> PreparedStop:
    """Obtain durable custody without holding the owning SQL transaction open."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        if isinstance(plan, WorkerReconcileStopPlan):
            retained = client.reserve_worker_reconcile_stop(
                WorkerReconcileStopIntent(
                    transactionId=worker_stop_transaction_id(
                        profile.value.authorityRef, plan.jobId
                    ),
                    bindingSha256=plan.transition_binding(),
                    scopes=["accounting", "child", "session"],
                    entities=worker_stop_entities(plan),
                    stopping=plan,
                )
            )
            verify_append_receipt(profile.value, retained.intentReceipt)
            return PreparedStop(
                StopProposal(profile, retained.reconciliation), retained.intentReceipt
            )
        elif isinstance(plan, WorkerReturnPlan):
            receipt = client.reserve_worker_return(
                WorkerReturnIntent(
                    transactionId=worker_stop_transaction_id(
                        profile.value.authorityRef, plan.jobId
                    ),
                    bindingSha256=plan.transition_binding(),
                    scopes=["accounting", "child", "session"],
                    entities=worker_stop_entities(plan),
                    stopping=plan,
                )
            )
        else:
            receipt = client.reserve_worker_stop(
                WorkerStopIntent(
                    transactionId=worker_stop_transaction_id(
                        profile.value.authorityRef, plan.jobId
                    ),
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
    returned_pending: bool | None = None,
    recovery_decision: dict[str, Any] | None = None,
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
    facts = dict(
        **plan.model_dump(),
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
    if isinstance(plan, WorkerReconcileStopPlan):
        if recovery_decision is None or returned_pending is None:
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        reconciled = WorkerStopReconciledCapsule.model_validate(
            dict(
                **facts,
                kind="worker_stop_reconciled",
                returnPending=returned_pending,
                recoveryDecisionSha256=_hash(recovery_decision),
            )
        )
        _return_source(connection, reconciled, task["record"])
        _reconciliation_source(connection, reconciled, task["record"])
        cap: WorkerStoppedCapsules = reconciled
    elif isinstance(plan, WorkerReturnPlan):
        if returned_pending is None or returned_pending != (task["record"]["lifecycle"] == "open"):
            raise ServiceFault("worker_return_evidence_conflict", 409)
        returned_cap = WorkerReturnedCapsule.model_validate(
            dict(**facts, kind="worker_returned", returnPending=returned_pending)
        )
        _return_source(connection, returned_cap, task["record"])
        cap = returned_cap
    else:
        if returned_pending is not None:
            raise ServiceFault("worker_return_evidence_conflict", 409)
        cap = WorkerStoppedCapsule.model_validate(dict(**facts, kind="worker_stopped"))
    # Actual stopping must retain its relay after optional result capture uses
    # ordinary headroom. Use the existing finite safety reserve for this control.
    bind_quota_owner(connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256)
    charge(connection, RELAY_BYTES, 0, safety=True, admission=False)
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
    cap: WorkerStoppedCapsules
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
        capsule_type = (
            WorkerStopReconciledCapsule
            if row["capsule"].get("kind") == "worker_stop_reconciled"
            else WorkerReturnedCapsule
            if row["capsule"].get("kind") == "worker_returned"
            else WorkerStoppedCapsule
        )
        cap = capsule_type.model_validate(row["capsule"])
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
        plan = cap.plan()
        if isinstance(plan, WorkerReconcileStopPlan):
            WorkerReconcileStopIntent(
                transactionId=intent.transactionId,
                bindingSha256=intent.bindingSha256,
                scopes=["accounting", "child", "session"],
                entities=worker_stop_entities(plan),
                stopping=plan,
            )
        elif isinstance(plan, WorkerReturnPlan):
            WorkerReturnIntent(
                transactionId=intent.transactionId,
                bindingSha256=intent.bindingSha256,
                scopes=["accounting", "child", "session"],
                entities=worker_stop_entities(plan),
                stopping=plan,
            )
        else:
            WorkerStopIntent(
                transactionId=intent.transactionId,
                bindingSha256=intent.bindingSha256,
                scopes=["accounting", "child", "session"],
                entities=worker_stop_entities(plan),
                stopping=plan,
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


def _return_source(
    connection: Connection,
    cap: WorkerReturnedCapsule | WorkerStopReconciledCapsule,
    task: dict[str, Any],
    *,
    archived: bool = False,
) -> None:
    """Verify the original request and one-way pending reservation through later expiry.

    ``archived`` names a job that a checkpoint continuation (K1) replaced: the
    continuation consumed the returned pending place, so an open task without a
    reservation is then expected rather than a conflict.
    """
    request = (
        connection.execute(
            text(
                "SELECT task_id,decision,reserved FROM control.work_requests "
                "WHERE requester_id=:sender AND request_id=:request"
            ),
            {"sender": UUID(cap.requesterAgentId), "request": UUID(cap.requestId)},
        )
        .mappings()
        .one_or_none()
    )
    if (
        request is None
        or str(request["task_id"]) != cap.taskRef.taskId
        or _hash(request["decision"]) != cap.acceptedDecisionSha256
        or task["acceptedTerms"]["completeBy"] != cap.taskCompleteBy
        or (
            task["revision"] == cap.afterTaskRevision
            and request["reserved"] is not cap.returnPending
        )
        or (request["reserved"] and not cap.returnPending)
        or (
            cap.returnPending
            and not request["reserved"]
            and task["lifecycle"] == "open"
            and not archived
        )
    ):
        raise ServiceFault("worker_return_evidence_conflict", 409)


def _reconciliation_source(
    connection: Connection, cap: WorkerStopReconciledCapsule, task: dict[str, Any]
) -> None:
    """Authenticate the original conservative decision and conditional pending transfer."""
    decision = connection.execute(
        text("SELECT record FROM control.recovery_decisions WHERE decision_id=:id"),
        {"id": UUID(cap.recoveryDecisionId)},
    ).scalar_one_or_none()
    if (
        not isinstance(decision, dict)
        or _hash(decision) != cap.recoveryDecisionSha256
        or decision["taskRef"] != cap.taskRef.model_dump()
        or decision["originalCompleteBy"] != cap.taskCompleteBy
        or (decision["mode"], decision["reason"], decision["safetyBasis"])
        != ("wait_for_evidence", "checkpoint_required", "unknown")
        or (
            task["revision"] == cap.afterTaskRevision
            and cap.returnPending
            != (task["lifecycle"] == "open" and task["cancellation"]["state"] == "none")
        )
    ):
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)


def archived_job(connection: Connection, job: UUID) -> dict[str, Any] | None:
    """Read a stopped job that a checkpoint continuation archived and replaced.

    Schema 80 lets ``worker_jobs`` replace a job identity only after an
    identical ``stopped``/``revoked`` archive in ``worker_history``. The archive
    keeps the job and session records; the closed channel is inactive.
    """
    row = (
        connection.execute(
            text(
                "SELECT h.job_id,h.task_id,h.job,h.session,t.record "
                "FROM control.worker_history h JOIN control.work_tasks t USING(task_id) "
                "WHERE h.job_id=:id AND NOT EXISTS("
                "SELECT 1 FROM control.worker_jobs j WHERE j.job_id=h.job_id)"
            ),
            {"id": job},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    archived = dict(row)
    if archived["job"].get("state") != "stopped" or archived["session"].get("state") != "revoked":
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    archived["session_active"] = False
    return archived


def _source(
    store: ControlStore, profile: WorkCaptureProfile, connection: Connection, relay: _Relay
) -> None:
    cap = relay.cap
    row: Any = (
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
    archived = row is None
    if archived:
        row = archived_job(connection, UUID(cap.jobId))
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
    if isinstance(cap, WorkerReturnedCapsule | WorkerStopReconciledCapsule):
        _return_source(connection, cap, row["record"], archived=archived)
    if isinstance(cap, WorkerStopReconciledCapsule):
        _reconciliation_source(connection, cap, row["record"])
        if row["session"].get("revokedAt") != cap.beforeSessionRevokedAt:
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        _bound_interrupt(store, connection, cap)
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


@dataclass(frozen=True)
class FinishedJob:
    """Hold the signed end of a job whose other relays a reclaim may delete."""

    terminal: AppendReceipt
    kind: str
    worker_instance_sha256: str
    execution: str


def finished_job(store: ControlStore, connection: Connection, job: UUID) -> FinishedJob | None:
    """Return the marker of a finished job, or None while its stop relay is here.

    The marker (ticket 62) replaces the launch, each channel generation, the
    stop and each removed checkpoint of a first job. The job row must still be
    the exact stopped row that the signed stop recorded.
    """
    profile = work_capture_profile(store, connection).value
    marker = retained_head(
        connection,
        "worker_stop",
        job,
        profile,
        lambda key: worker_stop_transaction_id(profile.authorityRef, str(key)),
    )
    if marker is None:
        return None
    row = (
        connection.execute(
            text(
                "SELECT j.job,j.session,j.session_active,t.record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.job_id=:id"
            ),
            {"id": job},
        )
        .mappings()
        .one_or_none()
    )
    facts = marker.facts or {}
    if (
        row is None
        or row["session_active"]
        or row["job"]["state"] != "stopped"
        or _hash(row["job"]) != facts.get("jobSha256")
        or _hash(row["session"]) != facts.get("sessionSha256")
        or row["record"]["lifecycle"] == "open"
        or row["record"]["revision"] < facts["taskRevision"]
    ):
        raise ServiceFault("worker_stop_evidence_conflict", 409)
    return FinishedJob(
        marker.terminal, facts["kind"], facts["workerInstanceSha256"], facts["executionState"]
    )


def authenticate_reconciled_stop(
    store: ControlStore, connection: Connection, job: UUID, outcome: ProcessOutcome
) -> None:
    """Authenticate an exact retry; the caller must publish before acknowledging it."""
    relay = _relay(connection, job)
    if relay is None:
        finished = finished_job(store, connection, job)
        if finished is not None and (
            finished.kind,
            finished.worker_instance_sha256,
            finished.execution,
        ) == (
            "worker_stop_reconciled",
            hashlib.sha256((outcome.worker_instance or "").encode()).hexdigest(),
            outcome.execution,
        ):
            return
    if (
        relay is None
        or not isinstance(relay.cap, WorkerStopReconciledCapsule)
        or relay.cap.workerInstanceId != outcome.worker_instance
        or relay.cap.executionState != outcome.execution
    ):
        raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
    profile = work_capture_profile(store, connection)
    _verify(profile, relay, pending=True)
    _source(store, profile, connection, relay)


def require_stop_publication(store: ControlStore, connection: Connection, job: UUID) -> None:
    """Block completion acknowledgement and released capacity use until exact custody."""
    if not require_work_profile(store, connection):
        return
    relay = _relay(connection, job)
    if relay is None:
        if finished_job(store, connection, job) is not None:
            return
        raise ServiceFault("worker_stop_capture_required", 409)
    profile = work_capture_profile(store, connection)
    _verify(profile, relay)
    _source(store, profile, connection, relay)


def stop_record_hash(store: ControlStore, connection: Connection, job: UUID) -> str:
    """Return the published ticket 31 stop terminal of a first job (K2's previous stop)."""
    require_stop_publication(store, connection, job)
    relay = _relay(connection, job)
    if relay is None:
        finished = finished_job(store, connection, job)
        if finished is not None:
            return finished.terminal.recordHash
    if relay is None or relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    return relay.terminal.recordHash


def require_capacity_publication(store: ControlStore, connection: Connection) -> None:
    """Authenticate every captured stopped job before aggregate free capacity is reused.

    First jobs are joined to their own ticket 31 launch by ``job_id``: a task's
    launch relay names its first job only, and a continued job (K1) of the same
    task releases capacity through its own W3/W4/W5 session change instead.
    """
    if not require_work_profile(store, connection):
        return
    jobs = (
        connection.execute(
            text(
                "SELECT job_id FROM control.recovery_worker_stops UNION "
                "SELECT j.job_id FROM control.worker_jobs j "
                "JOIN control.recovery_worker_launches l ON l.job_id=j.job_id "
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
    from mycelial.services.recovery_continued_jobs import require_continued_stops

    require_continued_stops(store, connection, MAX_STOPS)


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
    publish_storage_quota(store, UUID(relay.intent.transactionId))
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


class WorkerStopRelays:
    """Replace the stop of each finished job with one marker (ticket 62)."""

    kind: RelayKind = "worker_stop"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return the stops of finished jobs whose other relays are all published.

        The task is closed, so it can't continue or return the job, and each
        saved checkpoint has its published removal. ``after`` is a position in a
        fixed order. A page below ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if self._store.settings.kind != "agent" or not require_work_profile(
            self._store, connection
        ):
            return RelayPage(Path(), (), None)
        profile = work_capture_profile(self._store, connection)
        jobs = (
            connection.execute(
                text("""
                    SELECT c.job_id FROM control.recovery_worker_stops c
                        JOIN control.worker_jobs j USING(job_id)
                        JOIN control.work_tasks t ON t.task_id=j.task_id
                        JOIN control.recovery_worker_launches l ON l.job_id=c.job_id
                    WHERE c.terminal_receipt IS NOT NULL AND l.terminal_receipt IS NOT NULL
                        AND NOT j.session_active AND j.job->>'state'='stopped'
                        AND j.session->>'state'='revoked'
                        AND t.record->>'lifecycle' IN
                            ('completed','failed','cancelled','expired')
                        AND NOT EXISTS(SELECT FROM control.work_requests r
                            WHERE r.task_id=c.task_id AND r.reserved)
                        AND NOT EXISTS(SELECT FROM control.recovery_worker_sessions p
                            WHERE p.job_id=c.job_id AND p.terminal_receipt IS NULL)
                        AND NOT EXISTS(SELECT FROM control.recovery_session_changes p
                            WHERE p.family='worker_jobs' AND p.subject=c.job_id
                                AND p.terminal_receipt IS NULL)
                        AND NOT EXISTS(SELECT FROM control.recovery_session_gaps g
                            WHERE g.family='worker_jobs' AND g.subject=c.job_id)
                        AND NOT EXISTS(SELECT FROM control.recovery_worker_checkpoints k
                            WHERE k.job_id=c.job_id AND NOT EXISTS(
                                SELECT FROM control.recovery_worker_checkpoint_removals m
                                WHERE m.checkpoint_id=k.checkpoint_id))
                    ORDER BY c.job_id OFFSET :after LIMIT :limit
                """),
                {"after": after, "limit": limit},
            )
            .scalars()
            .all()
        )
        if len(jobs) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, job in enumerate(jobs, start=after + 1):
            relay = _relay(connection, job)
            if relay is None or relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay)
            # The marker replaces every check of this source, so run them once more.
            _source(self._store, profile, connection, relay)
            candidates.append(
                RelayCandidate(
                    job,
                    place,
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                    seals=True,
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(jobs) == limit else None
        )
