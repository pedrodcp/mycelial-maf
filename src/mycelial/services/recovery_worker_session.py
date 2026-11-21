"""Capture exact supervisor channel replacement without reissuing a spent credential.

Every retained generation is authenticated before fresh channel use. Historical
publication can describe a replacement after source loss/revocation, but never
recreates its token, launches work or releases an uncertain capacity hold.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import (
    AppendReceipt,
    EntityRef,
    JournalClient,
    ReservedWorkerSessionReplacement,
    TransactionState,
    WorkerLaunchClaimedCapsule,
    WorkerSessionReplacedCapsule,
    WorkerSessionReplacementIntent,
    WorkerSessionReplacementPlan,
    validate_worker_session_parent,
    verify_append_receipt,
    worker_session_transaction_id,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_work import WorkCaptureProfile, work_capture_profile
from mycelial.services.recovery_worker_launch import launch_evidence, launch_record_hashes
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_REPLACEMENTS = 4096
RELAY_BYTES = 24576


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class ReplacementProposal:
    """Carry exact source CAS and first next public identity to independent custody."""

    profile: WorkCaptureProfile
    plan: WorkerSessionReplacementPlan


@dataclass(frozen=True)
class PreparedReplacement:
    """Hold one independently durable reservation without any channel secret."""

    proposal: ReplacementProposal
    intent: AppendReceipt


@dataclass(frozen=True)
class _Relay:
    capsule: WorkerSessionReplacedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _records(connection: Connection, job: UUID) -> list[_Relay]:
    rows = (
        connection.execute(
            text(
                "SELECT * FROM control.recovery_worker_sessions WHERE job_id=:job "
                "ORDER BY before_generation LIMIT :limit"
            ),
            {"job": job, "limit": MAX_REPLACEMENTS + 1},
        )
        .mappings()
        .all()
    )
    if len(rows) > MAX_REPLACEMENTS:
        raise ServiceFault("journal_capacity_exceeded", 429)
    result = []
    try:
        for row in rows:
            cap = WorkerSessionReplacedCapsule.model_validate(row["capsule"])
            intent = AppendReceipt.model_validate(row["intent_receipt"])
            if (
                cap.jobId != str(job)
                or cap.taskRef.taskId != str(row["task_id"])
                or cap.nextSessionId != str(row["next_session_id"])
                or cap.beforeGeneration != row["before_generation"]
                or intent.transactionId != str(row["transaction_id"])
            ):
                raise ValueError("invalid_worker_session_key")
            result.append(
                _Relay(
                    cap,
                    intent,
                    AppendReceipt.model_validate(row["terminal_receipt"])
                    if row["terminal_receipt"] is not None
                    else None,
                )
            )
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    return result


def _verify(profile: WorkCaptureProfile, relay: _Relay, *, pending: bool = False) -> None:
    try:
        ReservedWorkerSessionReplacement(
            intentReceipt=relay.intent, replacement=relay.capsule.plan()
        )
        TransactionState(
            state="committed" if relay.terminal else "pending",
            intentReceipt=relay.intent,
            terminalReceipt=relay.terminal,
        )
        if relay.capsule.intentHash != relay.intent.recordHash:
            raise ValueError("invalid_worker_session_intent")
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, relay.intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def verify_session_history(
    profile: WorkCaptureProfile,
    connection: Connection,
    initial: WorkerLaunchClaimedCapsule,
    initial_hash: str | None,
    row: Any,
    *,
    pending: WorkerSessionReplacedCapsule | None = None,
) -> tuple[str | None, WorkerSessionReplacedCapsule | None]:
    """Authenticate the whole bounded chain and current source, including old pending history.

    Only historical publication may supply its exact pending capsule. That path
    reports an already committed source mutation and does not return a credential.
    """
    records = _records(connection, UUID(initial.jobId))
    head_hash, previous = initial_hash, None
    try:
        for relay in records:
            cap = relay.capsule
            _verify(profile, relay, pending=pending == cap)
            if initial_hash is None or head_hash is None:
                raise ValueError("missing_worker_session_parent")
            validate_worker_session_parent(cap.plan(), initial, previous, initial_hash, head_hash)
            head_hash = relay.terminal.recordHash if relay.terminal is not None else None
            previous = cap
        expected_generation = previous.afterGeneration if previous is not None else 1
        expected_session = previous.nextSessionId if previous is not None else initial.sessionId
        if (
            row["job"]["generation"] != expected_generation
            or row["session"]["generation"] != expected_generation
            or row["session"]["sessionId"] != expected_session
            or row["session"]["issuedAt"]
            != (previous.replacedAt if previous is not None else initial.createdAt)
            or row["session"]["state"] not in {"active", "revoked"}
            or row["session_active"] is not (row["session"]["state"] == "active")
            or launch_record_hashes(row, initial)
            != (initial.initialJobSha256, initial.initialSessionSha256)
        ):
            raise ValueError("worker_session_source_conflict")
        if previous is not None:
            job, session = dict(row["job"]), dict(row["session"])
            job.update(state=previous.beforeJobState, updatedAt=previous.replacedAt)
            job.pop("supervisorEvidenceRef", None)
            session["state"] = "active"
            session.pop("revokedAt", None)
            if (
                _hash(job) != previous.afterJobSha256
                or _hash(session) != previous.afterSessionSha256
            ):
                raise ValueError("worker_session_source_conflict")
    except ValueError, TypeError, KeyError:
        raise ServiceFault("worker_session_evidence_conflict", 409) from None
    return head_hash, previous


def propose_replacement(
    store: ControlStore,
    connection: Connection,
    row: Any,
    limits: tuple[dict[str, Any], ...],
    prepared: PreparedReplacement | None,
) -> ReplacementProposal:
    """Pin one exact active generation under the original authority locks."""
    profile = work_capture_profile(store, connection)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    head_hash, _ = verify_session_history(profile, connection, initial, initial_hash, row)
    if head_hash is None:
        raise ServiceFault("journal_capture_pending")
    policy, _ = PolicyStore(store).current(connection, "policy")
    job, session = row["job"], row["session"]
    plan = WorkerSessionReplacementPlan(
        providerAgentId=store.settings.instance_id,
        taskRef=initial.taskRef,
        jobId=initial.jobId,
        attemptId=initial.attemptId,
        resultId=initial.resultId,
        supervisorId=initial.supervisorId,
        coordinatorGeneration=initial.coordinatorGeneration,
        initialLaunchRecordHash=initial_hash,
        previousRecordHash=head_hash,
        beforeGeneration=job["generation"],
        afterGeneration=job["generation"] + 1,
        previousSessionId=session["sessionId"],
        nextSessionId=str(uuid4()),
        beforeJobSha256=_hash(job),
        beforeSessionSha256=_hash(session),
        beforeJobState=job["state"],
        jobCreatedAt=job["createdAt"],
        previousIssuedAt=session["issuedAt"],
        expiresAt=session["expiresAt"],
        policyActivationId=policy["activationId"],
        policyRevision=policy["revision"],
        policySha256=policy["definitionRef"]["sha256"],
        inheritedLimitsSha256=_hash(list(limits)),
    )
    if prepared is not None:
        if (
            profile.sha256 != prepared.proposal.profile.sha256
            or plan.stable_binding() != prepared.proposal.plan.stable_binding()
        ):
            raise ServiceFault("worker_session_plan_stale", 409)
        plan = prepared.proposal.plan
    return ReplacementProposal(profile, plan)


def reserve_replacement(proposal: ReplacementProposal) -> PreparedReplacement:
    """Reserve outside SQL; ambiguous replies recover the first next session identity."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        value = client.reserve_worker_session_replacement(
            WorkerSessionReplacementIntent(
                transactionId=worker_session_transaction_id(profile.value.authorityRef, plan),
                bindingSha256=plan.transition_binding(),
                requestBindingSha256=plan.stable_binding(),
                scopes=["session"],
                entities=[EntityRef(family="worker_jobs", id=plan.jobId)],
                replacement=plan,
            )
        )
    return PreparedReplacement(ReplacementProposal(profile, value.replacement), value.intentReceipt)


def retain_replacement(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedReplacement,
    row: Any,
    job: dict[str, Any],
    session: dict[str, Any],
) -> None:
    """Commit exact replacement observation atomically with the old verifier's removal."""
    plan, profile = prepared.proposal.plan, prepared.proposal.profile
    if work_capture_profile(store, connection).sha256 != profile.sha256 or (
        job["jobId"] != plan.jobId
        or job["generation"] != plan.afterGeneration
        or session["generation"] != plan.afterGeneration
        or session["sessionId"] != plan.nextSessionId
        or session["expiresAt"] != plan.expiresAt
        or job["completeBy"] != plan.expiresAt
        or session["state"] != "active"
        or job["state"] != plan.beforeJobState
        or session["issuedAt"] != job["updatedAt"]
        or str(row["holder"]) != plan.supervisorId
        or row["coordinator_generation"] != plan.coordinatorGeneration
    ):
        raise ServiceFault("worker_session_plan_stale", 409)
    if (
        connection.execute(
            text("SELECT count(*) FROM control.recovery_worker_sessions")
        ).scalar_one()
        >= MAX_REPLACEMENTS
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    cap = WorkerSessionReplacedCapsule(
        **plan.model_dump(),
        kind="worker_session_replaced",
        intentHash=prepared.intent.recordHash,
        replacedAt=session["issuedAt"],
        afterJobSha256=_hash(job),
        afterSessionSha256=_hash(session),
    )
    bind_quota_owner(connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256)
    charge(connection, RELAY_BYTES, 0)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_sessions "
            "(job_id,task_id,before_generation,next_session_id,"
            "transaction_id,capsule,intent_receipt) "
            "VALUES(:job,:task,:before,:next,:tx,CAST(:cap AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "job": UUID(plan.jobId),
            "task": UUID(plan.taskRef.taskId),
            "before": plan.beforeGeneration,
            "next": UUID(plan.nextSessionId),
            "tx": UUID(prepared.intent.transactionId),
            "cap": cap.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


def publish_replacements(store: ControlStore, job: UUID) -> None:
    """Publish retained historical rotations in order, without recreating channel secrets."""
    with store.pools.ordinary.begin() as connection:
        profile = work_capture_profile(store, connection)
        records = _records(connection, job)
    for relay in records:
        if relay.terminal is not None:
            _verify(profile, relay)
            continue
        cap = relay.capsule
        with store.pools.ordinary.begin() as connection:
            if work_capture_profile(store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            initial, initial_hash = launch_evidence(store, connection, UUID(cap.taskRef.taskId))
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": job}
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("worker_session_evidence_conflict", 409)
            verify_session_history(profile, connection, initial, initial_hash, row, pending=cap)
        publish_storage_quota(store, UUID(relay.intent.transactionId))
        with JournalClient(profile.path) as client:
            receipt = client.commit_intent(relay.intent, cap)
        with store.pools.ordinary.begin() as connection:
            if work_capture_profile(store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_worker_sessions "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE job_id=:job AND before_generation=:before AND terminal_receipt IS NULL"
                ),
                {"job": job, "before": cap.beforeGeneration, "receipt": receipt.model_dump_json()},
            )
            initial, initial_hash = launch_evidence(store, connection, UUID(cap.taskRef.taskId))
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": job}
                )
                .mappings()
                .one()
            )
            verify_session_history(profile, connection, initial, initial_hash, row)


def publish_pending_replacement(store: ControlStore) -> None:
    """Retry one historical job chain after mandatory interruption, before fresh work."""
    with store.pools.ordinary.begin() as connection:
        job = connection.execute(
            text(
                "SELECT job_id FROM control.recovery_worker_sessions "
                "WHERE terminal_receipt IS NULL ORDER BY job_id,before_generation LIMIT 1"
            )
        ).scalar_one_or_none()
    if job is not None:
        publish_replacements(store, job)
