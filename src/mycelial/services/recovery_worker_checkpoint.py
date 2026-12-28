"""Capture validated checkpoint control without retaining state bytes in custody.

A checkpoint observation is historical evidence, never permission to resume code.
Current input/retention, supervisor stopping and action reconciliation stay separate.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.goals import timestamp
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import (
    AppendReceipt,
    CheckpointStorage,
    EntityRef,
    IntentRequest,
    JournalClient,
    ReservedWorkerCheckpoint,
    SessionChangeCapsule,
    TransactionState,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointIntent,
    WorkerCheckpointPlan,
    WorkerCheckpointStateRemovedCapsule,
    WorkerSessionReplacedCapsule,
    validate_worker_checkpoint_parent,
    verify_append_receipt,
    worker_checkpoint_entities,
    worker_checkpoint_removal_transaction_id,
    worker_checkpoint_transaction_id,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.recovery_session_change_types import (
    CheckpointState,
    continuation_change_key,
)
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.recovery_worker_launch import launch_evidence
from mycelial.services.recovery_worker_session import MIN_RECLAIM_RELAYS, verify_session_history
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_CHECKPOINTS = 4096
RELAY_BYTES = 24576


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def storage_snapshot(connection: Connection) -> CheckpointStorage:
    """Read actual storage under the owning storage lock, before or after the charge."""
    row = connection.execute(
        text("SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton")
    ).one()
    return CheckpointStorage(controlBytes=row[0], payloadBytes=row[1])


@dataclass(frozen=True)
class CheckpointSnapshot:
    """Carry the validated metadata and original inherited bounds, never state bytes."""

    record: dict[str, Any]
    input_sha256: str
    ledger_sha256: str
    handler_sha256: str
    inherited_limits_sha256: str
    delete_by: datetime
    source_ids: tuple[UUID, ...]
    state_bytes: int


@dataclass(frozen=True)
class CheckpointProposal:
    """Keep exact source CAS and proposed original identity through custody I/O."""

    profile: WorkCaptureProfile
    plan: WorkerCheckpointPlan


@dataclass(frozen=True)
class PreparedCheckpoint:
    """Retain the first authentic checkpoint plan and independent reservation."""

    proposal: CheckpointProposal
    intent: AppendReceipt


def propose_checkpoint(
    store: ControlStore,
    connection: Connection,
    row: Any,
    task: dict[str, Any],
    snapshot: CheckpointSnapshot,
    prepared: PreparedCheckpoint | None,
) -> CheckpointProposal | None:
    """Repeat live-source facts while preserving the independently selected first clocks."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    profile = work_capture_profile(store, connection)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    head, previous = verify_session_history(profile, connection, initial, initial_hash, row)
    if head is None:
        raise ServiceFault("journal_capture_pending")
    policy, _ = PolicyStore(store).current(connection, "policy")
    retention_revision = connection.execute(
        text("SELECT revision FROM control.retention_policy WHERE singleton")
    ).scalar_one()
    record = snapshot.record
    try:
        plan = WorkerCheckpointPlan.model_validate(
            dict(
                providerAgentId=store.settings.instance_id,
                taskRef=record["taskRef"],
                operationId=record["operationId"],
                jobId=record["jobId"],
                attemptId=row["job"]["attemptId"],
                resultId=str(row["result_id"]),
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
                taskCompleteBy=task["record"]["acceptedTerms"]["completeBy"],
                checkpointId=record["checkpointId"],
                handlerRef=record["handlerRef"],
                handlerSha256=snapshot.handler_sha256,
                validatorRef=record["validatorRef"],
                stateSha256=record["stateSha256"],
                stateBytes=snapshot.state_bytes,
                inputSha256=snapshot.input_sha256,
                ledgerSha256=snapshot.ledger_sha256,
                actionReceiptRefs=record["actionReceiptRefs"],
                sourceIds=[str(value) for value in snapshot.source_ids],
                createdAt=record["createdAt"],
                deleteBy=snapshot.delete_by.isoformat(),
                inputDeleteBy=task["input_delete_by"].isoformat(),
                policyActivationId=policy["activationId"],
                policyRevision=policy["revision"],
                policySha256=policy["definitionRef"]["sha256"],
                retentionPolicyRevision=retention_revision,
                inheritedLimitsSha256=snapshot.inherited_limits_sha256,
            )
        )
        validate_worker_checkpoint_parent(plan, initial, previous, initial_hash, head)
    except ValueError, TypeError, KeyError:
        raise ServiceFault("checkpoint_evidence_conflict", 409) from None
    if prepared is not None and (
        profile.sha256 != prepared.proposal.profile.sha256 or plan != prepared.proposal.plan
    ):
        raise ServiceFault("checkpoint_plan_stale", 409)
    return CheckpointProposal(profile, plan)


def reserve_checkpoint(proposal: CheckpointProposal) -> PreparedCheckpoint:
    """Recover first saved-state identity and bounds without holding SQL locks."""
    profile, plan = proposal.profile, proposal.plan
    with JournalClient(profile.path) as client:
        retained = client.reserve_worker_checkpoint(
            WorkerCheckpointIntent(
                transactionId=worker_checkpoint_transaction_id(profile.value.authorityRef, plan),
                bindingSha256=plan.transition_binding(),
                requestBindingSha256=plan.stable_binding(),
                scopes=["accounting", "deletion", "session"],
                entities=worker_checkpoint_entities(plan),
                checkpoint=plan,
            )
        )
    verify_append_receipt(profile.value, retained.intentReceipt)
    return PreparedCheckpoint(
        CheckpointProposal(profile, retained.checkpoint), retained.intentReceipt
    )


@dataclass(frozen=True)
class _Relay:
    cap: WorkerCheckpointCreatedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _relay(
    connection: Connection, *, checkpoint: UUID | None = None, transaction: str | None = None
) -> _Relay | None:
    if (checkpoint is None) == (transaction is None):
        raise ValueError("checkpoint_relay_selector_required")
    query = (
        text("SELECT * FROM control.recovery_worker_checkpoints WHERE checkpoint_id=:value")
        if checkpoint is not None
        else text("SELECT * FROM control.recovery_worker_checkpoints WHERE transaction_id=:value")
    )
    row = (
        connection.execute(
            query,
            {"value": checkpoint if checkpoint is not None else UUID(transaction or "")},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        cap = WorkerCheckpointCreatedCapsule.model_validate(row["capsule"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        if (cap.checkpointId, cap.jobId, cap.taskRef.taskId, intent.transactionId) != (
            str(row["checkpoint_id"]),
            str(row["job_id"]),
            str(row["task_id"]),
            str(row["transaction_id"]),
        ):
            raise ValueError("invalid_checkpoint_relay_key")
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
    try:
        ReservedWorkerCheckpoint(intentReceipt=relay.intent, checkpoint=relay.cap.plan())
        TransactionState(
            state="committed" if relay.terminal else "pending",
            intentReceipt=relay.intent,
            terminalReceipt=relay.terminal,
        )
        if relay.cap.intentHash != relay.intent.recordHash:
            raise ValueError("invalid_checkpoint_intent_hash")
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, relay.intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def _record(plan: WorkerCheckpointPlan) -> dict[str, Any]:
    return dict(
        checkpointId=plan.checkpointId,
        agentId=plan.providerAgentId,
        jobId=plan.jobId,
        taskRef=plan.taskRef.model_dump(),
        operationId=plan.operationId,
        handlerRef=plan.handlerRef.model_dump(),
        stateRef={"ownerAgentId": plan.providerAgentId, "artifactId": plan.checkpointId},
        stateSha256=plan.stateSha256,
        createdAt=plan.createdAt,
        validation="validated",
        validatorRef=plan.validatorRef.model_dump(),
        actionReceiptRefs=[value.model_dump() for value in plan.actionReceiptRefs],
    )


def _source(
    store: ControlStore,
    profile: WorkCaptureProfile,
    connection: Connection,
    cap: WorkerCheckpointCreatedCapsule,
    *,
    require_payload: bool = False,
) -> dict[str, Any]:
    """Authenticate historical creation after required deletion or channel revocation."""
    checkpoint = (
        connection.execute(
            text(
                "SELECT c.*,p.content FROM control.worker_checkpoints c "
                "LEFT JOIN payload.worker_checkpoints p USING(checkpoint_id) "
                "WHERE c.checkpoint_id=:id"
            ),
            {"id": UUID(cap.checkpointId)},
        )
        .mappings()
        .one_or_none()
    )
    row: Any = (
        connection.execute(
            text(
                "SELECT j.*,t.record AS task_record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.job_id=:job"
            ),
            {"job": UUID(cap.jobId)},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        # A checkpoint continuation (ticket 47 K1) archived the creating job.
        from mycelial.services.recovery_worker_stop import archived_job

        archived = archived_job(connection, UUID(cap.jobId))
        if archived is not None:
            row = archived | {"task_record": archived["record"]}
    if checkpoint is None or row is None:
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    initial, initial_hash = launch_evidence(store, connection, UUID(cap.taskRef.taskId))
    verify_session_history(profile, connection, initial, initial_hash, row)
    previous, head = None, initial_hash
    if cap.generation > 1:
        parent = (
            connection.execute(
                text(
                    "SELECT capsule,terminal_receipt FROM control.recovery_worker_sessions "
                    "WHERE job_id=:job AND before_generation=:generation"
                ),
                {"job": UUID(cap.jobId), "generation": cap.generation - 1},
            )
            .mappings()
            .one_or_none()
        )
        if parent is None or parent["terminal_receipt"] is None:
            raise ServiceFault("checkpoint_evidence_conflict", 409)
        previous = WorkerSessionReplacedCapsule.model_validate(parent["capsule"])
        head = AppendReceipt.model_validate(parent["terminal_receipt"]).recordHash
    try:
        validate_worker_checkpoint_parent(cap.plan(), initial, previous, initial_hash, head)
    except ValueError:
        raise ServiceFault("checkpoint_evidence_conflict", 409) from None
    record = _record(cap.plan())
    if (
        checkpoint["record"] != record
        or _hash(record) != cap.checkpointRecordSha256
        or str(checkpoint["task_id"]) != cap.taskRef.taskId
        or str(checkpoint["job_id"]) != cap.jobId
        or checkpoint["input_sha256"] != cap.inputSha256
        or checkpoint["ledger_sha256"] != cap.ledgerSha256
        or checkpoint["profile_sha256"] != cap.validatorRef.sha256
        or [str(value) for value in checkpoint["source_ids"]] != cap.sourceIds
        or checkpoint["delete_by"] > datetime.fromisoformat(cap.deleteBy)
        or row["task_record"]["revision"] < cap.beforeTaskRevision
        or (
            row["task_record"]["revision"] == cap.beforeTaskRevision
            and _hash(row["task_record"]) != cap.beforeTaskSha256
        )
        or row["task_record"]["acceptedTerms"]["completeBy"] != cap.taskCompleteBy
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    content = checkpoint["content"]
    if content is not None and (
        len(content) != cap.stateBytes
        or hashlib.sha256(bytes(content)).hexdigest() != cap.stateSha256
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    if require_payload and content is None:
        raise ServiceFault("checkpoint_unavailable", 409)
    return record


def existing_checkpoint(
    store: ControlStore,
    connection: Connection,
    proposal: CheckpointProposal,
    snapshot: CheckpointSnapshot,
) -> dict[str, Any] | None:
    """Return an identical retained snapshot without recollection, recharging or clock renewal."""
    tx = worker_checkpoint_transaction_id(proposal.profile.value.authorityRef, proposal.plan)
    relay = _relay(connection, transaction=tx)
    if relay is None:
        return None
    _verify(proposal.profile, relay, pending=True)
    record = _source(store, proposal.profile, connection, relay.cap, require_payload=True)
    until = connection.execute(
        text("SELECT delete_by FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
        {"id": UUID(relay.cap.checkpointId)},
    ).scalar_one()
    seconds = connection.execute(
        text("SELECT knowledge_seconds FROM control.retention_policy WHERE singleton")
    ).scalar_one()
    if datetime.now(UTC) >= min(
        until,
        snapshot.delete_by,
        datetime.fromisoformat(relay.cap.createdAt) + timedelta(seconds=seconds),
    ):
        raise ServiceFault("checkpoint_unavailable", 409)
    return record


def retain_checkpoint(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedCheckpoint,
    snapshot: CheckpointSnapshot,
    before: CheckpointStorage,
) -> None:
    """Retain metadata and one storage charge atomically with the actual state bytes."""
    if work_capture_profile(store, connection).sha256 != prepared.proposal.profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)
    if (
        connection.execute(
            text("SELECT count(*) FROM control.recovery_worker_checkpoints")
        ).scalar_one()
        >= MAX_CHECKPOINTS
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    charge(connection, RELAY_BYTES, 0)
    cap = WorkerCheckpointCreatedCapsule(
        **prepared.proposal.plan.model_dump(),
        kind="worker_checkpoint_created",
        intentHash=prepared.intent.recordHash,
        checkpointRecordSha256=_hash(snapshot.record),
        beforeStorage=before,
        afterStorage=storage_snapshot(connection),
    )
    _source(store, prepared.proposal.profile, connection, cap, require_payload=True)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_checkpoints "
            "(checkpoint_id,job_id,task_id,transaction_id,capsule,intent_receipt) "
            "VALUES(:id,:job,:task,:tx,CAST(:cap AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "id": UUID(cap.checkpointId),
            "job": UUID(cap.jobId),
            "task": UUID(cap.taskRef.taskId),
            "tx": UUID(prepared.intent.transactionId),
            "cap": cap.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


@dataclass(frozen=True)
class CheckpointCreation:
    """The published creation a continuation consumes (ticket 31 or ticket 47 W2)."""

    record_hash: str
    job_id: str
    input_sha256: str
    ledger_sha256: str
    profile_sha256: str
    state_sha256: str
    action_receipt_refs_sha256: str
    # Ticket 31 always binds the handler registration digest. A W2 creation
    # binds it from decision 53; ``None`` (a W2 state without it) is refused.
    handler_sha256: str | None


def checkpoint_creation(
    store: ControlStore, connection: Connection, checkpoint: UUID
) -> CheckpointCreation:
    """Authenticate and describe the published creation of one checkpoint.

    A first job's checkpoint has ticket 31's ``worker_checkpoint_created``
    relay. A continued job's checkpoint has one ticket 47 ``checkpoint_saved``
    session change instead. A missing, pending or inconsistent creation denies.
    """
    relay = _relay(connection, checkpoint=checkpoint)
    if relay is not None:
        profile = work_capture_profile(store, connection)
        _verify(profile, relay)
        _source(store, profile, connection, relay.cap)
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        cap = relay.cap
        return CheckpointCreation(
            record_hash=relay.terminal.recordHash,
            job_id=cap.jobId,
            input_sha256=cap.inputSha256,
            ledger_sha256=cap.ledgerSha256,
            profile_sha256=cap.validatorRef.sha256,
            state_sha256=cap.stateSha256,
            action_receipt_refs_sha256=_hash(
                [value.model_dump() for value in cap.actionReceiptRefs]
            ),
            handler_sha256=cap.handlerSha256,
        )
    row = (
        connection.execute(
            text(
                "SELECT c.*,p.content FROM control.worker_checkpoints c "
                "LEFT JOIN payload.worker_checkpoints p USING(checkpoint_id) "
                "WHERE c.checkpoint_id=:id"
            ),
            {"id": checkpoint},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise ServiceFault("checkpoint_capture_required", 409)
    from mycelial.services.recovery_continued_jobs import saved_checkpoint

    record_hash, state = saved_checkpoint(store, connection, row)
    return CheckpointCreation(
        record_hash=record_hash,
        job_id=state.jobId,
        input_sha256=state.inputSha256,
        ledger_sha256=state.ledgerSha256,
        profile_sha256=state.profileSha256,
        state_sha256=state.stateSha256,
        action_receipt_refs_sha256=state.actionReceiptRefsSha256,
        handler_sha256=state.handlerSha256,
    )


def require_checkpoint_publication(
    store: ControlStore, connection: Connection, checkpoint: UUID
) -> None:
    """Deny use of unsigned, pending, missing or inconsistent checkpoint creation history."""
    if not require_work_profile(store, connection):
        return
    checkpoint_creation(store, connection, checkpoint)


def publish_checkpoint(store: ControlStore, checkpoint: UUID) -> None:
    """Publish only historical metadata; never recreate state bytes, authority or a job.

    A first job's checkpoint publishes its ticket 31 relay. A continued job's
    checkpoint has no such relay: its one W2 ``checkpoint_saved`` session
    change is published instead (decision 40), from the retained relay only.
    """
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        profile = work_capture_profile(store, connection)
        relay = _relay(connection, checkpoint=checkpoint)
        if relay is not None:
            _verify(profile, relay, pending=True)
            _source(store, profile, connection, relay.cap)
    if relay is None:
        _saved_creation(store, checkpoint)
        return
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
                "UPDATE control.recovery_worker_checkpoints "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE checkpoint_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": checkpoint, "receipt": receipt.model_dump_json()},
        )
        require_checkpoint_publication(store, connection, checkpoint)


def publish_pending_checkpoint(store: ControlStore) -> None:
    """Retry one bounded original checkpoint observation after mandatory interruption handling."""
    with store.pools.ordinary.begin() as connection:
        checkpoint = connection.execute(
            text(
                "SELECT checkpoint_id FROM control.recovery_worker_checkpoints "
                "WHERE terminal_receipt IS NULL ORDER BY checkpoint_id LIMIT 1"
            )
        ).scalar_one_or_none()
    if checkpoint is not None:
        publish_checkpoint(store, checkpoint)


MAX_REMOVAL_BATCH = 64


def _removal_candidates(connection: Connection, after: UUID | None = None) -> list[dict[str, Any]]:
    """Select captured checkpoints whose state has a SQL removal proof but no publication.

    A captured checkpoint has either ticket 31's creation relay or a W2
    ``checkpoint_saved`` session change (decision 40). ``after`` pages by
    checkpoint ID so a failing candidate cannot hide later ones.
    """
    return [
        dict(row)
        for row in connection.execute(
            text(
                "SELECT r.checkpoint_id,m.delete_by,m.removed_at,m.payload_bytes_reclaimed "
                "FROM control.retention_removals m "
                "JOIN (SELECT checkpoint_id FROM control.recovery_worker_checkpoints "
                "UNION SELECT subject FROM control.recovery_session_changes "
                "WHERE family='worker_checkpoints') r "
                "ON r.checkpoint_id::text=m.record_key "
                "WHERE m.kind='checkpoint' AND NOT EXISTS(SELECT 1 FROM "
                "control.recovery_worker_checkpoint_removals p "
                "WHERE p.checkpoint_id=r.checkpoint_id) "
                "AND (CAST(:after AS uuid) IS NULL OR r.checkpoint_id>CAST(:after AS uuid)) "
                "ORDER BY r.checkpoint_id LIMIT :limit"
            ),
            {"limit": MAX_REMOVAL_BATCH, "after": after},
        ).mappings()
    ]


def checkpoint_removals_pending(store: ControlStore) -> bool:
    """Report local unpublished removal proofs; never waits on custody transport."""
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return False
        return bool(_removal_candidates(connection))


MAX_REMOVAL_PAGES = 16


def publish_checkpoint_removals(store: ControlStore) -> None:
    """Publish observed checkpoint state removals after mandatory cleanup.

    Cleanup never waits for this. The original creation is published first if it
    is still pending, from retained metadata only: the removed state is not and
    cannot be recreated. Each candidate is published independently, so one with
    missing or inconsistent creation evidence stays pending and owner-visible
    without blocking the others. At most 16 pages of 64 run per call. Absence
    never proves deletion or stopping. A continued job's checkpoint (W2) is
    published the same way, joined to its ``checkpoint_saved`` creation
    (decision 40).
    """
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        profile = work_capture_profile(store, connection)
    failed = False
    after: UUID | None = None
    for _ in range(MAX_REMOVAL_PAGES):
        with store.pools.ordinary.begin() as connection:
            rows = _removal_candidates(connection, after)
        for row in rows:
            try:
                _publish_removal(store, profile, row)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
        if len(rows) < MAX_REMOVAL_BATCH:
            break
        after = rows[-1]["checkpoint_id"]
    if failed:
        raise ServiceFault("journal_capture_pending")


def _consumption_hash(store: ControlStore, checkpoint: UUID) -> str | None:
    """Return the committed K1 terminal hash when a continuation consumed the checkpoint.

    Ticket 47 K4. K1 sets ``consumed=true`` and commits its relay under the
    frozen key ``continuation_change_key(checkpointId)`` in one transaction, so
    the flag and the relay must agree. A consumed checkpoint without a K1 relay,
    or a K1 relay naming another checkpoint, is conflicting evidence. A pending
    K1 is published first, from its retained relay only: it never reruns the
    continuation, re-issues a channel or moves capacity.
    """
    key = continuation_change_key(checkpoint)
    with store.pools.ordinary.begin() as connection:
        consumed = connection.execute(
            text("SELECT consumed FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
            {"id": checkpoint},
        ).scalar_one_or_none()
        relay = store.session.relay(connection, key)
    if consumed is None:
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    if relay is None:
        if consumed:
            raise ServiceFault("checkpoint_evidence_conflict", 409)
        return None
    continuation = relay.capsule.plan.continuation
    if (
        not consumed
        or relay.capsule.plan.operation != "job_continued"
        or continuation is None
        or continuation.checkpointId != str(checkpoint)
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    if relay.terminal is None:
        store.session.publish(key)
        with store.pools.ordinary.begin() as connection:
            relay = store.session.relay(connection, key)
        if relay is None or relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
    return relay.terminal.recordHash


def _removal_capsule(
    cap: WorkerCheckpointCreatedCapsule,
    creation_hash: str,
    consumption_hash: str | None,
    row: dict[str, Any],
) -> WorkerCheckpointStateRemovedCapsule:
    """Build the closed removal observation from retained facts only (no state bytes)."""
    try:
        removal = WorkerCheckpointStateRemovedCapsule(
            kind="worker_checkpoint_state_removed",
            intentHash="0" * 64,
            providerAgentId=cap.providerAgentId,
            checkpointId=cap.checkpointId,
            jobId=cap.jobId,
            creationRecordHash=creation_hash,
            stateSha256=cap.stateSha256,
            originalDeleteBy=cap.deleteBy,
            deleteBy=timestamp(row["delete_by"]),
            removedAt=timestamp(row["removed_at"]),
            payloadBytesReclaimed=row["payload_bytes_reclaimed"],
            consumptionRecordHash=consumption_hash,
        )
    except ValidationError:
        raise ServiceFault("checkpoint_evidence_conflict", 409) from None
    if not removal.matches_creation(cap):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    return removal


def _saved_creation(store: ControlStore, checkpoint: UUID) -> tuple[str, SessionChangeCapsule]:
    """Publish if pending, then authenticate, a continued job's W2 creation (decision 40).

    The creation is the one ``checkpoint_saved`` change under its frozen key
    ``uuid5(checkpointId, "checkpoint_saved")``. Publication only reports the
    retained relay: it never re-saves state, charges again or renews a clock.
    The published creation is then checked against the retained metadata row
    (K5: that row outlives the payload). Returns its terminal hash and capsule.
    """
    from mycelial.services.recovery_continued_jobs import checkpoint_change_key, saved_checkpoint

    key = checkpoint_change_key(checkpoint)
    with store.pools.ordinary.begin() as connection:
        relay = store.session.relay(connection, key)
    if relay is None:
        raise ServiceFault("checkpoint_capture_required", 409)
    plan = relay.capsule.plan
    if plan.operation != "checkpoint_saved" or plan.subjectId != str(checkpoint):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    if relay.terminal is None:
        store.session.publish(key)
    with store.pools.ordinary.begin() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT c.*,p.content FROM control.worker_checkpoints c "
                    "LEFT JOIN payload.worker_checkpoints p USING(checkpoint_id) "
                    "WHERE c.checkpoint_id=:id"
                ),
                {"id": checkpoint},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("checkpoint_capture_required", 409)
        # Requires exactly one published relay for the checkpoint, so it is the
        # keyed relay above, and that its state matches the retained row.
        record_hash, _ = saved_checkpoint(store, connection, row)
    return record_hash, relay.capsule


def _saved_removal_capsule(
    profile: WorkCaptureProfile,
    creation: SessionChangeCapsule,
    creation_hash: str,
    consumption_hash: str | None,
    row: dict[str, Any],
) -> WorkerCheckpointStateRemovedCapsule:
    """Build a W2 checkpoint's removal observation from its signed creation facts only.

    Decision 40: the provider agent, identity, state digest, original bound and
    state byte count come from the published ``CheckpointState``, never from
    the live row or caller input. A state without those facts cannot be joined,
    so its removal stays pending (fail closed).
    """
    state = creation.after
    if (
        not isinstance(state, CheckpointState)
        or state.providerAgentId is None
        or state.stateBytes is None
        or state.providerAgentId != profile.value.authorityRef.id
    ):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    try:
        removal = WorkerCheckpointStateRemovedCapsule(
            kind="worker_checkpoint_state_removed",
            intentHash="0" * 64,
            providerAgentId=state.providerAgentId,
            checkpointId=state.checkpointId,
            jobId=state.jobId,
            creationRecordHash=creation_hash,
            stateSha256=state.stateSha256,
            originalDeleteBy=state.deleteBy,
            deleteBy=timestamp(row["delete_by"]),
            removedAt=timestamp(row["removed_at"]),
            payloadBytesReclaimed=row["payload_bytes_reclaimed"],
            consumptionRecordHash=consumption_hash,
        )
    except ValidationError:
        raise ServiceFault("checkpoint_evidence_conflict", 409) from None
    if not removal.matches_saved(creation):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    return removal


def _publish_removal(store: ControlStore, profile: WorkCaptureProfile, row: dict[str, Any]) -> None:
    """Publish one removal bound to its committed creation; never recreate the state.

    The creation is ticket 31's relay or, for a continued job, its W2
    ``checkpoint_saved`` change (decision 40); either is published first if
    still pending. A checkpoint consumed by a K1 continuation also binds that
    committed K1 terminal (ticket 47 K4), which is published first if pending.
    """
    checkpoint = row["checkpoint_id"]
    publish_checkpoint(store, checkpoint)
    with store.pools.ordinary.begin() as connection:
        relay = _relay(connection, checkpoint=checkpoint)
        if relay is not None:
            _verify(profile, relay)
    if relay is not None:
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        removal = _removal_capsule(
            relay.cap, relay.terminal.recordHash, _consumption_hash(store, checkpoint), row
        )
    else:
        creation_hash, creation = _saved_creation(store, checkpoint)
        removal = _saved_removal_capsule(
            profile, creation, creation_hash, _consumption_hash(store, checkpoint), row
        )
    _commit_removal(store, profile, checkpoint, removal)


def _commit_removal(
    store: ControlStore,
    profile: WorkCaptureProfile,
    checkpoint: UUID,
    removal: WorkerCheckpointStateRemovedCapsule,
) -> None:
    """Reserve and commit the generic deletion record, then retain its one marker row."""
    binding = removal.transition_binding()
    with JournalClient(profile.path) as client:
        intent = client.reserve_intent(
            IntentRequest(
                transactionId=worker_checkpoint_removal_transaction_id(
                    profile.value.authorityRef, removal.checkpointId
                ),
                bindingSha256=binding,
                scopes=["deletion"],
                entities=[EntityRef(family="worker_checkpoints", id=removal.checkpointId)],
            )
        )
        verify_append_receipt(profile.value, intent)
        terminal = client.commit_intent(
            intent, removal.model_copy(update={"intentHash": intent.recordHash})
        )
    verify_append_receipt(profile.value, terminal)
    with store.pools.ordinary.begin() as connection:
        if work_capture_profile(store, connection).sha256 != profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        if (
            connection.execute(
                text(
                    "SELECT 1 FROM control.recovery_worker_checkpoint_removals "
                    "WHERE checkpoint_id=:id"
                ),
                {"id": checkpoint},
            ).scalar_one_or_none()
            is None
        ):
            bind_quota_owner(connection, UUID(terminal.transactionId), terminal.bindingSha256)
            charge(connection, 4096, 0, admission=False)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_worker_checkpoint_removals "
                    "(checkpoint_id,terminal_receipt) VALUES(:id,CAST(:receipt AS jsonb))"
                ),
                {"id": checkpoint, "receipt": terminal.model_dump_json()},
            )


class WorkerCheckpointRelays:
    """Offer the removed checkpoints of marked jobs to the reclaimer (ticket 62)."""

    kind: RelayKind = "worker_checkpoint"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return creations whose job has its marker and whose removal is published.

        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if self._store.settings.kind != "agent" or not require_work_profile(
            self._store, connection
        ):
            return RelayPage(Path(), (), None)
        profile = work_capture_profile(self._store, connection)
        rows = connection.execute(
            text("""
                SELECT c.checkpoint_id FROM control.recovery_worker_checkpoints c
                    JOIN control.recovery_relay_tombstones s
                        ON s.relay_kind='worker_stop' AND s.subject=c.job_id
                WHERE c.terminal_receipt IS NOT NULL AND EXISTS(
                    SELECT FROM control.recovery_worker_checkpoint_removals m
                    WHERE m.checkpoint_id=c.checkpoint_id)
                ORDER BY c.checkpoint_id OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            relay = _relay(connection, checkpoint=row.checkpoint_id)
            if relay is None or relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay)
            candidates.append(
                RelayCandidate(
                    row.checkpoint_id,
                    place,
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
