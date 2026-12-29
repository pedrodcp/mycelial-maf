"""Recover exact durable jobs through explicitly installed trusted compatibility seams.

No HTTP or worker frame can construct supervisor/adapter evidence or a checkpoint
profile. These are operator-installed boundaries, like the worker catalog. They
never execute plugin code in the control process or repeat an external action.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.schema_validation import validate_instance, validate_schemas
from mycelial.services.contracts import validate_record
from mycelial.services.recovery_action import (
    ActionClaimCapture,
    ActionObservationCapture,
    require_action_publication,
)
from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_broker_changes import (
    broker_observation_plan,
    broker_receipt_digest,
    publish_broker_history,
    require_effect_reconciliation,
)
from mycelial.services.recovery_checkpoint_quarantine import require_recorded_bound
from mycelial.services.recovery_continued_jobs import (
    ContinuedChange,
    begin_job_change,
    bind_change_quota,
    capacity_facts,
    change_key,
    checkpoint_change_key,
    checkpoint_state,
    committed_change,
    complete_job_change,
    continued_chain,
    continued_head,
    continued_stop,
    read_capacity,
    require_continued_stop,
    saved_checkpoint_id,
    stop_evidence_id,
    verify_continued_row,
    verify_saved_checkpoint,
)
from mycelial.services.recovery_journal import WorkerCapacity, WorkerReconcileStopPlan
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota_after_commit,
)
from mycelial.services.recovery_session_change_types import (
    CHECKPOINT_CONTROL_BYTES,
    CheckpointState,
    ContinuationFacts,
    JobChannelState,
    derived_identity,
)
from mycelial.services.recovery_work import require_work_profile
from mycelial.services.recovery_worker_checkpoint import (
    CheckpointProposal,
    CheckpointSnapshot,
    PreparedCheckpoint,
    checkpoint_creation,
    existing_checkpoint,
    propose_checkpoint,
    publish_checkpoint,
    require_checkpoint_publication,
    reserve_checkpoint,
    retain_checkpoint,
    storage_snapshot,
)
from mycelial.services.recovery_worker_interruption import interrupt_key
from mycelial.services.recovery_worker_launch import job_root
from mycelial.services.recovery_worker_stop import (
    PreparedStop,
    StopProposal,
    authenticate_reconciled_stop,
    propose_reconciled_stop,
    publish_stop,
    reserve_stop,
    retain_stop,
    stop_record_hash,
)
from mycelial.services.retention_ledger import require_not_quarantined
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.wire import decode_value
from mycelial.services.work import timestamp
from mycelial.trusted_process import ProcessOutcome

if TYPE_CHECKING:
    from mycelial.services.worker_catalog import WorkerHandler
    from mycelial.services.workers import WorkerSession, WorkerStore


def digest(value: Any) -> str:
    """Fingerprint canonical data, never interpreter representations."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class SavedCheckpoint:
    """A continued job's saved checkpoint record and the W2 change to publish."""

    record: dict[str, Any]
    key: UUID


def _insert_checkpoint(
    connection: Connection,
    task: dict[str, Any],
    job: UUID,
    snapshot: CheckpointSnapshot,
    reference: dict[str, str],
    content: bytes,
) -> None:
    """Insert checkpoint metadata and its separately stored state bytes."""
    record = snapshot.record
    identifier = UUID(record["checkpointId"])
    connection.execute(
        text(
            "INSERT INTO control.worker_checkpoints "
            "(checkpoint_id,task_id,job_id,record,input_sha256,"
            "ledger_sha256,profile_sha256,delete_by,source_ids) "
            "VALUES (:id,:task,:job,CAST(:record AS jsonb),"
            ":input,:ledger,:profile,:delete,:sources)"
        ),
        {
            "id": identifier,
            "task": task["task_id"],
            "job": job,
            "record": rfc8785.dumps(record).decode(),
            "input": snapshot.input_sha256,
            "ledger": snapshot.ledger_sha256,
            "profile": reference["sha256"],
            "delete": snapshot.delete_by,
            "sources": list(snapshot.source_ids),
        },
    )
    connection.execute(
        text("INSERT INTO payload.worker_checkpoints VALUES (:id,:content)"),
        {"id": identifier, "content": content},
    )


@dataclass(frozen=True)
class CheckpointProfile:
    """Pin an installed handler's recovery ABI and bounded checkpoint schema.

    A participating handler reads JobChannel.checkpoint when resuming is true.
    Application input is unchanged; the runtime separates checkpoint state in
    a distinct bound channel frame. This profile is installed configuration.
    """

    handler_ref: dict[str, str]
    state_schema: dict[str, Any]

    def reference(self) -> dict[str, str]:
        """Bind the validator identity to the complete immutable recovery ABI."""
        validate_record("DefinitionRef", self.handler_ref)
        return {
            "name": "checkpoint-envelope-v1",
            "version": "1",
            "sha256": digest({"handlerRef": self.handler_ref, "stateSchema": self.state_schema}),
        }


class ExecutionRecovery:
    """Reconcile before continuation; retain uncertainty and all charged usage."""

    def __init__(self, workers: WorkerStore, *, compatibility_only: bool = False) -> None:
        """Default deny; only the installed harness may supply trusted observations."""
        self.workers, self.work, self.store = workers, workers.work, workers.store
        self.compatibility_only = compatibility_only

    def enabled(self) -> None:
        """Reject accidental production activation without an installed adapter."""
        if not self.compatibility_only:
            raise ServiceFault("recovery_boundary_unavailable", 403)

    def ledger(self, connection: Connection, task: UUID) -> tuple[str, list[dict[str, str]]]:
        """Require integrity and known effects for every action, including prior jobs."""
        # The checkpoint capsule permits 64 receipt references. Refuse an
        # oversized action set before verifying receipts under the owner lock.
        rows = list(
            connection.execute(
                text(
                    "SELECT action_id FROM control.broker_actions "
                    "WHERE task_id=:task ORDER BY action_id LIMIT 65"
                ),
                {"task": task},
            ).scalars()
        )
        if len(rows) > 64:
            raise ServiceFault("external_effect_unresolved", 409)
        fingerprints, refs = [], []
        for identifier in rows:
            record, _, row = self.workers.broker._read(connection, identifier)
            require_action_publication(self.store, connection, identifier)
            reconciliation = connection.execute(
                text(
                    "SELECT receipt,recovery_change_id FROM control.action_reconciliations "
                    "WHERE action_id=:id "
                    "AND request_sha256=:sha"
                ),
                {"id": identifier, "sha": row["request_sha256"]},
            ).one_or_none()
            receipt = record.receipt
            if reconciliation is not None:
                receipt = reconciliation.receipt
                require_effect_reconciliation(
                    self.store, connection, row, receipt, reconciliation.recovery_change_id
                )
            if row["claim_id"] is not None and (
                receipt is None or receipt["effectState"] == "unknown"
            ):
                raise ServiceFault("external_effect_unresolved", 409)
            # Even undispatched intents cannot be replayed by continuation. The
            # action-key uniqueness constraint remains operation/task-wide.
            fingerprints.append(
                {
                    "actionId": str(identifier),
                    "body": row["body_sha256"],
                    "claim": str(row["claim_id"]),
                    "receipt": receipt,
                }
            )
            if receipt is not None:
                refs.append(
                    {
                        "ownerAgentId": self.store.settings.instance_id,
                        "artifactId": receipt["receiptId"],
                    }
                )
        return digest(fingerprints), refs

    def checkpoint(
        self, session: WorkerSession, state: Any, profile: CheckpointProfile
    ) -> dict[str, Any]:
        """Validate bounded state and bind it to the current input, handler and action ledger."""
        self.enabled()
        validate_schemas([profile.state_schema])
        validate_instance(profile.state_schema, state)
        content = rfc8785.dumps(state)
        result = self._checkpoint(session, content, profile, None)
        if isinstance(result, SavedCheckpoint):
            # W2: a continued job's checkpoint is acknowledged only after its
            # session change is published (ticket 47).
            self.store.session.publish(result.key)
            return result.record
        if isinstance(result, CheckpointProposal):
            prepared = reserve_checkpoint(result)
            result = self._checkpoint(session, content, profile, prepared)
        if not isinstance(result, dict):
            raise ServiceFault("checkpoint_plan_stale", 409)
        publish_checkpoint(self.store, UUID(result["checkpointId"]))
        return result

    def _checkpoint(
        self,
        session: WorkerSession,
        content: bytes,
        profile: CheckpointProfile,
        prepared: PreparedCheckpoint | None,
    ) -> dict[str, Any] | CheckpointProposal | SavedCheckpoint:
        """Repeat current channel/content/action checks around independent custody."""
        reference = profile.reference()
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, session.coordinator_generation)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.work.policy._lock_authority(connection)
            context = self.workers.context(connection, session)
            if context.job["handlerRef"] != profile.handler_ref:
                raise ServiceFault("checkpoint_incompatible", 409)
            task, _ = self.workers._task(
                connection, UUID(context.job["context"]["taskRef"]["taskId"])
            )
            ledger, refs = self.ledger(connection, task["task_id"])
            continued = (
                continued_chain(self.store, connection, session.job_id)
                if require_work_profile(self.store, connection)
                else None
            )
            if continued is not None:
                if prepared is not None:
                    raise ServiceFault("checkpoint_plan_stale", 409)
                # W2: identical state, profile and ledger on one generation
                # name one checkpoint, so exact and concurrent retries share it.
                identifier = saved_checkpoint_id(
                    session.job_id,
                    session.generation,
                    digest([hashlib.sha256(content).hexdigest(), reference, ledger]),
                )
            else:
                identifier = UUID(prepared.proposal.plan.checkpointId) if prepared else uuid4()
            sources = self.workers.output_sources(connection, context.job)
            if sources is None:
                raise ServiceFault("checkpoint_source_unavailable", 409)
            source_ids, source_bound = sources
            created = (
                datetime.fromisoformat(prepared.proposal.plan.createdAt)
                if prepared
                else datetime.now(UTC)
            )
            until = self.workers.output_expiry(
                connection,
                task,
                "knowledge",
                created,
                min(task["input_delete_by"], source_bound)
                if source_bound
                else task["input_delete_by"],
                source_ids,
            )
            record = dict(
                checkpointId=str(identifier),
                agentId=self.store.settings.instance_id,
                jobId=str(session.job_id),
                taskRef=context.job["context"]["taskRef"],
                operationId=context.job["context"]["operationId"],
                handlerRef=profile.handler_ref,
                stateRef={
                    "ownerAgentId": self.store.settings.instance_id,
                    "artifactId": str(identifier),
                },
                stateSha256=hashlib.sha256(content).hexdigest(),
                createdAt=timestamp(created),
                validation="validated",
                validatorRef=reference,
                actionReceiptRefs=refs,
            )
            validate_record("CheckpointRecord", record)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": session.job_id},
                )
                .mappings()
                .one()
            )
            handler = self.workers.catalog.select(context.job["contractRef"])
            snapshot = CheckpointSnapshot(
                record,
                digest(task["input"]),
                ledger,
                digest(handler.registration),
                digest([dict(value) for value in context.inherited_limits]),
                until,
                source_ids,
                len(content),
            )
            if continued is not None:
                return self._continued_checkpoint(
                    connection, continued, row, task, snapshot, content, reference
                )
            proposal = propose_checkpoint(self.store, connection, row, task, snapshot, prepared)
            if proposal is not None:
                # Another caller may have saved the independently selected
                # checkpoint while this caller was reserving custody. Recheck
                # under the storage lock before charging or inserting again.
                previous = existing_checkpoint(self.store, connection, proposal, snapshot)
                if previous is not None:
                    return previous
                if prepared is None:
                    return proposal
            before_storage = storage_snapshot(connection)
            check_disk(connection, dispatch=True)
            if prepared is not None:
                bind_quota_owner(
                    connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256
                )
            elif self.store.accounting.active(connection):
                # Checkpoint metadata remains after payload expiry. Its count also
                # survives retries of an interrupted charge.
                ordinal = connection.execute(
                    text("SELECT count(*) FROM control.worker_checkpoints WHERE job_id=:job"),
                    {"job": session.job_id},
                ).scalar_one()
                bind_quota_owner(
                    connection,
                    uuid5(session.job_id, f"checkpoint:{ordinal}"),
                    digest([record["stateSha256"], reference, ledger]),
                )
            charge(connection, 8192, len(content))
            _insert_checkpoint(connection, task, session.job_id, snapshot, reference, content)
            if prepared is not None:
                retain_checkpoint(self.store, connection, prepared, snapshot, before_storage)
            return record

    def _continued_checkpoint(
        self,
        connection: Connection,
        chain: Any,
        row: Any,
        task: dict[str, Any],
        snapshot: CheckpointSnapshot,
        content: bytes,
        reference: dict[str, str],
    ) -> SavedCheckpoint:
        """Save a continued job's checkpoint as one W2 ``checkpoint_saved`` change.

        Runs under the storage lock of ``_checkpoint``. A checkpoint already saved
        by an exact retry or a concurrent caller is returned without a second
        charge or a renewed clock; its own relay is published before the
        acknowledgement. Custody holds metadata only, never the state bytes.
        """
        record = snapshot.record
        identifier = UUID(record["checkpointId"])
        key = checkpoint_change_key(identifier)
        existing = (
            connection.execute(
                text(
                    "SELECT c.*,p.content FROM control.worker_checkpoints c "
                    "LEFT JOIN payload.worker_checkpoints p USING(checkpoint_id) "
                    "WHERE c.checkpoint_id=:id"
                ),
                {"id": identifier},
            )
            .mappings()
            .one_or_none()
        )
        if existing is not None:
            relays = self.store.session.relays(connection, "worker_checkpoints", identifier)
            if (
                len(relays) != 1
                or relays[0].capsule.plan.changeId != str(key)
                or not isinstance(relays[0].capsule.after, CheckpointState)
            ):
                raise ServiceFault("checkpoint_evidence_conflict", 409)
            verify_saved_checkpoint(relays[0].capsule.after, existing)
            if existing["content"] is None or datetime.now(UTC) >= min(
                existing["delete_by"], snapshot.delete_by
            ):
                raise ServiceFault("checkpoint_unavailable", 409)
            return SavedCheckpoint(dict(existing["record"]), key)
        head = continued_head(self.store, connection, chain, UUID(str(row["job_id"])))
        latest = head.capsule.after
        if not isinstance(latest, JobChannelState):
            raise ServiceFault("worker_session_evidence_conflict", 409)
        verify_continued_row(latest, row, task["record"])
        root, parent = chain.link()
        prepared = self.store.session.prepare(
            connection, "checkpoint_saved", identifier, key, None, root=root, parent_hash=parent
        )
        if prepared is None:
            raise ServiceFault("journal_profile_required")
        check_disk(connection, dispatch=True)
        bind_change_quota(connection, prepared)
        charge(connection, CHECKPOINT_CONTROL_BYTES, len(content))
        _insert_checkpoint(connection, task, UUID(str(row["job_id"])), snapshot, reference, content)
        saved = (
            connection.execute(
                text("SELECT * FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
                {"id": identifier},
            )
            .mappings()
            .one()
        )
        self.store.session.save(
            connection,
            prepared,
            checkpoint_state(
                saved,
                row["job"]["generation"],
                CHECKPOINT_CONTROL_BYTES + len(content),
                # Decision 40: bind the facts the K4 removal joins exactly.
                state_bytes=len(content),
                provider_agent_id=self.store.settings.instance_id,
                # Decision 53: bind the registration K1 must still match.
                handler_sha256=snapshot.handler_sha256,
            ),
        )
        return SavedCheckpoint(record, key)

    def reconcile_stopped(self, job_id: UUID, outcome: ProcessOutcome) -> None:
        """Publish trusted original-job stopping before acknowledgement or capacity reuse.

        Only an installed supervisor adapter can supply this observation. A lost
        process, expired lease or peer assertion is never stopping evidence.
        """
        self.enabled()
        if outcome.execution not in {"stopped", "not_started"} or not outcome.worker_instance:
            raise ServiceFault("supervisor_stop_unknown", 409)
        proposal = self._reconcile_stopped(job_id, outcome, None)
        if isinstance(proposal, ContinuedChange):
            # W5 on a continued job, or an exact retry of it: publish the one
            # committed change before acknowledgement or capacity reuse.
            self.store.session.publish(proposal.key)
        elif isinstance(proposal, StopProposal):
            prepared = reserve_stop(proposal)
            self._reconcile_stopped(job_id, outcome, prepared)
            publish_stop(self.store, job_id)
        elif proposal is True:
            # Exact retries of already committed source SQL still owe their
            # original independent terminal publication before acknowledgement.
            publish_stop(self.store, job_id)

    def _reconcile_stopped(
        self, job_id: UUID, outcome: ProcessOutcome, prepared: PreparedStop | None
    ) -> StopProposal | ContinuedChange | bool | None:
        """Repeat the lost-job/request/coordinator CAS around independent custody."""
        with self.store.pools.ordinary.begin() as connection:
            generation = self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.work.policy._lock_authority(connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": job_id},
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("not_found", 404)
            captured = require_work_profile(self.store, connection)
            continued = continued_chain(self.store, connection, job_id) if captured else None
            if row["job"]["state"] == "stopped":
                if continued is not None:
                    return self._reconciled_retry(connection, row, outcome)
                if captured:
                    authenticate_reconciled_stop(self.store, connection, job_id, outcome)
                    return True
                return None
            if row["job"]["state"] != "lost" or row["session_active"]:
                raise ServiceFault("job_not_interrupted", 409)
            task, request = self.workers._task(connection, row["task_id"])
            if continued is not None:
                if prepared is not None:
                    raise ServiceFault("worker_stop_plan_stale", 409)
                return self._reconcile_continued(connection, continued, row, task, request, outcome)
            proposal = propose_reconciled_stop(
                self.store,
                connection,
                row,
                task,
                request,
                outcome,
                self.workers.holder,
                generation,
                prepared,
            )
            if proposal is None and self.work.accounting.active(connection):
                # A known stop alone cannot refund an uncaptured running hold.
                raise ServiceFault("journal_profile_required")
            if proposal is not None and prepared is None:
                return proposal
            if prepared is not None:
                bind_quota_owner(
                    connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256
                )
            before_capacity = (
                connection.execute(text("SELECT * FROM control.work_capacity WHERE singleton"))
                .mappings()
                .one()
            )
            plan = prepared.proposal.plan if prepared else None
            pending, decision = self._apply_reconciled_stop(
                connection,
                row,
                task,
                request,
                outcome,
                observation_id=UUID(prepared.proposal.plan.stopEvidenceId) if prepared else None,
                decision_id=UUID(plan.recoveryDecisionId)
                if isinstance(plan, WorkerReconcileStopPlan)
                else None,
            )
            if prepared is not None:
                retain_stop(
                    self.store,
                    connection,
                    prepared,
                    task,
                    WorkerCapacity(
                        pending=before_capacity["pending"],
                        running=before_capacity["running"],
                        returnReserved=before_capacity["return_reserved"],
                    ),
                    returned_pending=pending,
                    recovery_decision=decision,
                )
            return None

    def _apply_reconciled_stop(
        self,
        connection: Connection,
        row: Any,
        task: dict[str, Any],
        request: dict[str, Any],
        outcome: ProcessOutcome,
        *,
        observation_id: UUID | None,
        decision_id: UUID | None,
    ) -> tuple[bool, dict[str, Any]]:
        """Record trusted stopping of a lost job, move capacity and decide conservatively.

        Shared by ticket 31's first-job reconciliation and ticket 47 W5. It never
        relaunches: the retained decision waits for a validated checkpoint.
        """
        self.work._advance_task(connection, task)
        now = timestamp(datetime.now(UTC))
        self.workers._revoke(
            connection,
            dict(row),
            "stopped",
            now,
            outcome.worker_instance,
            never_started=outcome.execution == "not_started",
            observation_id=observation_id,
        )
        pending = (
            task["record"]["lifecycle"] == "open"
            and task["record"]["cancellation"]["state"] == "none"
        )
        connection.execute(
            text(
                "UPDATE control.work_capacity SET running=running-1,"
                "return_reserved=return_reserved-1,pending=pending+:pending WHERE singleton"
            ),
            {"pending": int(pending)},
        )
        request["reserved"] = pending
        self.work._save(connection, request)
        task["record"]["executionObservation"].update(state="stopped", observedAt=now)
        task["record"].update(revision=task["record"]["revision"] + 1, updatedAt=now)
        self.work._save_task(connection, task)
        self.work.cancellation.confirm(connection, task)
        decision = self.decision(
            connection,
            task,
            "wait_for_evidence",
            "checkpoint_required",
            decision_id=decision_id,
        )
        return pending, decision

    def _reconcile_continued(
        self,
        connection: Connection,
        chain: Any,
        row: Any,
        task: dict[str, Any],
        request: dict[str, Any],
        outcome: ProcessOutcome,
    ) -> ContinuedChange:
        """W5: reconcile an interrupted continued job as one ``job_stop_reconciled`` change.

        I4: the chain head must be the job's published ``job_interrupted``
        record and the lost row must be exactly its after-state (same
        generation, session and original ``revokedAt``). A pending or gapped
        interruption denies with ``journal_capture_pending`` and keeps holds.
        After a planned stop closed that gap, the stop extends the signed
        channel instead, if the row differs from it only by its revocation.
        """
        if (
            outcome.execution not in {"stopped", "not_started"}
            or not outcome.worker_instance
            or row["session"]["state"] != "revoked"
            or request["reserved"]
            or request["decision"].get("decision") != "accepted"
            or request["decision"].get("taskRef") != task["record"]["taskRef"]
            or str(request["request_id"]) != row["job"]["context"]["requestId"]
            or request["requester_id"] != task["requester_id"]
        ):
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        job_id = UUID(str(row["job_id"]))
        prepared = begin_job_change(
            self.store,
            connection,
            chain,
            "job_stop_reconciled",
            row,
            task["record"],
            read_capacity(connection, lock=True),
            head_operations=("job_interrupted",),
            head_key=interrupt_key(job_id, row["job"]["generation"], row["session"]["sessionId"]),
        )
        bind_change_quota(connection, prepared)
        self._apply_reconciled_stop(
            connection,
            row,
            task,
            request,
            outcome,
            observation_id=stop_evidence_id(job_id, row["job"]["generation"]),
            decision_id=derived_identity(prepared.key, "reconciled-decision"),
        )
        complete_job_change(self.store, connection, prepared)
        return ContinuedChange(prepared.key, "job_stop_reconciled", row["task_id"])

    def _reconciled_retry(
        self, connection: Connection, row: Any, outcome: ProcessOutcome
    ) -> ContinuedChange:
        """Authenticate an exact retry of a committed W5 without repeating its SQL."""
        job_id = UUID(str(row["job_id"]))
        key = change_key(
            job_id, "job_stop_reconciled", row["job"]["generation"], row["session"]["sessionId"]
        )
        relay = committed_change(self.store, connection, job_id, key)
        if relay is None:
            # The job stopped through another transition (W3/W4).
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        after = relay.capsule.after
        instance = (
            None
            if outcome.execution == "not_started" or outcome.worker_instance is None
            else hashlib.sha256(outcome.worker_instance.encode()).hexdigest()
        )
        if (
            relay.capsule.plan.operation != "job_stop_reconciled"
            or not isinstance(after, JobChannelState)
            or after.stopEvidence is None
            or after.stopEvidence.state
            != ("never_started" if outcome.execution == "not_started" else "stopped")
            or after.stopEvidence.workerInstanceSha256 != instance
        ):
            raise ServiceFault("worker_reconciliation_evidence_conflict", 409)
        if relay.terminal is not None:
            require_continued_stop(self.store, connection, job_id)
        return ContinuedChange(key, "job_stop_reconciled", row["task_id"])

    def _bound_reconciliation_source(
        self,
        connection: Connection,
        action: UUID,
        adapter_ref: dict[str, str],
        parameters_sha256: str,
        observed_at: datetime,
        *,
        captured: bool,
    ) -> dict[str, Any]:
        """Authenticate the installed adapter and exact spent source action under lock."""
        self.work.fence(connection, None)
        self.work.policy._lock_authority(connection)
        broker = self.workers.broker
        row = broker._control_row(connection, action)
        broker.registry.resolve(adapter_ref)
        if row["claim_id"] is None or observed_at < row["claimed_at"]:
            raise ServiceFault("reconciliation_binding_changed", 409)
        original = (
            ActionClaimCapture(broker).committed_binding(connection, row) if captured else None
        )
        if original is not None:
            matches = (digest(adapter_ref), parameters_sha256) == (
                original.adapterSha256,
                original.parametersSha256,
            )
        else:
            record, _, _ = broker._read(connection, action)
            matches = (record.intent.get("adapterRef"), record.intent.get("parametersSha256")) == (
                adapter_ref,
                parameters_sha256,
            )
        if not matches:
            raise ServiceFault("reconciliation_binding_changed", 409)
        return row

    def reconcile_action(
        self,
        action_id: UUID,
        adapter_ref: dict[str, str],
        parameters_sha256: str,
        receipt: dict[str, Any],
    ) -> None:
        """Record an installed adapter's authoritative observation, never resend the action.

        The caller is a trusted compatibility adapter which queried the original
        destination/principal scope using the original action identity. Arbitrary
        HTTP success is insufficient. This seam is unavailable to wire callers;
        uncertain responses cannot be upgraded to known effects by worker data.
        Original broker responses and dispatch claims remain intact.
        """
        self.enabled()
        validate_record("ActionReceipt", receipt)
        encoded = rfc8785.dumps(receipt)
        observed_at = datetime.fromisoformat(receipt["observedAt"])
        if (
            receipt["actionId"] != str(action_id)
            or receipt["agentId"] != self.store.settings.instance_id
            or receipt["effectState"] == "unknown"
            or observed_at > datetime.now(UTC)
            or not receipt["evidenceRefs"]
            or len(encoded) > 4096
        ):
            raise ServiceFault("reconciliation_unavailable", 409)
        legacy_operation = uuid5(action_id, "action-reconciliation")
        change_id = action_change_id(action_id, "effect_reconciled")
        changes = self.store.actions
        broker = self.workers.broker
        with self.store.pools.ordinary.begin() as connection:
            captured = changes.active(connection)
            if captured:
                self._bound_reconciliation_source(
                    connection,
                    action_id,
                    adapter_ref,
                    parameters_sha256,
                    observed_at,
                    captured=True,
                )
        if captured:
            # Complete existing immutable transport relays after the installed
            # adapter authenticates the action. No worker session or send is needed.
            publish_broker_history(broker, action_id)
            ActionClaimCapture(broker).publish_existing(action_id)
            ActionObservationCapture(broker).publish_existing(action_id)
        with self.store.pools.ordinary.begin() as connection:
            row = self._bound_reconciliation_source(
                connection,
                action_id,
                adapter_ref,
                parameters_sha256,
                observed_at,
                captured=captured,
            )
            if changes.active(connection) != captured:
                raise ServiceFault("journal_capture_pending")
            parent_hash = (
                require_action_publication(self.store, connection, action_id) if captured else None
            )
            prior = connection.execute(
                text(
                    "SELECT receipt,request_sha256,recovery_change_id "
                    "FROM control.action_reconciliations WHERE action_id=:id"
                ),
                {"id": action_id},
            ).one_or_none()
            if prior is not None:
                if prior.receipt != receipt or prior.request_sha256 != row["request_sha256"]:
                    raise ServiceFault("conflict", 409)
                operation = prior.recovery_change_id or legacy_operation
                publish_storage_quota_after_commit(self.store, connection, operation)
                if prior.recovery_change_id not in (None, change_id):
                    raise ServiceFault("journal_capture_pending")
            if prior is not None and prior.recovery_change_id is not None:
                prepared = None
            elif captured:
                if changes.has_event(connection, change_id):
                    raise ServiceFault("journal_capture_pending")
                plan = broker_observation_plan(
                    row,
                    "effect_reconciled",
                    receipt,
                    preexisting=True,
                    claim_record_hash=parent_hash,
                    adapter_sha256=digest(adapter_ref),
                    parameters_sha256=parameters_sha256,
                )
                bind_quota_owner(connection, change_id, digest(receipt))
                prepared = changes.prepare(connection, plan)
                if prepared is None:
                    raise ServiceFault("journal_capture_pending")
            else:
                prepared = None
            if prior is None:
                bind_quota_owner(connection, legacy_operation, digest(receipt))
                charge(connection, 4096, 0)
                connection.execute(
                    text(
                        "INSERT INTO control.action_reconciliations "
                        "(action_id,request_sha256,receipt,recovery_change_id) "
                        "VALUES (:id,:sha,CAST(:receipt AS jsonb),:change)"
                    ),
                    {
                        "id": action_id,
                        "sha": row["request_sha256"],
                        "receipt": encoded.decode(),
                        "change": change_id if prepared is not None else None,
                    },
                )
            elif prepared is not None:
                connection.execute(
                    text(
                        "UPDATE control.action_reconciliations SET recovery_change_id=:change "
                        "WHERE action_id=:id"
                    ),
                    {"id": action_id, "change": change_id},
                )
            if prepared is not None:
                changes.record(connection, prepared, broker_receipt_digest(row, receipt))
        if captured:
            changes.publish(change_id)
            with self.store.pools.control.begin() as connection:
                current = broker._control_row(connection, action_id)
                marker = connection.execute(
                    text(
                        "SELECT recovery_change_id FROM control.action_reconciliations "
                        "WHERE action_id=:id AND request_sha256=:sha "
                        "AND receipt=CAST(:receipt AS jsonb)"
                    ),
                    {
                        "id": action_id,
                        "sha": current["request_sha256"],
                        "receipt": encoded.decode(),
                    },
                ).scalar_one_or_none()
                require_effect_reconciliation(self.store, connection, current, receipt, marker)

    def decision(
        self,
        connection: Connection,
        task: dict[str, Any],
        mode: str,
        reason: str,
        *,
        decision_id: UUID | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        """Retain a bounded decision without changing task terms or observations."""
        # These controls outlive private explanations; installed callers may
        # select only a fixed observation rather than retain arbitrary content.
        if (mode, reason) not in {
            ("wait_for_evidence", "checkpoint_required"),
            ("continue_checkpoint", "validated_continuation"),
        }:
            raise ServiceFault("invalid_request", 400)
        terms = task["record"]["acceptedTerms"]
        now = datetime.now(UTC)
        record = dict(
            decisionId=str(decision_id or uuid4()),
            agentId=self.store.settings.instance_id,
            taskRef=task["record"]["taskRef"],
            operationId=terms["operationId"],
            originalRequestId=terms["requestId"],
            mode=mode,
            safetyBasis="reconciled" if mode == "continue_checkpoint" else "unknown",
            decidedAt=timestamp(now),
            originalCompleteBy=terms["completeBy"],
            evidenceRefs=[],
            reason=reason,
            **fields,
        )
        validate_record("RecoveryDecision", record)
        charge(connection, 4096, 0)
        connection.execute(
            text(
                "INSERT INTO control.recovery_decisions "
                "VALUES (:id,:task,CAST(:record AS jsonb),:now)"
            ),
            {
                "id": UUID(record["decisionId"]),
                "task": task["task_id"],
                "record": rfc8785.dumps(record).decode(),
                "now": now,
            },
        )
        return record

    def continue_checkpoint(self, task: UUID, checkpoint: UUID, profile: CheckpointProfile) -> Any:
        """Prepare one new supervised job atomically, preserving this execution attempt."""
        self.enabled()
        return self.workers.prepare(task, recovery=CheckpointLaunch(self, checkpoint, profile))

    def read(self, identity: AuthenticatedIdentity, task_id: UUID) -> dict[str, Any]:
        """Owner inspection needs current identity; a task identifier grants nothing."""
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            self.workers._task(connection, task_id)
            record = connection.execute(
                text(
                    "SELECT record FROM control.recovery_decisions "
                    "WHERE task_id=:task ORDER BY created_at DESC,decision_id DESC LIMIT 1"
                ),
                {"task": task_id},
            ).scalar_one_or_none()
            if record is not None:
                validate_record("RecoveryDecision", record)
                return dict(record)
            raise ServiceFault("not_found", 404)


@dataclass(frozen=True)
class CheckpointLaunch:
    """Internal launch plan revalidated in the same transaction as the new job intent."""

    recovery: ExecutionRecovery
    checkpoint: UUID
    profile: CheckpointProfile

    def validate(
        self, connection: Connection, task: dict[str, Any], handler: WorkerHandler
    ) -> tuple[dict[str, Any], Any]:
        """Check retained state, original identities, ledger and trusted stopping."""
        self.recovery.enabled()
        row = (
            connection.execute(
                text("SELECT * FROM control.worker_jobs WHERE task_id=:task FOR UPDATE"),
                {"task": task["task_id"]},
            )
            .mappings()
            .one_or_none()
        )
        if row is None or row["job"]["state"] != "stopped" or row["session_active"]:
            raise ServiceFault("supervisor_stop_unknown", 409)
        old = dict(row)
        validate_record("WorkerJob", old["job"])
        validate_record("JobSessionRecord", old["session"])
        evidence_ref = old["job"].get("supervisorEvidenceRef")
        evidence = (
            None
            if evidence_ref is None
            else connection.execute(
                text("SELECT record FROM control.worker_evidence WHERE observation_id=:id"),
                {"id": UUID(evidence_ref["artifactId"])},
            ).scalar_one_or_none()
        )
        if (
            evidence is None
            or any(evidence[key] != old["job"][key] for key in ("jobId", "agentId", "generation"))
            or evidence["supervisorId"] != str(old["holder"])
            or evidence["state"] not in {"stopped", "yielded", "never_started"}
            # K2: a captured continuation needs a real stop observation; no
            # installed producer records ``yielded``.
            or (
                evidence["state"] == "yielded"
                and require_work_profile(self.recovery.store, connection)
            )
        ):
            raise ServiceFault("supervisor_stop_unknown", 409)
        require_not_quarantined(connection, "worker_checkpoints", str(self.checkpoint))
        require_checkpoint_publication(self.recovery.store, connection, self.checkpoint)
        checkpoint = (
            connection.execute(
                text(
                    "SELECT c.*,p.content FROM control.worker_checkpoints c "
                    "LEFT JOIN payload.worker_checkpoints p USING(checkpoint_id) "
                    "WHERE c.checkpoint_id=:id FOR UPDATE OF c"
                ),
                {"id": self.checkpoint},
            )
            .mappings()
            .one_or_none()
        )
        reference = self.profile.reference()
        if (
            checkpoint is None
            or checkpoint["consumed"]
            or checkpoint["task_id"] != task["task_id"]
            or checkpoint["job_id"] != old["job_id"]
            or checkpoint["content"] is None
            or datetime.now(UTC) >= checkpoint["delete_by"]
        ):
            raise ServiceFault("checkpoint_unavailable", 409)
        record = checkpoint["record"]
        validate_record("CheckpointRecord", record)
        until = self.recovery.workers.output_expiry(
            connection,
            task,
            "knowledge",
            datetime.fromisoformat(record["createdAt"]),
            checkpoint["delete_by"],
            tuple(checkpoint["source_ids"]),
        )
        if datetime.now(UTC) >= until:
            raise ServiceFault("checkpoint_unavailable", 409)
        require_recorded_bound(connection, self.checkpoint)
        content = bytes(checkpoint["content"])
        ledger, refs = self.recovery.ledger(connection, task["task_id"])
        if (
            record["stateSha256"] != hashlib.sha256(content).hexdigest()
            or record["validation"] != "validated"
            or record["checkpointId"] != str(self.checkpoint)
            or record["agentId"] != self.recovery.store.settings.instance_id
            or record["stateRef"]
            != {
                "ownerAgentId": self.recovery.store.settings.instance_id,
                "artifactId": str(self.checkpoint),
            }
            or record["jobId"] != str(old["job_id"])
            or record["taskRef"] != task["record"]["taskRef"]
            or record["operationId"] != old["job"]["context"]["operationId"]
            or old["job"]["contractRef"] != task["record"]["acceptedTerms"]["capabilityRef"]
            or old["job"]["context"]["taskRef"] != task["record"]["taskRef"]
            or any(
                old["job"]["context"][key] != task["record"]["acceptedTerms"][key]
                for key in ("operationId", "rootGoalRef", "requestId", "completeBy")
            )
            or old["session"]["state"] != "revoked"
            or record["handlerRef"] != old["job"]["handlerRef"]
            or record["handlerRef"] != handler.registration["handlerRef"]
            or record["handlerRef"] != self.profile.handler_ref
            or record["validatorRef"] != reference
            or checkpoint["profile_sha256"] != reference["sha256"]
            or checkpoint["input_sha256"] != digest(task["input"])
            or checkpoint["ledger_sha256"] != ledger
            or record["actionReceiptRefs"] != refs
        ):
            raise ServiceFault("checkpoint_incompatible", 409)
        state = decode_value(content)
        value = {"input": task["input"], "checkpoint": state}
        return old, value

    def continuation(
        self,
        connection: Connection,
        task: dict[str, Any],
        old: dict[str, Any],
        handler: WorkerHandler,
        capacity: Any,
        complete_by: str,
    ) -> ContinuationFacts:
        """Bind K1 to the published previous stop, checkpoint creation and bounds (K2).

        Call after ``validate`` in the same transaction, under the storage and
        capacity locks. The previous job's stop must be published (ticket 31's
        stop/return/reconcile for a first job, or W3/W4/W5 for a continued job)
        and no session change of it may be pending or gapped. The checkpoint's
        published creation (ticket 31 or W2) must bind the current input,
        ledger, profile, handler and action receipt references (decision 10).
        Both creation kinds must bind the handler registration digest
        (decision 53): a W2 creation without it is refused, never skipped.
        """
        store = self.recovery.store
        old_job = UUID(str(old["job_id"]))
        chain = continued_chain(store, connection, old_job)
        if chain is None:
            stop_hash = stop_record_hash(store, connection, old_job)
            # An interruption of the first job must itself be published.
            job_root(store, connection, old_job).require_published()
        else:
            stop_hash = continued_stop(store, connection, chain, old).record_hash
        creation = checkpoint_creation(store, connection, self.checkpoint)
        record = connection.execute(
            text("SELECT record FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
            {"id": self.checkpoint},
        ).scalar_one()
        ledger, refs = self.recovery.ledger(connection, task["task_id"])
        reference = self.profile.reference()
        handler_sha256 = digest(handler.registration)
        if (
            creation.job_id != str(old_job)
            or creation.state_sha256 != record["stateSha256"]
            or creation.input_sha256 != digest(task["input"])
            or creation.ledger_sha256 != ledger
            or creation.profile_sha256 != reference["sha256"]
            or creation.action_receipt_refs_sha256 != digest(refs)
            or creation.handler_sha256 is None
            or creation.handler_sha256 != handler_sha256
        ):
            raise ServiceFault("checkpoint_incompatible", 409)
        try:
            return ContinuationFacts(
                previousJobId=str(old_job),
                previousGeneration=old["job"]["generation"],
                previousStopRecordHash=stop_hash,
                checkpointId=str(self.checkpoint),
                checkpointCreationRecordHash=creation.record_hash,
                stateSha256=record["stateSha256"],
                inputSha256=creation.input_sha256,
                ledgerSha256=ledger,
                profileSha256=reference["sha256"],
                handlerSha256=handler_sha256,
                actionReceiptRefsSha256=digest(refs),
                attemptId=old["job"]["attemptId"],
                previousCompleteBy=old["job"]["completeBy"],
                completeBy=complete_by,
                beforeCapacity=capacity_facts(capacity),
            )
        except ValidationError:
            # A later bound than the previous job's is refused, never extended.
            raise ServiceFault("checkpoint_incompatible", 409) from None

    def validate_state(self, value: Any) -> None:
        """Run bounded schema workers without holding the coordinator/storage locks."""
        validate_schemas([self.profile.state_schema])
        validate_instance(self.profile.state_schema, value["checkpoint"])

    def commit(
        self,
        connection: Connection,
        task: dict[str, Any],
        old: dict[str, Any],
        *,
        decision_id: UUID | None = None,
    ) -> None:
        """Archive the old closed job and consume state in the new launch transaction.

        Schema 80 replaces the task's job identity only after this identical
        ``stopped``/``revoked`` archive. ``decision_id`` keeps a captured
        continuation's decision identity stable across exact retries.
        """
        connection.execute(
            text(
                "INSERT INTO control.worker_history "
                "VALUES (:job,:task,CAST(:record AS jsonb),CAST(:session AS jsonb))"
            ),
            {
                "job": old["job_id"],
                "task": task["task_id"],
                "record": rfc8785.dumps(old["job"]).decode(),
                "session": rfc8785.dumps(old["session"]).decode(),
            },
        )
        connection.execute(
            text("UPDATE control.worker_checkpoints SET consumed=true WHERE checkpoint_id=:id"),
            {"id": self.checkpoint},
        )
        self.recovery.decision(
            connection,
            task,
            "continue_checkpoint",
            "validated_continuation",
            checkpointRef={
                "ownerAgentId": self.recovery.store.settings.instance_id,
                "artifactId": str(self.checkpoint),
            },
            supervisorEvidenceRef=old["job"]["supervisorEvidenceRef"],
            checkRef=self.profile.reference(),
            decision_id=decision_id,
        )
