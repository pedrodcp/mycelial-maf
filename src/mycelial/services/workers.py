"""Dispatch owner-activated trusted processes under durable, expiring job authority.

The scheduler observes prerequisites independently of bounded local executors.
Only the installed recovery seam may continue a validated checkpoint. Lost work
keeps its reservations; restart never repeats an uncertain launch.
"""

from __future__ import annotations

import copy
import hashlib
import os
import secrets
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.broker import OperationRegistry
from mycelial.broker_http import BrokerHttp
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.launcher import InstalledContainer
from mycelial.launcher_http import LauncherClient, RestrictedProcess
from mycelial.schema_validation import validate_instance
from mycelial.services.broker import BrokerContext, ProtectedBroker
from mycelial.services.contracts import validate_record
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.peer_access import require_peer
from mycelial.services.received_artifacts import ReceivedArtifacts, ReceivedInput
from mycelial.services.recovery_continued_jobs import (
    ContinuedChange,
    ContinuedJob,
    begin_job_change,
    bind_change_quota,
    complete_job_change,
    continuation_identities,
    continued_chain,
    read_capacity,
    replacement_session_id,
    stop_evidence_id,
)
from mycelial.services.recovery_journal import WorkerCapacity
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    capture_unavailable,
    complete_record,
    mark_record_gap,
    optional_capture_gap,
    prepare_records,
    publish_records,
    record_clock,
    require_record,
    verify_record_transaction,
)
from mycelial.services.recovery_session_change_types import CapacityFacts
from mycelial.services.recovery_session_changes import (
    PUBLICATION_SECONDS,
    PreparedSession,
    bind_session_quota,
)
from mycelial.services.recovery_work import require_work_profile
from mycelial.services.recovery_worker_checkpoint import publish_pending_checkpoint
from mycelial.services.recovery_worker_interruption import (
    INTERRUPT_BATCH,
    INTERRUPT_PAGES,
    JOB_FAMILY,
    capacity_facts,
    interrupt_key,
    job_channel_state,
)
from mycelial.services.recovery_worker_launch import (
    LaunchProposal,
    PreparedLaunch,
    job_root,
    propose_launch,
    publish_launch,
    publish_pending_launch,
    require_launch_publication,
    reserve_launch,
    retain_launch,
)
from mycelial.services.recovery_worker_session import (
    PreparedReplacement,
    ReplacementProposal,
    propose_replacement,
    publish_pending_replacement,
    publish_replacements,
    reserve_replacement,
    retain_replacement,
)
from mycelial.services.recovery_worker_stop import (
    PreparedStop,
    StopProposal,
    propose_return,
    propose_stop,
    publish_pending_stop,
    publish_stop,
    require_capacity_publication,
    reserve_stop,
    retain_stop,
)
from mycelial.services.registered_bindings import require_journal
from mycelial.services.restore_gate import require_restored_class
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.scheduling import WorkScheduler
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.work import WorkStore, timestamp
from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler
from mycelial.services.worker_launch_controls import LaunchStorage
from mycelial.trusted_process import (
    STAGING_MARGIN_BYTES,
    ArtifactSource,
    ProcessOutcome,
    StagedInput,
    StagingBudget,
    TrustedProcess,
    WorkerNotStarted,
    remove_job_root,
)
from mycelial.worker_channel import OUTPUT_BYTES
from mycelial.worker_limits import ARTIFACT_INPUT_BYTES

if TYPE_CHECKING:
    from mycelial.services.recovery import CheckpointLaunch


# Contract maximum for one job's staged artifact input.
MAX_ARTIFACT_INPUT_BYTES = ARTIFACT_INPUT_BYTES
# A task page ends early at one of these limits, below the client's own limits.
PAGE_SECONDS = 5
PAGE_BYTES = 786432


def _json_path(value: Any, *keys: str) -> Any:
    """Follow object keys through untrusted JSON; any non-object step yields None."""
    for key in keys:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    return value


def _ref_key(reference: dict[str, Any]) -> bytes:
    """Canonical identity of one artifact reference for set comparison."""
    return rfc8785.dumps(reference)


def _request_constraints(request: dict[str, Any]) -> dict[str, Any]:
    """Return the accepted request's constraints, validated at acceptance, or ``{}``.

    The provider checks them against the contract's ``supportedConstraints``
    before accepting the task, so the handler receives only permitted limits.
    """
    constraints = _json_path(request.get("message"), "payload", "constraints")
    return dict(constraints) if isinstance(constraints, dict) else {}


@dataclass(frozen=True, repr=False)
class WorkerSession:
    """Keep opaque channel authority in the runtime, never in worker JSON or logs."""

    job_id: UUID
    token: str
    generation: int
    coordinator_generation: int


@dataclass(frozen=True)
class _InterruptionStep:
    """One mandatory interruption between its reserved intent and its relay or gap.

    ``prepared`` is ``None`` only when the closed facts or the job root could
    not be represented; that interruption still commits and leaves a gap.
    """

    job_id: UUID
    key: UUID
    prepared: PreparedSession | None
    capacity: CapacityFacts | None


class WorkerStore:
    """Persist launch intent before process creation and retain observed outcomes."""

    def __init__(
        self,
        work: WorkStore,
        catalog: WorkerCatalog,
        *,
        launcher: LauncherClient | None = None,
        input_refs: Callable[[Connection, dict[str, Any]], tuple[dict[str, Any], ...]]
        | None = None,
        received: ReceivedArtifacts | None = None,
        staging_root: Path | None = None,
    ) -> None:
        """Bind one runtime incarnation to a finite installed catalog; default broker denies.

        ``received`` and ``staging_root`` enable staged artifact input (ticket
        55). With ``received`` installed, every requester-owned, digest-pinned
        reference in a task's input is a required received input. Staged copies
        live under the operator-provisioned private ``staging_root``.
        """
        self.work, self.store, self.catalog = work, work.store, catalog
        self.input_refs = input_refs
        self.received, self.staging_root = received, staging_root
        # Job roots this process is still inside; the sweep never touches them,
        # even if the job's session was revoked meanwhile.
        self.running_roots: set[str] = set()
        self.running_lock = threading.Lock()
        if received is not None and staging_root is None:
            raise ValueError("artifact_staging_root_required")
        # Per-agent staged-input budget: concurrent transfers x 64 MiB (decision 2).
        self.staging = (
            StagingBudget(
                staging_root,
                received.artifacts.limits.concurrent * MAX_ARTIFACT_INPUT_BYTES,
                margin=STAGING_MARGIN_BYTES,
            )
            if received is not None and staging_root is not None
            else None
        )
        self.holder = uuid4()
        self.broker: ProtectedBroker = ProtectedBroker(
            self.store,
            OperationRegistry(()),
            BrokerHttp(),
            authority=work.authority,
            context_authority=self.context,
            worker_sessions=True,
        )
        self.runner = TrustedProcess(staging_root)
        # Physical executor capacity is independent of desired durable limits.
        # No queued capability job can borrow the control executor or DB pool.
        self.executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="capability")
        self.executions: set[Future[None]] = set()
        self.scheduler = WorkScheduler(self)
        self.restricted = RestrictedProcess(launcher) if launcher is not None else None

    def _task(self, connection: Connection, task_id: UUID) -> tuple[dict[str, Any], dict[str, Any]]:
        sender = connection.execute(
            text("SELECT requester_id FROM control.work_tasks WHERE task_id=:task"),
            {"task": task_id},
        ).scalar_one_or_none()
        if sender is None:
            raise ServiceFault("not_found", 404)
        task = self.work._task_row(connection, sender, task_id)
        return task, self.work._load(connection, sender, task["request_id"])

    def _requirements(
        self,
        connection: Connection,
        task: dict[str, Any],
        request: dict[str, Any],
        *,
        pinned: bool,
    ) -> tuple[WorkerHandler, dict[str, Any]]:
        self.work._advance_task(connection, task)
        view, now = task["record"], datetime.now(UTC)
        terms = view["acceptedTerms"]
        if view["cancellation"]["state"] != "none":
            raise ServiceFault("task_stop_requested", 403)
        if (
            view["lifecycle"] != "open"
            or not task["input_received"]
            or now >= datetime.fromisoformat(terms["completeBy"])
            or task["input_delete_by"] is None
            or task["input_collected_at"] is None
            or now >= task["input_delete_by"]
            or task["contract"] is None
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        identity = self.work._identity(request)
        require_peer(
            self.store, connection, identity, "peer:work:request", agent=str(task["requester_id"])
        )
        self.store.check_clock(connection)
        check_disk(connection, dispatch=True)
        contract = self.work.contracts.select(terms["capabilityRef"], new=False)
        if dict(contract.definition.publication()["body"]) != task["contract"]:
            raise ServiceFault("contract_unavailable", 403)
        handler = self.catalog.select(terms["capabilityRef"])
        registration = self.work.policy.require_definition(
            connection,
            "custom_handler",
            handler.registration["handlerRef"],
            pinned=pinned,
        )
        if registration != handler.registration or any(
            registration[key] != task["contract"][key] for key in ("inputSchema", "outputSchema")
        ):
            raise ServiceFault("handler_contract_mismatch", 403)
        limits = self.work.continuation(connection, task)
        return handler, limits

    def _registered_inputs(
        self,
        connection: Connection,
        task: dict[str, Any],
        references: tuple[dict[str, Any], ...] | None = None,
    ) -> tuple[tuple[dict[str, Any], ...], datetime | None]:
        """Pin registered bytes to actual accepted input, never mint authority from worker JSON.

        The optional resolver is installed trusted code. It must perform only
        bounded local reads in the supplied transaction, not ingestion or I/O.
        Pure capability jobs need no registered action parameters and keep an
        empty reference set. Their protected actions consequently fail closed.
        """
        if references is None:
            references = () if self.input_refs is None else self.input_refs(connection, task)
        if not isinstance(references, tuple) or len(references) > 16:
            raise ServiceFault("invalid_input_references", 400)
        encoded = rfc8785.dumps(task["input"])
        required: set[bytes] = set()
        provenance = task["provenance"]
        bindings = (
            (provenance["request"], provenance["input"])
            if "request" in provenance
            else (provenance,)
        )
        for binding in bindings:
            required.update(rfc8785.dumps(origin) for origin in binding["originRefs"])
        seen: set[bytes] = set()
        bound = None
        copies = []
        for reference in references:
            validate_record("ArtifactRef", reference)
            identity = rfc8785.dumps(reference)
            if identity in seen or reference["ownerAgentId"] != self.store.settings.instance_id:
                raise ServiceFault("invalid_input_references", 403)
            seen.add(identity)
            retained = OriginStore(self.store).load(connection, UUID(reference["artifactId"]))
            if (
                not retained.control_retention_allowed
                or retained.data != encoded
                or reference.get("sha256") != hashlib.sha256(encoded).hexdigest()
                or not required.issubset(
                    {rfc8785.dumps(origin) for origin in retained.retention["originRefs"]}
                )
            ):
                raise ServiceFault("input_reference_mismatch", 403)
            until = datetime.fromisoformat(retained.retention["deleteBy"])
            bound = until if bound is None else min(bound, until)
            copies.append(dict(reference))
        return tuple(copies), bound

    def _artifact_bound(self, task: dict[str, Any], request: dict[str, Any]) -> int:
        """Per-job input bound: 64 MiB, tightened by the contract and request ``maxInputBytes``.

        The contract's ``supportedConstraints`` schema may declare a
        ``maxInputBytes`` maximum, and the accepted request may carry a tighter
        ``maxInputBytes`` constraint. Neither can widen the 64 MiB maximum.
        """
        bound = MAX_ARTIFACT_INPUT_BYTES
        if self.received is not None:
            bound = min(bound, self.received.artifacts.limits.object_bytes)
        declared = _json_path(
            task.get("contract"), "supportedConstraints", "properties", "maxInputBytes", "maximum"
        )
        if type(declared) is int:
            bound = min(bound, declared)
        requested = _json_path(request.get("message"), "payload", "constraints", "maxInputBytes")
        if type(requested) is int:
            bound = min(bound, requested)
        return max(bound, 0)

    def _received_inputs(
        self, connection: Connection, task: dict[str, Any], request: dict[str, Any]
    ) -> tuple[ReceivedInput, ...]:
        """Resolve each required received input; refuse missing, mismatched or oversize ones."""
        if self.received is None:
            return ()
        bound = self._artifact_bound(task, request)
        resolved: list[ReceivedInput] = []
        total = 0
        for source in self.received.task_sources(task):
            item = self.received.bound_input(connection, task, source)
            total += item.size
            # The bound is per job: the total of all staged inputs, not each file.
            if total > bound:
                raise ServiceFault("artifact_input_too_large", 413)
            if datetime.now(UTC) >= item.delete_by:
                raise ServiceFault("content_expired", 410)
            resolved.append(item)
        return tuple(resolved)

    def output_sources(
        self, connection: Connection, job: dict[str, Any]
    ) -> tuple[tuple[UUID, ...], datetime | None] | None:
        """Conservatively inherit registered input and broker-response bounds.

        A capability can copy a broker response into its result/checkpoint. Keep
        those original bounds even after restart; a receipt without retained
        response bytes does not introduce an unbound content source.
        """
        identifiers = {UUID(ref["artifactId"]) for ref in job["inputRefs"]}
        rows = list(
            connection.execute(
                text(
                    "SELECT b.record_key,b.delete_by FROM control.retention_bindings b "
                    "JOIN control.broker_actions a ON b.record_key=a.action_id::text "
                    "WHERE b.kind='broker_result' AND a.job_id=:job LIMIT 65"
                ),
                {"job": UUID(job["jobId"])},
            ).mappings()
        )
        if len(rows) > 64:
            return None
        until = None
        try:
            for row in rows:
                identifiers.update(
                    require_journal(
                        self.store, connection, "broker_result", UUID(row["record_key"])
                    )
                )
                until = row["delete_by"] if until is None else min(until, row["delete_by"])
                if len(identifiers) > 64:
                    return None
            for identifier in identifiers:
                source_expiry = RetentionLedger(self.store).bound(connection, identifier)
                until = source_expiry if until is None else min(until, source_expiry)
        except ServiceFault:
            return None
        return tuple(sorted(identifiers)), until

    def output_expiry(
        self,
        connection: Connection,
        task: dict[str, Any],
        content_class: str,
        created_at: datetime,
        delete_by: datetime,
        source_ids: tuple[UUID, ...],
    ) -> datetime:
        """Recheck current local policy and inherited sources without renewing clocks."""
        input_expiry = self.work.input_expiry(connection, task)
        if input_expiry is None:
            raise ServiceFault("source_evidence_missing", 409)
        until = min(
            input_expiry,
            self.work._content_expiry(connection, content_class, created_at, delete_by),
        )
        if len(source_ids) > 64:
            raise ServiceFault("source_evidence_missing", 409)
        for identifier in source_ids:
            until = min(until, RetentionLedger(self.store).bound(connection, identifier))
        return until

    def prepare(
        self, task_id: UUID, *, recovery: CheckpointLaunch | None = None
    ) -> tuple[WorkerSession, WorkerHandler, dict[str, Any], Any]:
        """Publish the exact durable launch claim before returning channel authority."""
        result = self._prepare(task_id, recovery=recovery)
        if isinstance(result, LaunchProposal):
            prepared = reserve_launch(result)
            result = self._prepare(task_id, recovery=recovery, prepared=prepared)
        if isinstance(result, LaunchProposal):
            raise ServiceFault("worker_launch_plan_stale", 409)
        if recovery is not None:
            # K1: publish the continuation before the new channel is returned.
            # Without session capture there is no relay and this only reads.
            self.store.session.publish(continuation_identities(recovery.checkpoint).key)
        publish_launch(self.store, task_id)
        return result

    def _prepare(
        self,
        task_id: UUID,
        *,
        recovery: CheckpointLaunch | None = None,
        prepared: PreparedLaunch | None = None,
    ) -> tuple[WorkerSession, WorkerHandler, dict[str, Any], Any] | LaunchProposal:
        """Repeat ordinary authority/schema/membership checks around custody, outside SQL."""
        with self.store.pools.ordinary.begin() as connection:
            generation = self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            captured = require_work_profile(self.store, connection)
            if not captured and self.work.accounting.active(connection):
                # Running/return capacity belongs to the signed worker launch family.
                raise ServiceFault("journal_profile_required")
            task, request = self._task(connection, task_id)
            handler, _ = self._requirements(connection, task, request, pinned=False)
            value = task["input"]
            input_refs, _ = self._registered_inputs(connection, task)
            if recovery is not None:
                if recovery.recovery.workers is not self:
                    raise ServiceFault("recovery_boundary_unavailable", 403)
                _, value = recovery.validate(connection, task, handler)
        permit = self.work._membership(task["requester_id"])
        handler.process.content()
        validate_instance(handler.registration["inputSchema"], task["input"], subject=task_id)
        if recovery is not None:
            recovery.validate_state(value)
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, generation)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            task, request = self._task(connection, task_id)
            handler, limits = self._requirements(connection, task, request, pinned=False)
            input_refs, reference_expiry = self._registered_inputs(connection, task, input_refs)
            received = self._received_inputs(connection, task, request)
            self.work._current(connection, permit)
            previous = None
            if recovery is not None:
                previous, current_value = recovery.validate(connection, task, handler)
                if current_value != value:
                    raise ServiceFault("checkpoint_incompatible", 409)
            elif (
                connection.execute(
                    text("SELECT job_id FROM control.worker_jobs WHERE task_id=:id"),
                    {"id": task_id},
                ).scalar_one_or_none()
                is not None
            ):
                raise ServiceFault("job_already_dispatched", 409)
            self.work.require_capacity_accounting(connection)
            require_capacity_publication(self.store, connection)
            capacity = (
                connection.execute(text("SELECT * FROM control.work_capacity FOR UPDATE"))
                .mappings()
                .one()
            )
            if (
                not request["reserved"]
                or capacity["running"] >= limits["runningTaskLimit"]
                or capacity["pending"] + capacity["return_reserved"] > limits["pendingTaskLimit"]
            ):
                raise ServiceFault("busy", 429)
            now = datetime.now(UTC)
            deadline = min(
                datetime.fromisoformat(task["record"]["acceptedTerms"]["completeBy"]),
                task["input_delete_by"],
                request["received_at"] + timedelta(seconds=limits["completionSeconds"]),
            )
            if reference_expiry is not None:
                deadline = min(deadline, reference_expiry)
            for item in received:
                # A checkpoint resume restages only within the object's lifetime.
                deadline = min(deadline, item.delete_by)
            if previous is not None:
                deadline = min(deadline, datetime.fromisoformat(previous["job"]["completeBy"]))
            terms = task["record"]["acceptedTerms"]
            # A first launch record can never authorize a second job of the
            # attempt: a captured continuation is its own K1 session change.
            proposal = (
                None
                if recovery is not None
                else propose_launch(
                    self.store,
                    connection,
                    task,
                    request,
                    handler.registration,
                    input_refs,
                    limits,
                    deadline,
                    prepared,
                )
            )
            if proposal is not None and prepared is None:
                return proposal
            plan = prepared.proposal.plan if prepared is not None else None
            continued = (
                continuation_identities(recovery.checkpoint)
                if captured and recovery is not None
                else None
            )
            context = {
                "kind": "task",
                "taskRef": task["record"]["taskRef"],
                **{
                    key: terms[key]
                    for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
                },
            }
            job = dict(
                jobId=str(continued.job)
                if continued is not None
                else plan.jobId
                if plan is not None
                else str(uuid4()),
                agentId=self.store.settings.instance_id,
                attemptId=(plan.attemptId if plan is not None else str(uuid4()))
                if previous is None
                else previous["job"]["attemptId"],
                generation=1 if previous is None else previous["job"]["generation"] + 1,
                context=context,
                role="capability",
                handlerRef=handler.registration["handlerRef"],
                launchProfileRef=handler.registration["launchProfileRef"],
                contractRef=terms["capabilityRef"],
                inputRefs=[*input_refs, *(item.reference for item in received)],
                state="starting",
                createdAt=timestamp(now),
                updatedAt=timestamp(now),
                completeBy=timestamp(deadline),
            )
            if recovery is not None:
                job["checkpointRef"] = {
                    "ownerAgentId": self.store.settings.instance_id,
                    "artifactId": str(recovery.checkpoint),
                }
            session = dict(
                sessionId=str(continued.session)
                if continued is not None
                else plan.sessionId
                if plan is not None
                else str(uuid4()),
                agentId=job["agentId"],
                jobId=job["jobId"],
                generation=job["generation"],
                context=context,
                role="capability",
                scopes=["job:input:read", "job:result:write", "job:action:request"],
                issuedAt=timestamp(now),
                expiresAt=job["completeBy"],
                state="active",
            )
            validate_record("WorkerJob", job)
            validate_record("JobSessionRecord", session)
            token = secrets.token_urlsafe(32)
            before_storage = None
            if plan is not None and plan.recovery is not None:
                usage = (
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton FOR UPDATE"
                        )
                    )
                    .mappings()
                    .one()
                )
                before_storage = LaunchStorage(
                    controlBytes=usage["control_bytes"], payloadBytes=usage["payload_bytes"]
                )
            if plan is not None:
                plan_digest = hashlib.sha256(
                    rfc8785.dumps(plan.model_dump(mode="json"))
                ).hexdigest()
                bind_quota_owner(connection, uuid5(UUID(plan.jobId), "worker-launch"), plan_digest)
            continuation = None
            if continued is not None and recovery is not None and previous is not None:
                # K1: reserve the continuation under the storage and capacity
                # locks before archiving, consuming or charging anything.
                continuation = self.store.session.prepare(
                    connection,
                    "job_continued",
                    continued.job,
                    continued.key,
                    None,
                    continuation=recovery.continuation(
                        connection, task, previous, handler, capacity, job["completeBy"]
                    ),
                )
                if continuation is None:
                    raise ServiceFault("journal_profile_required")
                bind_change_quota(connection, continuation)
            charge(connection, 32768, OUTPUT_BYTES)
            if recovery is not None and previous is not None:
                recovery.commit(
                    connection,
                    task,
                    previous,
                    decision_id=continued.decision if continued is not None else None,
                )
            connection.execute(
                text(
                    "INSERT INTO control.worker_jobs VALUES "
                    "(:job,:task,:holder,:generation,:sha,true,CAST(:record AS jsonb),"
                    "CAST(:session AS jsonb),:result,:delete_by) "
                    "ON CONFLICT (task_id) DO UPDATE SET job_id=excluded.job_id,"
                    "holder=excluded.holder,coordinator_generation=excluded.coordinator_generation,"
                    "session_sha256=excluded.session_sha256,session_active=excluded.session_active,"
                    "job=excluded.job,session=excluded.session,result_id=excluded.result_id,"
                    "delete_by=excluded.delete_by"
                ),
                {
                    "job": UUID(job["jobId"]),
                    "task": task_id,
                    "holder": self.holder,
                    "generation": generation,
                    "sha": hashlib.sha256(token.encode()).hexdigest(),
                    "record": rfc8785.dumps(job).decode(),
                    "session": rfc8785.dumps(session).decode(),
                    "result": continued.result
                    if continued is not None
                    else UUID(plan.resultId)
                    if plan is not None
                    else uuid4(),
                    "delete_by": task["input_delete_by"],
                },
            )
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET pending=pending-1,"
                    "running=running+1,return_reserved=return_reserved+1 WHERE singleton"
                )
            )
            request["reserved"] = False
            self.work._save(connection, request)
            task["record"].update(
                progress="running",
                waitReasons=[],
                updatedAt=timestamp(now),
                revision=task["record"]["revision"] + 1,
            )
            task["record"]["executionObservation"].update(
                state="unknown", observedAt=timestamp(now)
            )
            self.work._save_task(connection, task)
            if prepared is not None:
                retain_launch(
                    self.store,
                    connection,
                    prepared,
                    task,
                    job,
                    session,
                    self.holder,
                    generation,
                    capacity,
                    before_storage,
                )
            if continuation is not None:
                complete_job_change(self.store, connection, continuation)
            return (
                WorkerSession(UUID(job["jobId"]), token, job["generation"], generation),
                handler,
                job,
                value,
            )

    def context(self, connection: Connection, opaque: object) -> BrokerContext:
        """Authenticate bound local possession against current durable job/session generations."""
        if not isinstance(opaque, WorkerSession):
            raise ServiceFault("job_authority_unavailable", 403)
        row = (
            connection.execute(
                text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": opaque.job_id}
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or row["holder"] != self.holder
            or not row["session_active"]
            or not secrets.compare_digest(
                row["session_sha256"], hashlib.sha256(opaque.token.encode()).hexdigest()
            )
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        session, job = row["session"], row["job"]
        if (
            opaque.coordinator_generation != row["coordinator_generation"]
            or session["state"] != "active"
            or session["generation"] != job["generation"]
            or opaque.generation != job["generation"]
            or session["context"] != job["context"]
            or job["state"] not in {"starting", "running"}
            or datetime.now(UTC) >= datetime.fromisoformat(session["expiresAt"])
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        try:
            generation = self.work.fence_under_storage(connection, opaque.coordinator_generation)
        except ServiceFault as error:
            if error.code == "coordinator_fenced":
                raise ServiceFault("job_authority_unavailable", 403) from None
            raise
        if generation != opaque.coordinator_generation:
            raise ServiceFault("job_authority_unavailable", 403)
        require_launch_publication(self.store, connection, row["task_id"])
        task, request = self._task(connection, row["task_id"])
        handler, limits = self._requirements(connection, task, request, pinned=True)
        received = {
            _ref_key(item.reference) for item in self._received_inputs(connection, task, request)
        }
        listed = {_ref_key(ref) for ref in job["inputRefs"]}
        if not received <= listed:
            raise ServiceFault("job_authority_unavailable", 403)
        # Received inputs are readable by the job but never forwardable as
        # broker content: only registered inputs become allowed content refs.
        registered_refs, _ = self._registered_inputs(
            connection,
            task,
            tuple(ref for ref in job["inputRefs"] if _ref_key(ref) not in received),
        )
        sources = self.output_sources(connection, job)
        if sources is None or (sources[1] is not None and datetime.now(UTC) >= sources[1]):
            raise ServiceFault("job_content_expired", 403)
        return BrokerContext(
            job=job,
            identity=self.work._identity(request),
            peer_agent=task["requester_id"],
            allowed_adapters=handler.adapters,
            trusted_facts={},
            allowed_content_refs=registered_refs,
            authority_started_at=request["received_at"],
            inherited_limits=({key: value for key, value in limits.items() if type(value) is int},),
        )

    def replace_session(self, previous: WorkerSession) -> WorkerSession:
        """Fence the old stream and publish replacement before returning new authority.

        Installed supervisor compatibility operation only. It neither resumes
        code nor permits process execution repetition; tokens are never retained.
        """
        with self.store.pools.ordinary.begin() as connection:
            captured = require_work_profile(self.store, connection)
        if captured:
            publish_replacements(self.store, previous.job_id)
        result = self._replace_session(previous)
        if isinstance(result, tuple):
            # W1 on a continued job: publish before returning the new channel.
            replaced, change = result
            self.store.session.publish(change.key)
            return replaced
        if isinstance(result, ReplacementProposal):
            prepared = reserve_replacement(result)
            result = self._replace_session(previous, prepared)
        if not isinstance(result, WorkerSession):
            raise ServiceFault("worker_session_plan_stale", 409)
        if captured:
            publish_replacements(self.store, previous.job_id)
        return result

    def _replace_session(
        self,
        previous: WorkerSession,
        prepared: PreparedReplacement | None = None,
    ) -> WorkerSession | ReplacementProposal | tuple[WorkerSession, ContinuedChange]:
        """Recheck current channel and live authority around the external custody call.

        A continued job (ticket 47 W1) reserves its ``session_replaced`` change
        in this transaction, under the storage and capacity locks, and binds
        the K1 root and the latest published generation.
        """
        self.guard(previous)
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            context = self.context(connection, previous)
            captured = require_work_profile(self.store, connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": previous.job_id},
                )
                .mappings()
                .one()
            )
            chain = continued_chain(self.store, connection, previous.job_id) if captured else None
            change = None
            if chain is not None:
                if prepared is not None:
                    raise ServiceFault("worker_session_plan_stale", 409)
                task_record = connection.execute(
                    text("SELECT record FROM control.work_tasks WHERE task_id=:id"),
                    {"id": row["task_id"]},
                ).scalar_one()
                change = begin_job_change(
                    self.store,
                    connection,
                    chain,
                    "session_replaced",
                    row,
                    task_record,
                    read_capacity(connection, lock=True),
                )
                bind_change_quota(connection, change)
            elif captured:
                proposal = propose_replacement(
                    self.store,
                    connection,
                    row,
                    context.inherited_limits,
                    prepared,
                )
                if prepared is None:
                    return proposal
            plan = prepared.proposal.plan if prepared is not None else None
            job, session = row["job"], row["session"]
            now = timestamp(datetime.now(UTC))
            next_session = (
                str(replacement_session_id(previous.job_id, job["generation"]))
                if change is not None
                else plan.nextSessionId
                if plan is not None
                else str(uuid4())
            )
            job.update(generation=job["generation"] + 1, updatedAt=now)
            session.update(
                sessionId=next_session,
                generation=job["generation"],
                issuedAt=now,
            )
            token = secrets.token_urlsafe(32)
            connection.execute(
                text(
                    "UPDATE control.worker_jobs SET job=CAST(:job AS jsonb),"
                    "session=CAST(:session AS jsonb),session_sha256=:sha WHERE job_id=:id"
                ),
                {
                    "id": previous.job_id,
                    "job": rfc8785.dumps(job).decode(),
                    "session": rfc8785.dumps(session).decode(),
                    "sha": hashlib.sha256(token.encode()).hexdigest(),
                },
            )
            if prepared is not None:
                retain_replacement(self.store, connection, prepared, row, job, session)
            replaced = WorkerSession(
                previous.job_id, token, job["generation"], previous.coordinator_generation
            )
            if change is not None:
                complete_job_change(self.store, connection, change)
                return replaced, ContinuedChange(change.key, "session_replaced", row["task_id"])
            return replaced

    def _job_current(self, session: WorkerSession) -> None:
        """Per-chunk copy guard: the job's session and context are still current."""
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.context(connection, session)

    def _staged_inputs(self, session: WorkerSession, task_id: UUID) -> tuple[StagedInput, ...]:
        """Describe each received input to copy; every chunk rechecks job and task authority."""
        if self.received is None:
            return ()
        received = self.received
        with self.store.pools.ordinary.begin() as connection:
            task, request = self._task(connection, task_id)
            items = self._received_inputs(connection, task, request)

        def opener(item: ReceivedInput) -> Callable[[], ArtifactSource]:
            return lambda: received.open_for_task(
                task_id, item.source, lambda: self._job_current(session)
            )

        return tuple(
            StagedInput(item.reference, item.source, item.size, opener(item)) for item in items
        )

    @contextmanager
    def _running_root(self, job_id: str) -> Iterator[None]:
        """Mark a job root as in use by this process for the whole run."""
        with self.running_lock:
            self.running_roots.add(job_id)
        try:
            yield
        finally:
            with self.running_lock:
                self.running_roots.discard(job_id)

    def _sweep_staging(self) -> None:
        """Remove job roots left by a lost runtime; never one this process is using.

        A root survives if this process is still running its job, or if its job
        row is an active session of this runtime (a prepared job whose root is
        about to be created). Each entry is checked after listing. Symlinks are
        unlinked without following; regular files and non-UUID names are left
        for the operator. Failures are retried on the next sweep.
        """
        if self.staging_root is None:
            return
        try:
            with os.scandir(self.staging_root) as listing:
                entries = list(listing)
        except OSError:
            return
        for entry in entries:
            try:
                job_id = UUID(entry.name)
            except ValueError:
                continue
            if str(job_id) != entry.name:
                continue
            with self.running_lock:
                if entry.name in self.running_roots:
                    continue
            if not (entry.is_symlink() or entry.is_dir(follow_symlinks=False)):
                continue
            with self.store.pools.ordinary.begin() as connection:
                live = connection.execute(
                    text(
                        "SELECT 1 FROM control.worker_jobs WHERE job_id=:id AND "
                        "session_active AND holder=:holder"
                    ),
                    {"id": job_id, "holder": self.holder},
                ).scalar_one_or_none()
            if live is None:
                remove_job_root(Path(entry.path))

    def guard(self, session: WorkerSession) -> None:
        """Recheck current local state and live membership while a process runs."""
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            context = self.context(connection, session)
        permit = self.work._membership(context.peer_agent)
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.context(connection, session)
            self.work._current(connection, permit)
            # A restored agent stops its new work when the operator closes the class.
            require_restored_class(connection, "execute")

    def action(self, session: WorkerSession, proposal: dict[str, Any]) -> Any:
        """Route only typed operation selections to the broker; never execute stdout commands."""
        if set(proposal) != {"actionKey", "adapterRef", "path", "parameters", "parametersRef"}:
            raise ServiceFault("invalid_request", 400)
        result = self.broker.execute(
            session,
            proposal["actionKey"],
            proposal["adapterRef"],
            proposal["path"],
            proposal["parameters"],
            parameters_ref=proposal["parametersRef"],
        )
        return {
            "intent": result.intent,
            "receipt": result.receipt,
            "result": result.result,
            "resultAvailable": result.result_available,
            "contentAvailable": result.content_available,
            "responseStatus": result.response_status,
        }

    def execute(self, task_id: UUID) -> None:
        """Run one prepared task; failures never turn into an automatic second attempt."""
        session, handler, job, value = self.prepare(task_id)
        self.run_prepared(session, handler, job, value)

    def run_prepared(
        self, session: WorkerSession, handler: WorkerHandler, job: dict[str, Any], value: Any
    ) -> None:
        """Execute a durable launch reservation without selecting or admitting more work."""
        task_id = UUID(job["context"]["taskRef"]["taskId"])
        dispatch_attempted = False
        try:
            self.guard(session)
            with self.store.pools.ordinary.begin() as connection:
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                self.context(connection, session)
                job.update(state="running", updatedAt=timestamp(datetime.now(UTC)))
                connection.execute(
                    text("UPDATE control.worker_jobs SET job=CAST(:job AS jsonb) WHERE job_id=:id"),
                    {"id": session.job_id, "job": rfc8785.dumps(job).decode()},
                )
                task, request = self._task(connection, task_id)
                observed_at = timestamp(datetime.now(UTC))
                task["record"]["executionObservation"].update(
                    state="running", observedAt=observed_at
                )
                task["record"].update(
                    revision=task["record"]["revision"] + 1, updatedAt=observed_at
                )
                self.work._save_task(connection, task)
            dispatch_attempted = True
            constraints = _request_constraints(request)
            try:
                inputs = self._staged_inputs(session, task_id)
            except ServiceFault as error:
                # No process exists yet: this is a launch that never started.
                raise WorkerNotStarted(error.code, error.status) from None
            if isinstance(handler.process, InstalledContainer):
                if self.restricted is None:
                    raise ServiceFault("restricted_profile_unavailable")
                # The launcher holds the copies and the budget of a restricted job.
                outcome = self.restricted.run(
                    handler.process,
                    job,
                    value,
                    guard=lambda: self.guard(session),
                    action=lambda proposal: self.action(session, proposal),
                    inputs=inputs,
                    constraints=constraints,
                )
            else:
                reservation = (
                    self.staging.reserve(sum(item.size for item in inputs))
                    if self.staging is not None
                    else nullcontext()
                )
                with reservation, self._running_root(job["jobId"]):
                    outcome = self.runner.run(
                        handler.process,
                        job,
                        value,
                        guard=lambda: self.guard(session),
                        action=lambda proposal: self.action(session, proposal),
                        inputs=inputs,
                        constraints=constraints,
                    )
            schema = "absent"
            if outcome.execution == "completed":
                try:
                    validate_instance(
                        handler.registration["outputSchema"], outcome.output, max_bytes=OUTPUT_BYTES
                    )
                    schema = "passed"
                except ServiceFault as error:
                    schema = "failed" if error.code == "invalid_request" else "pending"
            self.finish(session, outcome, schema)
        except WorkerNotStarted as error:
            self.finish(
                session,
                ProcessOutcome(
                    "not_started",
                    reason=error.code,
                    worker_instance="runtime-never-started:" + str(session.job_id),
                ),
                "absent",
            )
        except ServiceFault as error:
            if not dispatch_attempted:
                self.finish(
                    session,
                    ProcessOutcome(
                        "not_started",
                        reason=error.code,
                        worker_instance="runtime-never-started:" + str(session.job_id),
                    ),
                    "absent",
                )
            else:
                self.interrupted(session.job_id)
        except SQLAlchemyError, OSError:
            self.interrupted(session.job_id)

    def finish(self, session: WorkerSession, outcome: ProcessOutcome, schema: str) -> None:
        """Retain genuine stopping before acknowledging outcome or permitting capacity reuse."""
        proposal = self._finish(session, outcome, schema, None)
        if proposal is not None and not isinstance(proposal, ContinuedChange):
            # A continued job (ticket 47 W3) reserves its session change in the
            # mutation pass itself; a first job reserves ticket 31's stop here.
            prepared = proposal if isinstance(proposal, ContinuedJob) else reserve_stop(proposal)
            retain_result, capture_gap = True, False
            try:
                self._prepare_result(session, outcome)
            except ServiceFault as error:
                if not capture_unavailable(error):
                    raise
                retain_result, capture_gap = False, optional_capture_gap(error)
            done = self._finish(
                session,
                outcome,
                schema,
                prepared,
                retain_result=retain_result,
                capture_gap=capture_gap,
            )
            if isinstance(done, ContinuedChange):
                self.store.session.publish(done.key)
                task_id = str(done.task_id)
            elif isinstance(prepared, PreparedStop):
                publish_stop(self.store, session.job_id)
                task_id = prepared.proposal.plan.taskRef.taskId
            else:
                raise ServiceFault("worker_stop_plan_stale", 409)
            publish_records(self.store, (RecordAdmission("worker_result", task_id, "0" * 64),))

    def _prepare_result(self, session: WorkerSession, outcome: ProcessOutcome) -> None:
        """Plan optional result retention after actual stop intent."""
        if outcome.execution != "completed":
            return
        encoded = rfc8785.dumps(outcome.output)
        if len(encoded) > OUTPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)

        def authorize(connection: Connection) -> None:
            self.work.fence_under_storage(connection, session.coordinator_generation)
            current = connection.execute(
                text(
                    "SELECT holder,session_active,session_sha256,job "
                    "FROM control.worker_jobs WHERE job_id=:id"
                ),
                {"id": session.job_id},
            ).one()
            if (
                current.holder != self.holder
                or not current.session_active
                or current.job["generation"] != session.generation
                or not secrets.compare_digest(
                    current.session_sha256, hashlib.sha256(session.token.encode()).hexdigest()
                )
            ):
                raise ServiceFault("job_authority_unavailable", 403)

        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            authorize(connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id"),
                    {"id": session.job_id},
                )
                .mappings()
                .one()
            )
            task, _ = self._task(connection, row["task_id"])
            sources = self.output_sources(connection, row["job"])
            if sources is None:
                return
            identifiers, bound = sources
            try:
                until = self.output_expiry(
                    connection,
                    task,
                    "result",
                    datetime.now(UTC),
                    min(row["delete_by"], bound) if bound else row["delete_by"],
                    identifiers,
                )
            except ServiceFault:
                return  # No fresh source permission permits retaining this optional output.
            if until <= datetime.now(UTC):
                return
        prepare_records(
            self.store,
            (
                RecordAdmission(
                    "worker_result",
                    str(row["task_id"]),
                    hashlib.sha256(encoded).hexdigest(),
                    source_bounds=(until,),
                    source_bindings=[str(item) for item in identifiers],
                ),
            ),
            authorize,
        )

    def _finish(
        self,
        session: WorkerSession,
        outcome: ProcessOutcome,
        schema: str,
        prepared: PreparedStop | ContinuedJob | None,
        *,
        retain_result: bool = True,
        capture_gap: bool = False,
    ) -> StopProposal | ContinuedJob | ContinuedChange | None:
        """Persist content and provider/schema outcomes atomically, only after observed exit.

        A continued job (ticket 47 W3) returns ``ContinuedJob`` from the first
        pass; the mutation pass reserves one ``job_finished`` change bound to
        the K1 root and the published head, then records it with the stop.
        """
        encoded = rfc8785.dumps(outcome.output) if outcome.execution == "completed" else None
        if encoded is not None and len(encoded) > OUTPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, session.coordinator_generation)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": session.job_id},
                )
                .mappings()
                .one()
            )
            if (
                row["holder"] != self.holder
                or not row["session_active"]
                or row["job"]["generation"] != session.generation
                or not secrets.compare_digest(
                    row["session_sha256"], hashlib.sha256(session.token.encode()).hexdigest()
                )
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            task, _ = self._task(connection, row["task_id"])
            chain = (
                continued_chain(self.store, connection, session.job_id)
                if require_work_profile(self.store, connection)
                else None
            )
            change = None
            if chain is not None:
                if not isinstance(prepared, ContinuedJob):
                    if prepared is not None:
                        raise ServiceFault("worker_stop_plan_stale", 409)
                    return ContinuedJob(session.job_id)
                if outcome.worker_instance is None:
                    raise ServiceFault("supervisor_stop_unknown")
                change = begin_job_change(
                    self.store,
                    connection,
                    chain,
                    "job_finished",
                    row,
                    task["record"],
                    read_capacity(connection, lock=True),
                )
                bind_change_quota(connection, change)
            else:
                if isinstance(prepared, ContinuedJob):
                    raise ServiceFault("worker_stop_plan_stale", 409)
                proposal = propose_stop(
                    self.store, connection, row, task, outcome, schema, encoded, prepared
                )
                if proposal is None and self.work.accounting.active(connection):
                    # Keep the running reservation if the original capture is unavailable.
                    raise ServiceFault("journal_profile_required")
                if proposal is not None and prepared is None:
                    return proposal
            before_capacity = (
                connection.execute(text("SELECT * FROM control.work_capacity WHERE singleton"))
                .mappings()
                .one()
            )
            self.work._advance_task(connection, task)
            now = timestamp(datetime.now(UTC))
            created = record_clock(
                self.store, connection, "worker_result", str(row["task_id"]), datetime.now(UTC)
            )
            if capture_gap:
                mark_record_gap(connection)
            sources = self.output_sources(connection, row["job"])
            result_expiry = None
            source_ids: tuple[UUID, ...] = ()
            if sources is not None:
                source_ids, source_bound = sources
                try:
                    result_expiry = self.output_expiry(
                        connection,
                        task,
                        "result",
                        created,
                        min(row["delete_by"], source_bound) if source_bound else row["delete_by"],
                        source_ids,
                    )
                except ServiceFault:
                    # Execution/stopping is still recorded. Missing or expired
                    # content evidence cannot preserve output bytes or rerun work.
                    pass
            if (
                retain_result
                and encoded is not None
                and result_expiry is not None
                and created < result_expiry
            ):
                try:
                    with connection.begin_nested():
                        # A terminal/expired task may return late content while its input
                        # authority permits retention. Saving bytes never reopens pursuit.
                        result_expiry = (
                            complete_record(
                                self.store,
                                connection,
                                "worker_result",
                                str(row["task_id"]),
                                encoded,
                                {
                                    "jobId": str(session.job_id),
                                    "generation": session.generation,
                                    "sourceIds": [str(item) for item in source_ids],
                                },
                                until=result_expiry,
                                binding=hashlib.sha256(encoded).hexdigest(),
                            )
                            or result_expiry
                        )
                        connection.execute(
                            text(
                                "INSERT INTO control.worker_result_retention"
                                "(task_id,created_at,delete_by,source_ids) VALUES "
                                "(:task,:created,:delete_by,:sources)"
                            ),
                            {
                                "task": row["task_id"],
                                "created": created,
                                "delete_by": result_expiry,
                                "sources": list(source_ids),
                            },
                        )
                        connection.execute(
                            text("INSERT INTO payload.worker_results VALUES (:task,:content)"),
                            {"task": row["task_id"], "content": encoded},
                        )
                        verify_record_transaction(connection)
                        task["record"]["resultRef"] = {
                            "ownerAgentId": self.store.settings.instance_id,
                            "artifactId": str(row["result_id"]),
                            "sha256": hashlib.sha256(encoded).hexdigest(),
                            "mediaType": "application/json",
                        }
                except (ServiceFault, SQLAlchemyError) as error:
                    task["record"].pop("resultRef", None)
                    if optional_capture_gap(error):
                        mark_record_gap(connection)
            view = task["record"]
            stopping = view["cancellation"]["state"] != "none"
            view["executionObservation"].update(
                state=("not_started" if outcome.execution == "not_started" else "stopped")
                if stopping and outcome.execution != "completed"
                else outcome.execution,
                observedAt=now,
            )
            view["schemaValidation"] = {"state": schema}
            if schema != "absent":
                view["schemaValidation"].update(
                    validatorAgentId=self.store.settings.instance_id, checkedAt=now
                )
            if stopping:
                self.work.cancellation.confirm(connection, task)
            elif view["lifecycle"] == "open":
                view["lifecycle"] = "completed" if outcome.execution == "completed" else "failed"
                if outcome.execution != "completed":
                    view["outcomeReason"] = outcome.reason or "worker_failed"
                for key in ("progress", "waitReasons", "readyAt"):
                    view.pop(key, None)
            view.update(revision=view["revision"] + 1, updatedAt=now)
            self.work._save_task(connection, task)
            if outcome.worker_instance is None:
                raise ServiceFault("supervisor_stop_unknown")
            self._revoke(
                connection,
                dict(row),
                "stopped",
                now,
                outcome.worker_instance,
                never_started=outcome.execution == "not_started",
                observation_id=stop_evidence_id(session.job_id, session.generation)
                if change is not None
                else UUID(prepared.proposal.plan.stopEvidenceId)
                if isinstance(prepared, PreparedStop)
                else None,
            )
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET running=running-1,"
                    "return_reserved=return_reserved-1 WHERE singleton"
                )
            )

            if change is not None:
                complete_job_change(self.store, connection, change)
                return ContinuedChange(change.key, "job_finished", row["task_id"])
            if isinstance(prepared, PreparedStop):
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
                )
        return None

    @staticmethod
    def _revoke(
        connection: Connection,
        row: dict[str, Any],
        state: str,
        now: str,
        worker_instance: str | None = None,
        *,
        never_started: bool = False,
        observation_id: UUID | None = None,
    ) -> None:
        job, session = row["job"], row["session"]
        job.update(state=state, updatedAt=now)
        if state == "stopped":
            observation = observation_id or uuid4()
            evidence = dict(
                observationId=str(observation),
                agentId=job["agentId"],
                jobId=job["jobId"],
                supervisorId=str(row["holder"]),
                generation=job["generation"],
                observedAt=now,
                state="never_started" if never_started else "stopped",
                **(
                    {"launchClosed": True}
                    if never_started
                    else {"workerInstanceId": worker_instance}
                ),
            )
            validate_record("SupervisorStopEvidence", evidence)
            connection.execute(
                text("INSERT INTO control.worker_evidence VALUES (:id,CAST(:record AS jsonb))"),
                {"id": observation, "record": rfc8785.dumps(evidence).decode()},
            )
            job["supervisorEvidenceRef"] = {
                "ownerAgentId": job["agentId"],
                "artifactId": str(observation),
            }
        session["state"] = "revoked"
        session.setdefault("revokedAt", now)
        validate_record("WorkerJob", job)
        validate_record("JobSessionRecord", session)
        connection.execute(
            text(
                "UPDATE control.worker_jobs SET session_active=false,job=CAST(:job AS jsonb),"
                "session=CAST(:session AS jsonb) WHERE job_id=:id"
            ),
            {
                "id": row["job_id"],
                "job": rfc8785.dumps(job).decode(),
                "session": rfc8785.dumps(session).decode(),
            },
        )

    def interrupted(self, job_id: UUID | None = None) -> None:
        """Revoke stale sessions and retain uncertainty/reservations; never relaunch blindly.

        With ``job_id`` this is I1: the caller's own job after a post-dispatch
        failure, an executor shutdown or a failed return. Every call also runs
        I2, the restart sweep over active sessions of other holders. Each
        revoked channel is a mandatory ``job_interrupted`` session change bound
        to the original stable job and exact channel generation; it commits
        even while custody is down, leaving a sticky gap (decision 6). The
        sweep is bounded (decision 7): ``INTERRUPT_BATCH`` jobs per
        transaction, ordered by job ID, and ``INTERRUPT_PAGES`` transactions
        per call; a later poll continues with the same keys. Interruption
        keeps running and return capacity and never proves stopping.

        Each page first fences on the coordinator lease (decision 50). With
        capture enrolled, a runtime gets that lease only through custody, so a
        runtime started while custody is down sweeps nothing and the stale
        channels stay active and held. "Commits during custody outage" applies
        to a runtime that already holds the lease. Sweeping without the fence
        could revoke a live holder's channel.
        """
        for _ in range(INTERRUPT_PAGES):
            selected, keys = self._interrupt_batch(job_id)
            self._publish_interruptions(keys)
            if selected < INTERRUPT_BATCH:
                break
        if job_id is None:
            self._sweep_staging()

    def _interrupt_batch(self, job_id: UUID | None) -> tuple[int, list[UUID]]:
        """Revoke one bounded page of channels in one transaction; return publishable keys.

        With accounting capture active, a page whose mandatory quota change
        had to record a gap commits and then raises ``journal_capture_pending``
        (``RuntimePool.begin``). That pending proof stays durable in the
        accounting gap, but it must not stop the sweep (decision 54). The fault
        is absorbed only when a fresh read shows that every selected channel
        really is revoked, which proves the page committed; otherwise it is
        re-raised (fail closed).
        """
        keys: list[UUID] = []
        rows: list[Any] = []
        try:
            self._revoke_page(job_id, rows, keys)
        except ServiceFault as error:
            if error.code != "journal_capture_pending" or not rows or self._still_active(rows):
                raise
        return len(rows), keys

    def _still_active(self, rows: list[Any]) -> bool:
        """Report whether any selected channel is still active (its page rolled back)."""
        with self.store.pools.ordinary.begin() as connection:
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS(SELECT FROM control.worker_jobs "
                        "WHERE job_id=ANY(CAST(:ids AS uuid[])) AND session_active)"
                    ),
                    {"ids": [str(row["job_id"]) for row in rows]},
                ).scalar_one()
            )

    def _revoke_page(self, job_id: UUID | None, rows: list[Any], keys: list[UUID]) -> None:
        """Select and revoke one page under the fence and storage lock, filling the lists."""
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            # The caller's own job sorts first so I1 is never deferred behind
            # a long sweep of other holders' sessions.
            rows.extend(
                connection.execute(
                    text(
                        "SELECT * FROM control.worker_jobs WHERE session_active AND "
                        "(holder<>:holder OR job_id=:id) "
                        "ORDER BY (job_id=:id) IS TRUE DESC, job_id LIMIT :limit FOR UPDATE"
                    ),
                    {"holder": self.holder, "id": job_id, "limit": INTERRUPT_BATCH},
                ).mappings()
            )
            for row in rows:
                key = self._interrupt(connection, dict(row))
                if key is not None:
                    keys.append(key)

    def _interrupt(self, connection: Connection, row: dict[str, Any]) -> UUID | None:
        """Revoke one active channel as ``lost`` with its mandatory session change.

        The before state is projected before any mutation, the owning SQL and
        the relay (or gap) commit together, and the returned key, if any, is
        published after commit. ``None`` means there is nothing to publish:
        capture is inactive, or the change committed with a gap.
        """
        now = timestamp(datetime.now(UTC))
        task, _ = self._task(connection, row["task_id"])
        step = self._begin_interruption(connection, row, task)
        self._revoke(connection, row, "lost", now)
        view = task["record"]
        if view["lifecycle"] == "open":
            view.update(progress="recovering", waitReasons=[])
        view["executionObservation"].update(state="unknown", observedAt=now)
        view.update(revision=view["revision"] + 1, updatedAt=now)
        if view["cancellation"]["state"] == "requested":
            view["cancellation"].update(state="unconfirmed", updatedAt=now)
        self.work._save_task(connection, task)
        return self._complete_interruption(connection, step, row, task)

    def _begin_interruption(
        self, connection: Connection, row: dict[str, Any], task: dict[str, Any]
    ) -> _InterruptionStep | None:
        """Reserve mandatory intent before revoking; ``None`` keeps legacy behaviour.

        The record names the job root and its published head (I1/I2), or the
        unpublished or uncaptured root without a parent (I3). Facts that the
        closed types cannot represent, or a root that does not authenticate,
        never block the restriction: the change still commits with a gap.

        The capacity, root and profile reads run inside a savepoint, so a
        database error there falls back to the gap instead of aborting the
        whole interruption batch. ``active`` stays outside: if the database
        cannot say whether capture is enrolled, the page rolls back unchanged
        and the next poll retries, rather than minting a gap on an agent that
        may not be captured at all.
        """
        capture = self.store.session
        if not capture.active(connection):
            return None
        job_id = row["job_id"]
        key = interrupt_key(job_id, row["job"]["generation"], row["session"]["sessionId"])
        try:
            with connection.begin_nested():
                capacity = capacity_facts(connection)
                before = job_channel_state(row, task, capacity)
                root, parent = job_root(self.store, connection, job_id).link()
                prepared = capture.prepare(
                    connection,
                    "job_interrupted",
                    job_id,
                    key,
                    before,
                    root=root,
                    parent_hash=parent,
                )
        except ServiceFault, SQLAlchemyError, OSError, ValueError, KeyError, TypeError:
            # Unrepresentable legacy facts, an unauthenticated root or a failed
            # read still restrict, with the pending proof explicit (fail closed).
            return _InterruptionStep(job_id, key, None, None)
        if prepared is None:
            return None
        return _InterruptionStep(job_id, key, prepared, capacity)

    def _complete_interruption(
        self,
        connection: Connection,
        step: _InterruptionStep | None,
        row: dict[str, Any],
        task: dict[str, Any],
    ) -> UUID | None:
        """Commit the relay, or a durable gap, in the owning transaction."""
        if step is None:
            return None
        capture = self.store.session
        if step.prepared is None or step.capacity is None:
            capture.retain_gap(connection, JOB_FAMILY, step.job_id, step.key)
            return None
        # Decision 54: bind this interruption's intent as the quota owner of
        # the page (first wins) before its relay's safety charge.
        bind_session_quota(connection, step.prepared)
        try:
            capture.save(connection, step.prepared, job_channel_state(row, task, step.capacity))
        except ServiceFault, ValueError, KeyError, TypeError:
            # A mandatory restriction never rolls back because its proof failed.
            capture.retain_gap(connection, JOB_FAMILY, step.job_id, step.key)
            return None
        return step.key if step.prepared.receipt is not None else None

    def _publish_interruptions(self, keys: list[UUID]) -> None:
        """Publish committed interruptions; a failure leaves them pending, never undone.

        Interruption is a restriction, so it has no acknowledgement to hold
        back. A relay that fails to publish stays pending: every dependent use
        (reconciliation, continuation, cancellation settlement) stays denied
        with ``journal_capture_pending`` until ``publish_due`` resumes it.
        """
        deadline = time.monotonic() + PUBLICATION_SECONDS
        for key in keys:
            try:
                self.store.session.publish(key, deadline=deadline)
            except ServiceFault, OSError, SQLAlchemyError:
                continue

    def poll(self) -> None:
        """Observe readiness and start in durable owner order without waiting for completion."""
        self.interrupted()
        try:
            # Resume committed session relays (including interruptions) only
            # after the mandatory restart sweep has run.
            self.store.session.publish_due()
        except ServiceFault, OSError:
            # Pending proof keeps every dependent denied; scheduling continues
            # and each new launch still needs its own custody.
            pass
        publish_pending_stop(self.store)
        publish_pending_replacement(self.store)
        publish_pending_checkpoint(self.store)
        publish_pending_launch(self.store)
        self.executions = {future for future in self.executions if not future.done()}
        candidates = self.scheduler.candidates()
        for task_id in candidates:
            if len(self.executions) >= 2:
                break
            try:
                prepared = self.prepare(task_id)
            except ServiceFault:
                # Failed rechecks freeze readiness, then selection continues to
                # the next candidate. Priority cannot grant stale authority.
                self.scheduler.probe(task_id)
                continue
            try:
                execution = self.executor.submit(self.run_prepared, *prepared)
            except RuntimeError:
                # Durable launch intent is retained even on executor shutdown.
                self.interrupted(prepared[0].job_id)
            else:
                self.executions.add(execution)
                # The free slot can take the next task at once.
                execution.add_done_callback(lambda _: self.work.on_ready())

    def return_pending(self, session: WorkerSession, outcome: ProcessOutcome) -> None:
        """Publish the original supervisor's stop before acknowledging a returned hold."""
        if outcome.execution != "stopped" or not outcome.worker_instance:
            raise ServiceFault("supervisor_stop_unknown")
        proposal = self._return_pending(session, outcome, None)
        if proposal is not None:
            try:
                if isinstance(proposal, ContinuedJob):
                    # Ticket 47 W4: the continued job's change is reserved and
                    # committed in the mutation pass, then published here.
                    returned = self._return_pending(session, outcome, proposal)
                    if not isinstance(returned, ContinuedChange):
                        raise ServiceFault("worker_stop_plan_stale", 409)
                    self.store.session.publish(returned.key)
                elif isinstance(proposal, ContinuedChange):
                    raise ServiceFault("worker_stop_plan_stale", 409)
                else:
                    prepared = reserve_stop(proposal)
                    self._return_pending(session, outcome, prepared)
                    publish_stop(self.store, session.job_id)
            except ServiceFault, SQLAlchemyError, OSError:
                # The genuine observer already proved its active original channel.
                # Custody/CAS failure cannot keep that stopped job's channel alive.
                self.interrupted(session.job_id)
                raise

    def _return_pending(
        self,
        session: WorkerSession,
        outcome: ProcessOutcome,
        prepared: PreparedStop | ContinuedJob | None,
    ) -> StopProposal | ContinuedJob | ContinuedChange | None:
        """Return a stopped task to its reserved place without authorizing code replay.

        Installed supervisor compatibility seam only; never accepts worker/peer
        claims. The retained job fence keeps this task recovering until the installed
        recovery boundary validates a compatible checkpoint and current authority.
        """
        if outcome.execution != "stopped" or not outcome.worker_instance:
            raise ServiceFault("supervisor_stop_unknown")
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, session.coordinator_generation)
            self.work.policy._lock_authority(connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:job FOR UPDATE"),
                    {"job": session.job_id},
                )
                .mappings()
                .one()
            )
            if (
                row["holder"] != self.holder
                or not row["session_active"]
                or row["job"]["generation"] != session.generation
                or not secrets.compare_digest(
                    row["session_sha256"], hashlib.sha256(session.token.encode()).hexdigest()
                )
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            task, request = self._task(connection, row["task_id"])
            chain = (
                continued_chain(self.store, connection, session.job_id)
                if require_work_profile(self.store, connection)
                else None
            )
            if chain is not None:
                if not isinstance(prepared, ContinuedJob):
                    if prepared is not None:
                        raise ServiceFault("worker_stop_plan_stale", 409)
                    return ContinuedJob(session.job_id)
                return self._return_continued(connection, chain, row, task, request, outcome)
            if isinstance(prepared, ContinuedJob):
                raise ServiceFault("worker_stop_plan_stale", 409)
            proposal = propose_return(self.store, connection, row, task, request, outcome, prepared)
            if proposal is None and self.work.accounting.active(connection):
                raise ServiceFault("journal_profile_required")
            if proposal is not None and prepared is None:
                return proposal
            before_capacity = (
                connection.execute(text("SELECT * FROM control.work_capacity WHERE singleton"))
                .mappings()
                .one()
            )
            now = timestamp(datetime.now(UTC))
            self._revoke(
                connection,
                dict(row),
                "stopped",
                now,
                outcome.worker_instance,
                observation_id=UUID(prepared.proposal.plan.stopEvidenceId) if prepared else None,
            )
            self.work._advance_task(connection, task)
            pending = task["record"]["lifecycle"] == "open"
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET pending=pending+:pending,"
                    "running=running-1,return_reserved=return_reserved-1 WHERE singleton"
                ),
                {"pending": int(pending)},
            )
            request["reserved"] = pending
            self.work._save(connection, request)
            view = task["record"]
            if pending:
                view.update(progress="recovering", waitReasons=[])
                view.pop("readyAt", None)
            view["executionObservation"].update(state="stopped", observedAt=now)
            view.update(updatedAt=now, revision=view["revision"] + 1)
            self.work._save_task(connection, task)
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
                )
        return None

    def _return_continued(
        self,
        connection: Connection,
        chain: Any,
        row: Any,
        task: dict[str, Any],
        request: dict[str, Any],
        outcome: ProcessOutcome,
    ) -> ContinuedChange:
        """W4: return a continued job's task to its reserved place as one session change.

        It binds the same accepted request as ticket 31's return. When the
        original bound has elapsed the task is no longer open, so no pending
        place comes back and the change is recorded as ``job_finished`` (one
        running and one return hold released, nothing returned).
        """
        if (
            request["reserved"]
            or request["decision"].get("decision") != "accepted"
            or request["decision"].get("taskRef") != task["record"]["taskRef"]
            or str(request["request_id"]) != row["job"]["context"]["requestId"]
            or request["requester_id"] != task["requester_id"]
        ):
            raise ServiceFault("worker_return_evidence_conflict", 409)
        capacity = read_capacity(connection, lock=True)
        # The before-state is the task view as loaded, before lazy expiry.
        loaded = copy.deepcopy(task["record"])
        self.work._advance_task(connection, task)
        pending = task["record"]["lifecycle"] == "open"
        operation: Literal["job_returned", "job_finished"] = (
            "job_returned" if pending else "job_finished"
        )
        change = begin_job_change(self.store, connection, chain, operation, row, loaded, capacity)
        bind_change_quota(connection, change)
        now = timestamp(datetime.now(UTC))
        self._revoke(
            connection,
            dict(row),
            "stopped",
            now,
            outcome.worker_instance,
            observation_id=stop_evidence_id(UUID(str(row["job_id"])), row["job"]["generation"]),
        )
        connection.execute(
            text(
                "UPDATE control.work_capacity SET pending=pending+:pending,"
                "running=running-1,return_reserved=return_reserved-1 WHERE singleton"
            ),
            {"pending": int(pending)},
        )
        request["reserved"] = pending
        self.work._save(connection, request)
        view = task["record"]
        if pending:
            view.update(progress="recovering", waitReasons=[])
            view.pop("readyAt", None)
        view["executionObservation"].update(state="stopped", observedAt=now)
        view.update(updatedAt=now, revision=view["revision"] + 1)
        self.work._save_task(connection, task)
        complete_job_change(self.store, connection, change)
        return ContinuedChange(change.key, operation, row["task_id"])

    def owner_page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """List this owner's tasks in identifier order; a cursor grants no authority.

        Each task has its own transaction, because a read can expire the task and tasks
        never share a storage charge. A slow or large page ends early and names the rest.
        """
        network = UUID(self.store.settings.network_id)
        kind = "tasks:" + self.store.settings.instance_id
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            ids = list(
                connection.execute(
                    text(
                        "SELECT task_id FROM control.work_tasks WHERE task_id>:after "
                        "ORDER BY task_id LIMIT :limit"
                    ),
                    {
                        "after": query.after(identity.principal_id, network, kind),
                        "limit": query.page.limit + 1,
                    },
                ).scalars()
            )
        ends = time.monotonic() + PAGE_SECONDS
        items: list[dict[str, Any]] = []
        read = size = 0
        for task_id in ids[: query.page.limit]:
            if read and (time.monotonic() >= ends or size >= PAGE_BYTES):
                break
            try:
                items.append(self.owner_read(identity, task_id))
                size += len(rfc8785.dumps(items[-1]))
            except ServiceFault as error:
                # Retention can remove a task after the selection above.
                if error.status not in {404, 410}:
                    raise
            read += 1
        page: dict[str, Any] = {"items": items}
        if len(ids) > read:
            page["nextCursor"] = query.cursor(ids[read - 1], identity.principal_id, network, kind)
        return page

    def owner_read(
        self, identity: AuthenticatedIdentity, task_id: UUID, *, result: bool = False
    ) -> Any:
        """Expose this owner's retained task/result; identifiers never authorize content access."""
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            task, _ = self._task(connection, task_id)
            self.work._advance_task(connection, task)
            from mycelial.services.recovery_work import require_acceptance_publication

            require_acceptance_publication(
                self.store, connection, task["requester_id"], task["request_id"]
            )
            require_launch_publication(self.store, connection, task_id)
            if not result:
                return self.work.cancellation.view(connection, task)
            retained = (
                connection.execute(
                    text("SELECT * FROM control.worker_result_retention WHERE task_id=:id"),
                    {"id": task_id},
                )
                .mappings()
                .one_or_none()
            )
            if retained is None:
                present = connection.execute(
                    text("SELECT 1 FROM payload.worker_results WHERE task_id=:id"),
                    {"id": task_id},
                ).scalar_one_or_none()
                if present is not None:
                    raise ServiceFault("content_quarantined", 409)
                if (
                    "resultRef" in task["record"]
                    or task["record"]["executionObservation"]["state"] == "completed"
                ):
                    raise ServiceFault("content_expired", 410)
                raise ServiceFault("not_found", 404)
            until = self.output_expiry(
                connection,
                task,
                "result",
                retained["created_at"],
                retained["delete_by"],
                tuple(retained["source_ids"]),
            )
            if datetime.now(UTC) >= until:
                raise ServiceFault("content_expired", 410)
            require_record(self.store, connection, "worker_result", str(task_id))
            content = connection.execute(
                text("SELECT content FROM payload.worker_results WHERE task_id=:id"),
                {"id": task_id},
            ).scalar_one_or_none()
            if content is None:
                raise ServiceFault("content_expired", 410)
            return bytes(content)

    def close(self) -> None:
        """Close the owned broker transport after executor shutdown."""
        self.executor.shutdown(wait=True, cancel_futures=True)
        self.broker.http.close()
