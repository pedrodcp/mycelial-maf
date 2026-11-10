"""Dispatch owner-activated trusted processes under durable, expiring job authority.

The scheduler observes prerequisites independently of bounded local executors.
Only the installed recovery seam may continue a validated checkpoint. Lost work
keeps its reservations; restart never repeats an uncertain launch.
"""

from __future__ import annotations

import hashlib
import secrets
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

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
from mycelial.services.peer_access import require_peer
from mycelial.services.scheduling import WorkScheduler
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.work import WorkStore, timestamp
from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler
from mycelial.trusted_process import ProcessOutcome, TrustedProcess, WorkerNotStarted
from mycelial.worker_channel import OUTPUT_BYTES

if TYPE_CHECKING:
    from mycelial.services.recovery import CheckpointLaunch


@dataclass(frozen=True, repr=False)
class WorkerSession:
    """Keep opaque channel authority in the runtime, never in worker JSON or logs."""

    job_id: UUID
    token: str
    generation: int
    coordinator_generation: int


class WorkerStore:
    """Persist launch intent before process creation and retain observed outcomes."""

    def __init__(
        self, work: WorkStore, catalog: WorkerCatalog, *, launcher: LauncherClient | None = None
    ) -> None:
        """Bind one runtime incarnation to a finite installed catalog; default broker denies."""
        self.work, self.store, self.catalog = work, work.store, catalog
        self.holder = uuid4()
        self.broker: ProtectedBroker = ProtectedBroker(
            self.store,
            OperationRegistry(()),
            BrokerHttp(),
            authority=work.authority,
            context_authority=self.context,
            worker_sessions=True,
        )
        self.runner = TrustedProcess()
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
        view, now = task["record"], datetime.now(UTC)
        terms = view["acceptedTerms"]
        if view["cancellation"]["state"] != "none":
            raise ServiceFault("task_stop_requested", 403)
        if (
            view["lifecycle"] != "open"
            or not task["input_received"]
            or now >= datetime.fromisoformat(terms["completeBy"])
            or task["input_delete_by"] is None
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
        snapshot = self.work.policy.decide(
            connection,
            "work.accept",
            {
                "/identity/ownerId": self.store.settings.owner_id,
                "/identity/agentId": self.store.settings.instance_id,
                "/recipient/agentId": str(task["requester_id"]),
                "/context/completeBy": terms["completeBy"],
                **{
                    f"/contract/{key}": terms["capabilityRef"][key]
                    for key in ("name", "version", "sha256")
                },
            },
        )
        if snapshot.decision.effect == "deny":
            raise ServiceFault("policy_denied", 403)
        if snapshot.decision.effect == "require_approval":
            # Acceptance approval is already spent on this task. It grants no
            # worker action; the broker independently approves each protected action.
            approval = (
                connection.execute(
                    text(
                        "SELECT policy_activation_id,policy_revision,consumed_claim_id,record "
                        "FROM control.approvals WHERE approval_id=:id"
                    ),
                    {"id": request["approval_id"]},
                )
                .mappings()
                .one_or_none()
            )
            if (
                approval is None
                or approval["record"]["state"] != "consumed"
                or approval["consumed_claim_id"] != task["task_id"]
                or approval["policy_activation_id"] != snapshot.activation_id
                or approval["policy_revision"] != snapshot.revision
            ):
                raise ServiceFault("approval_unavailable", 403)
        limits = self.work.inherited_limits(connection, task["task_id"])
        if now >= request["received_at"] + timedelta(seconds=limits["completionSeconds"]):
            raise ServiceFault("authority_expired", 403)
        return handler, limits

    def prepare(
        self, task_id: UUID, *, recovery: CheckpointLaunch | None = None
    ) -> tuple[WorkerSession, WorkerHandler, dict[str, Any], Any]:
        """Atomically reserve capacity and close duplicate launch before any external execution."""
        with self.store.pools.ordinary.begin() as connection:
            generation = self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            task, request = self._task(connection, task_id)
            handler, _ = self._requirements(connection, task, request, pinned=False)
            value = task["input"]
            if recovery is not None:
                if recovery.recovery.workers is not self:
                    raise ServiceFault("recovery_boundary_unavailable", 403)
                _, value = recovery.validate(connection, task, handler)
        permit = self.work._membership(task["requester_id"])
        handler.process.content()
        validate_instance(handler.registration["inputSchema"], task["input"])
        if recovery is not None:
            recovery.validate_state(value)
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, generation)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            task, request = self._task(connection, task_id)
            handler, limits = self._requirements(connection, task, request, pinned=False)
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
            if previous is not None:
                deadline = min(deadline, datetime.fromisoformat(previous["job"]["completeBy"]))
            terms = task["record"]["acceptedTerms"]
            context = {
                "kind": "task",
                "taskRef": task["record"]["taskRef"],
                **{
                    key: terms[key]
                    for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
                },
            }
            job = dict(
                jobId=str(uuid4()),
                agentId=self.store.settings.instance_id,
                attemptId=str(uuid4()) if previous is None else previous["job"]["attemptId"],
                generation=1 if previous is None else previous["job"]["generation"] + 1,
                context=context,
                role="capability",
                handlerRef=handler.registration["handlerRef"],
                launchProfileRef=handler.registration["launchProfileRef"],
                contractRef=terms["capabilityRef"],
                inputRefs=[],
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
                sessionId=str(uuid4()),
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
            charge(connection, 32768, OUTPUT_BYTES)
            if recovery is not None and previous is not None:
                recovery.commit(connection, task, previous)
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
                    "result": uuid4(),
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
        current = connection.execute(
            text(
                "SELECT generation FROM control.coordinator "
                "WHERE singleton AND expires_at>clock_timestamp()"
            )
        ).scalar_one_or_none()
        if (
            current != row["coordinator_generation"]
            or opaque.coordinator_generation != current
            or session["state"] != "active"
            or session["generation"] != job["generation"]
            or opaque.generation != job["generation"]
            or session["context"] != job["context"]
            or job["state"] not in {"starting", "running"}
            or datetime.now(UTC) >= datetime.fromisoformat(session["expiresAt"])
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        task, request = self._task(connection, row["task_id"])
        handler, limits = self._requirements(connection, task, request, pinned=True)
        return BrokerContext(
            job=job,
            identity=self.work._identity(request),
            peer_agent=task["requester_id"],
            allowed_adapters=handler.adapters,
            trusted_facts={},
            authority_started_at=request["received_at"],
            inherited_limits=({key: value for key, value in limits.items() if type(value) is int},),
        )

    def replace_session(self, previous: WorkerSession) -> WorkerSession:
        """Fence an old bound stream before attaching a replacement; never launch another job.

        This installed supervisor compatibility operation is not exposed over HTTP.
        It does not resume code or permit automatic execution repetition.
        """
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.context(connection, previous)
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": previous.job_id},
                )
                .mappings()
                .one()
            )
            job, session = row["job"], row["session"]
            now = timestamp(datetime.now(UTC))
            job.update(generation=job["generation"] + 1, updatedAt=now)
            session.update(sessionId=str(uuid4()), generation=job["generation"], issuedAt=now)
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
            return WorkerSession(
                previous.job_id, token, job["generation"], previous.coordinator_generation
            )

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

    def action(self, session: WorkerSession, proposal: dict[str, Any]) -> Any:
        """Route only typed operation selections to the broker; never execute stdout commands."""
        if set(proposal) != {"actionKey", "adapterRef", "path", "parameters"}:
            raise ServiceFault("invalid_request", 400)
        result = self.broker.execute(
            session,
            proposal["actionKey"],
            proposal["adapterRef"],
            proposal["path"],
            proposal["parameters"],
        )
        return {"intent": result.intent, "receipt": result.receipt, "result": result.result}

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
                task, _ = self._task(connection, task_id)
                task["record"]["executionObservation"].update(
                    state="running", observedAt=timestamp(datetime.now(UTC))
                )
                self.work._save_task(connection, task)
            dispatch_attempted = True
            if isinstance(handler.process, InstalledContainer):
                if self.restricted is None:
                    raise ServiceFault("restricted_profile_unavailable")
                outcome = self.restricted.run(
                    handler.process,
                    job,
                    value,
                    guard=lambda: self.guard(session),
                    action=lambda proposal: self.action(session, proposal),
                )
            else:
                outcome = self.runner.run(
                    handler.process,
                    job,
                    value,
                    guard=lambda: self.guard(session),
                    action=lambda proposal: self.action(session, proposal),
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
        """Persist content and provider/schema outcomes atomically, only after observed exit."""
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
            self.work._advance_task(connection, task)
            now = timestamp(datetime.now(UTC))
            if (
                encoded is not None
                and task["record"]["lifecycle"] == "open"
                and task["record"]["cancellation"]["state"] == "none"
                and datetime.now(UTC) < row["delete_by"]
            ):
                connection.execute(
                    text("INSERT INTO payload.worker_results VALUES (:task,:content)"),
                    {"task": row["task_id"], "content": encoded},
                )
                task["record"]["resultRef"] = {
                    "ownerAgentId": self.store.settings.instance_id,
                    "artifactId": str(row["result_id"]),
                    "sha256": hashlib.sha256(encoded).hexdigest(),
                    "mediaType": "application/json",
                }
            view = task["record"]
            stopping = view["cancellation"]["state"] != "none"
            view["executionObservation"].update(
                state=("not_started" if outcome.execution == "not_started" else "stopped")
                if stopping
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
            )
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET running=running-1,"
                    "return_reserved=return_reserved-1 WHERE singleton"
                )
            )

    @staticmethod
    def _revoke(
        connection: Connection,
        row: dict[str, Any],
        state: str,
        now: str,
        worker_instance: str | None = None,
        *,
        never_started: bool = False,
    ) -> None:
        job, session = row["job"], row["session"]
        job.update(state=state, updatedAt=now)
        if state == "stopped":
            observation = uuid4()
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
        session.update(state="revoked", revokedAt=now)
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
        """Revoke stale sessions and retain uncertainty/reservations; never relaunch blindly."""
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            rows = connection.execute(
                text(
                    "SELECT * FROM control.worker_jobs WHERE session_active AND "
                    "(holder<>:holder OR job_id=:id) FOR UPDATE"
                ),
                {"holder": self.holder, "id": job_id},
            ).mappings()
            for row in rows:
                now = timestamp(datetime.now(UTC))
                self._revoke(connection, dict(row), "lost", now)
                task, _ = self._task(connection, row["task_id"])
                view = task["record"]
                if view["lifecycle"] == "open":
                    view.update(progress="recovering", waitReasons=[])
                view["executionObservation"].update(state="unknown", observedAt=now)
                view.update(revision=view["revision"] + 1, updatedAt=now)
                if view["cancellation"]["state"] == "requested":
                    view["cancellation"].update(state="unconfirmed", updatedAt=now)
                self.work._save_task(connection, task)

    def poll(self) -> None:
        """Observe readiness and start in durable owner order without waiting for completion."""
        self.interrupted()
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
                self.executions.add(self.executor.submit(self.run_prepared, *prepared))
            except RuntimeError:
                # Durable launch intent is retained even on executor shutdown.
                self.interrupted(prepared[0].job_id)

    def return_pending(self, session: WorkerSession, outcome: ProcessOutcome) -> None:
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
            now = timestamp(datetime.now(UTC))
            self._revoke(connection, dict(row), "stopped", now, outcome.worker_instance)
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
            if not result:
                return self.work.cancellation.view(connection, task)
            content = connection.execute(
                text(
                    "SELECT r.content,j.delete_by FROM payload.worker_results r "
                    "JOIN control.worker_jobs j USING(task_id) WHERE task_id=:id"
                ),
                {"id": task_id},
            ).one_or_none()
            if content is None:
                raise ServiceFault("not_found", 404)
            if datetime.now(UTC) >= content.delete_by:
                raise ServiceFault("content_expired", 410)
            return bytes(content.content)

    def close(self) -> None:
        """Close the owned broker transport after executor shutdown."""
        self.executor.shutdown(wait=True, cancel_futures=True)
        self.broker.http.close()
