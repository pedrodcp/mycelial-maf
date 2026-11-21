"""Installed decision compatibility boundary with durable admission and live activation.

No HTTP ingress can submit these jobs. Application integrations supply a trusted
context guard and explicitly minimised input; owner API/SDK/CLI registration and
activation remain separate. Production planner/validation integration belongs to
its later ticket. This store never resolves secret handles or grants work scope.
"""

from __future__ import annotations

import hashlib
import secrets
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Any, Literal, cast
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.broker import OperationRegistry
from mycelial.decisions import DecisionResult, DecisionRunner, failed_decision
from mycelial.launcher_http import LauncherClient, RestrictedProcess
from mycelial.policy import Effect, PolicyDecision, bounded_model, evaluate_policy
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_quota_accounting import bind_quota_owner, require_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.work import timestamp
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.worker_limits import decision_seconds

CheckRole = Literal["policy_check", "planning_condition"]
_CHECK_FIELDS: dict[CheckRole, str] = {"policy_check": "effect", "planning_condition": "outcome"}
_CHECK_RESULT_LIMIT = 4096


@dataclass(frozen=True, repr=False)
class DecisionSession:
    """Keep bearer possession outside worker content and ordinary logging."""

    job_id: UUID
    token: str


def decision_invocation_id(role: str, *facts: Any) -> UUID:
    """Derive a wire-compatible job ID from exact owning operation facts."""
    return UUID(bytes=_decision_fingerprint(role, *facts)[:16], version=4)


def _decision_fingerprint(role: str, *facts: Any) -> bytes:
    return hashlib.sha256(rfc8785.dumps(["mycelial:decision:v1", role, *facts])).digest()


class DecisionStore:
    """Reserve decision capacity independently of capability and control executors."""

    def __init__(
        self,
        policy: PolicyStore,
        catalog: WorkerCatalog,
        context_guard: Callable[[Connection, dict[str, Any]], None],
        *,
        launcher: LauncherClient | None = None,
        operations: OperationRegistry | None = None,
    ) -> None:
        """Require an installed context authority, never a callable supplied over the wire."""
        self.policy, self.catalog = policy, catalog
        self.store, self.context_guard = policy.store, context_guard
        self.holder, self.launcher = uuid4(), launcher
        self._check_results: OrderedDict[UUID, tuple[str, str]] = OrderedDict()
        self._check_results_lock = Lock()
        self.runner = DecisionRunner(
            RestrictedProcess(launcher) if launcher is not None else None, operations=operations
        )

    def evaluate_policy(
        self,
        operation: str,
        trusted_facts: dict[str, Any],
        context: dict[str, Any],
        complete_by: datetime,
    ) -> PolicyDecision:
        """Run required checks outside DB locks, then recheck all authority together.

        This compatibility result is a decision for the installed caller's current
        operation, never a reusable dispatch permit. Broker/admission paths retain
        their existing fail-closed custom-check gate until their owning integration.
        An exact captured retry may use a completed check's transient effect.
        A new runtime cannot recover that effect or start the spent job again.
        """
        try:
            if complete_by.tzinfo is None:
                raise ServiceFault("invalid_request", 400)
            complete_by = complete_by.astimezone(UTC)
            facts = bounded_model(trusted_facts)
            context = bounded_model(context)
            with self.store.pools.ordinary.begin() as connection:
                record, policy = self.policy.current(connection, "policy")
                self.context_guard(connection, context)
                capture_checks = bool(policy["customChecks"]) and self.store.accounting.active(
                    connection
                )

            def policy_guard(connection: Connection) -> None:
                current, _ = self.policy.current(connection, "policy")
                now = datetime.now(UTC)
                if (
                    current != record
                    or now >= complete_by
                    or (
                        context.get("kind") == "task"
                        and now >= datetime.fromisoformat(context["completeBy"])
                    )
                ):
                    raise ServiceFault("policy_changed", 403)

            results: dict[str, Effect] = {}
            for index, reference in enumerate(policy["customChecks"]):
                handler = self.catalog.decision(reference)
                if handler.registration["role"] != "policy_check":
                    return PolicyDecision("deny", "custom_check_denied")
                value = {"operation": operation, "facts": facts}
                if capture_checks:
                    fingerprint = _decision_fingerprint(
                        "policy_check",
                        self.store.settings.instance_id,
                        record["activationId"],
                        operation,
                        context,
                        facts,
                        timestamp(complete_by),
                        index,
                        reference,
                    )
                    effect = self._evaluate_check(
                        UUID(bytes=fingerprint[:16], version=4),
                        reference,
                        context,
                        value,
                        complete_by,
                        role="policy_check",
                        request_sha256=fingerprint.hex(),
                        guard=policy_guard,
                    )
                    if effect is None:
                        return PolicyDecision("deny", "custom_check_denied")
                else:
                    result = self.execute(uuid4(), reference, context, value, complete_by)
                    effect = (
                        result.output["effect"]
                        if result.state == "valid" and result.output is not None
                        else None
                    )
                results[reference["sha256"]] = cast(Effect, effect or "deny")
            with self.store.pools.ordinary.begin() as connection:
                current, body = self.policy.current(connection, "policy")
                self.context_guard(connection, context)
                if current != record or datetime.now(UTC) >= complete_by:
                    return PolicyDecision("deny", "policy_changed")
                for reference in body["customChecks"]:
                    self.policy.require_definition(connection, "custom_handler", reference)
                return evaluate_policy(
                    body,
                    operation,
                    facts,
                    self.policy.registry,
                    custom_check=lambda ref: results.get(ref["sha256"], "deny"),
                )
        except ServiceFault, SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
            return PolicyDecision("deny", "custom_check_denied")

    def evaluate_condition(
        self,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        value: Any,
        complete_by: datetime,
        *,
        guard: Callable[[Connection], None],
    ) -> str:
        """Use one planning condition occurrence under its current owning attempt."""
        if self.catalog.decision(reference).registration["role"] != "planning_condition":
            raise ServiceFault("installed_handler_unavailable", 403)
        if complete_by.tzinfo is None:
            raise ServiceFault("invalid_request", 400)
        complete_by = complete_by.astimezone(UTC)
        context = bounded_model(context)
        value = bounded_model({"input": value})["input"]
        with self.store.pools.ordinary.begin() as connection:
            captured = self.store.accounting.active(connection)
        fingerprint = _decision_fingerprint(
            "planning_condition", str(invocation), reference, context, value, timestamp(complete_by)
        )
        return (
            self._evaluate_check(
                invocation,
                reference,
                context,
                value,
                complete_by,
                role="planning_condition",
                request_sha256=fingerprint.hex() if captured else None,
                guard=guard,
            )
            or "error"
        )

    def _evaluate_check(
        self,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        value: Any,
        complete_by: datetime,
        *,
        role: CheckRole,
        request_sha256: str | None,
        guard: Callable[[Connection], None],
    ) -> str | None:
        if request_sha256 is not None:
            saved = self._check_result(
                invocation, request_sha256, reference, context, complete_by, guard
            )
            if saved is not None:
                return saved
        result = self._execute(
            invocation,
            reference,
            context,
            value,
            complete_by,
            guard=guard,
            require_quota=request_sha256 is not None,
        )
        if result.state != "valid" or result.output is None:
            return None
        outcome = cast(str, result.output[_CHECK_FIELDS[role]])
        if request_sha256 is not None:
            process = result.process
            if (
                process is None
                or process.worker_instance is None
                or process.execution != "completed"
            ):
                return None
            with self._check_results_lock:
                self._check_results[invocation] = (request_sha256, outcome)
                if len(self._check_results) > _CHECK_RESULT_LIMIT:
                    self._check_results.popitem(last=False)
        return outcome

    def _check_result(
        self,
        invocation: UUID,
        request_sha256: str,
        reference: dict[str, str],
        context: dict[str, Any],
        complete_by: datetime,
        guard: Callable[[Connection], None],
    ) -> str | None:
        """Check the live holder, stop evidence, current authority and signed admission."""
        with self._check_results_lock:
            saved = self._check_results.get(invocation)
        if saved is None or saved[0] != request_sha256:
            return None
        with self.store.pools.ordinary.begin() as connection:
            self.policy._lock_authority(connection)
            guard(connection)
            self.context_guard(connection, context)
            if datetime.now(UTC) >= complete_by:
                raise ServiceFault("authority_expired", 403)
            retained = connection.execute(
                text("""
                    SELECT 1 FROM control.decision_jobs d
                    JOIN control.worker_evidence e ON e.observation_id=
                        CAST(d.job->'supervisorEvidenceRef'->>'artifactId' AS uuid)
                    WHERE d.job_id=:job AND d.holder=:holder AND NOT d.occupied
                        AND d.outcome='valid' AND e.record->>'state'='stopped'
                        AND d.job->>'state'='stopped' AND d.session->>'state'='revoked'
                        AND e.record->>'jobId'=d.job_id::text
                        AND e.record->>'generation'=d.job->>'generation'
                        AND e.record->>'workerInstanceId'=d.worker_instance
                        AND e.record->>'supervisorId'=d.holder::text
                """),
                {"job": invocation, "holder": self.holder},
            ).scalar_one_or_none()
            if retained is None:
                raise ServiceFault("job_authority_unavailable", 403)
            handler = self.catalog.decision(reference)
            if (
                self.policy.require_definition(connection, "custom_handler", reference)
                != handler.registration
            ):
                raise ServiceFault("installed_handler_unavailable", 403)
            require_storage_quota(
                self.store, connection, uuid5(invocation, "decision-launch"), required=True
            )
        handler.process.content()
        return saved[1]

    def prepare(
        self,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        value: Any,
        complete_by: datetime,
        *,
        guard: Callable[[Connection], None] | None = None,
    ) -> tuple[DecisionSession, dict[str, Any], Any]:
        """Spend one stable invocation once; no output/error permits automatic repetition."""
        if invocation.version != 4 or complete_by.tzinfo is None:
            raise ServiceFault("invalid_request", 400)
        complete_by = complete_by.astimezone(UTC)
        handler = self.catalog.decision(reference)
        context = bounded_model(context)
        validate_record("ExecutionContext", context)
        # JSON round trip snapshots the input before checking or dispatching it;
        # no retained mutable caller reference can substitute different input.
        normal = bounded_model({"input": value})["input"]
        validate_instance(handler.registration["inputSchema"], normal)
        handler.process.content()
        with self.store.pools.ordinary.begin() as connection:
            self.policy._lock_authority(connection)
            if guard is not None:
                guard(connection)
            check_disk(connection, dispatch=True)
            self.context_guard(connection, context)
            registration = self.policy.require_definition(connection, "custom_handler", reference)
            if registration != handler.registration:
                raise ServiceFault("installed_handler_unavailable", 403)
            limits = self.policy.limits(connection)
            occupied = connection.execute(
                text("SELECT count(*) FROM control.decision_jobs WHERE occupied")
            ).scalar_one()
            if occupied >= min(2, limits["decisionWorkerLimit"]):
                raise ServiceFault("busy", 429)
            if (
                connection.execute(
                    text("SELECT 1 FROM control.decision_jobs WHERE job_id=:id"), {"id": invocation}
                ).scalar_one_or_none()
                is not None
            ):
                raise ServiceFault("job_already_dispatched", 409)
            role, now = registration["role"], datetime.now(UTC)
            maximum = decision_seconds(role)
            seconds = min(
                maximum, limits["customCheckSeconds" if maximum == 1 else "plannerSeconds"]
            )
            deadline = min(complete_by, now + timedelta(seconds=5 + seconds))
            if context["kind"] == "task":
                deadline = min(deadline, datetime.fromisoformat(context["completeBy"]))
            if deadline <= now:
                raise ServiceFault("authority_expired", 403)
            job = dict(
                jobId=str(invocation),
                agentId=self.store.settings.instance_id,
                attemptId=str(invocation),
                generation=1,
                context=context,
                role=role,
                handlerRef=registration["handlerRef"],
                launchProfileRef=registration["launchProfileRef"],
                inputRefs=[],
                state="running",
                createdAt=timestamp(now),
                updatedAt=timestamp(now),
                completeBy=timestamp(deadline),
                decisionSeconds=seconds,
            )
            session = dict(
                sessionId=str(uuid4()),
                agentId=job["agentId"],
                jobId=job["jobId"],
                generation=1,
                context=context,
                role=role,
                scopes=["job:input:read", "job:result:write"],
                issuedAt=timestamp(now),
                expiresAt=job["completeBy"],
                state="active",
            )
            validate_record("WorkerJob", job)
            validate_record("JobSessionRecord", session)
            token = secrets.token_urlsafe(32)
            binding = hashlib.sha256(
                rfc8785.dumps([reference, context, normal, timestamp(complete_by)])
            ).hexdigest()
            bind_quota_owner(connection, uuid5(invocation, "decision-launch"), binding)
            charge(connection, 32768, 0)
            connection.execute(
                text(
                    "INSERT INTO control.decision_jobs VALUES "
                    "(:id,:holder,:sha,CAST(:job AS jsonb),"
                    "CAST(:session AS jsonb),true,'running',NULL)"
                ),
                dict(
                    id=invocation,
                    holder=self.holder,
                    sha=hashlib.sha256(token.encode()).hexdigest(),
                    job=rfc8785.dumps(job).decode(),
                    session=rfc8785.dumps(session).decode(),
                ),
            )
            return DecisionSession(invocation, token), job, normal

    def _session(self, connection: Connection, session: DecisionSession) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.decision_jobs WHERE job_id=:id FOR UPDATE"),
                {"id": session.job_id},
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or row["holder"] != self.holder
            or not row["occupied"]
            or row["session"]["state"] != "active"
            or not secrets.compare_digest(
                row["session_sha256"], hashlib.sha256(session.token.encode()).hexdigest()
            )
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        return dict(row)

    def guard(
        self, session: DecisionSession, guard: Callable[[Connection], None] | None = None
    ) -> None:
        """Reject old streams, changed/revoked handlers and expired or unavailable contexts."""
        with self.store.pools.ordinary.begin() as connection:
            self.policy._lock_authority(connection)
            row = self._session(connection, session)
            job = row["job"]
            if guard is not None:
                guard(connection)
            if datetime.now(UTC) >= datetime.fromisoformat(job["completeBy"]):
                raise ServiceFault("authority_expired", 403)
            self.context_guard(connection, job["context"])
            body = self.policy.require_definition(connection, "custom_handler", job["handlerRef"])
            if body != self.catalog.decision(job["handlerRef"]).registration:
                raise ServiceFault("installed_handler_unavailable", 403)

    def execute(
        self,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        value: Any,
        complete_by: datetime,
        *,
        guard: Callable[[Connection], None] | None = None,
    ) -> DecisionResult:
        """Execute one reserved job; uncertain stopping keeps its durable slot occupied."""
        return self._execute(invocation, reference, context, value, complete_by, guard=guard)

    def _execute(
        self,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        value: Any,
        complete_by: datetime,
        *,
        guard: Callable[[Connection], None] | None,
        require_quota: bool = False,
    ) -> DecisionResult:
        session, job, normal = self.prepare(
            invocation, reference, context, value, complete_by, guard=guard
        )
        result = self.runner.run(
            self.catalog.decision(reference), job, normal, guard=lambda: self.guard(session, guard)
        )
        with self.store.pools.ordinary.begin() as connection:
            self.policy._lock_authority(connection)
            row = self._session(connection, session)
            # Recheck activation/context in the same serialisation order as
            # revocation before admitting the result to its installed consumer.
            try:
                if guard is not None:
                    guard(connection)
                self.context_guard(connection, job["context"])
                self.policy.require_definition(connection, "custom_handler", reference)
                if datetime.now(UTC) >= datetime.fromisoformat(job["completeBy"]):
                    raise ServiceFault("authority_expired", 403)
                if require_quota:
                    require_storage_quota(
                        self.store, connection, uuid5(invocation, "decision-launch"), required=True
                    )
            except ServiceFault:
                result = failed_decision(job["role"], result.process)
            stopped = result.process is not None and result.process.worker_instance is not None
            self._close(
                connection,
                row,
                result.state,
                stopped,
                result.process.worker_instance if result.process is not None else None,
            )
        return result

    @staticmethod
    def _close(
        connection: Connection,
        row: dict[str, Any],
        outcome: str,
        stopped: bool,
        instance: str | None,
    ) -> None:
        job, session = row["job"], row["session"]
        now = timestamp(datetime.now(UTC))
        job.update(state="stopped" if stopped else "lost", updatedAt=now)
        if stopped:
            observation = uuid4()
            never_started = instance is not None and instance.startswith(
                ("runtime-never-started:", "launcher-never-started:")
            )
            evidence = dict(
                observationId=str(observation),
                agentId=job["agentId"],
                jobId=job["jobId"],
                supervisorId=str(row["holder"]),
                generation=job["generation"],
                observedAt=now,
                state="never_started" if never_started else "stopped",
                **({"launchClosed": True} if never_started else {"workerInstanceId": instance}),
            )
            validate_record("SupervisorStopEvidence", evidence)
            connection.execute(
                text("INSERT INTO control.worker_evidence VALUES (:id,CAST(:body AS jsonb))"),
                {"id": observation, "body": rfc8785.dumps(evidence).decode()},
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
                "UPDATE control.decision_jobs SET job=CAST(:job AS jsonb),"
                "session=CAST(:session AS jsonb),occupied=:occupied,outcome=:outcome,"
                "worker_instance=:instance WHERE job_id=:id"
            ),
            dict(
                job=rfc8785.dumps(job).decode(),
                session=rfc8785.dumps(session).decode(),
                occupied=not stopped,
                outcome=outcome,
                instance=instance,
                id=row["job_id"],
            ),
        )

    def reconcile(self, invocation: UUID) -> None:
        """Close an interrupted restricted job by stable identity, never relaunch it.

        Trusted development workers without independent stopping evidence remain
        occupied. An unavailable launcher cannot free capacity. No caller-supplied
        worker evidence is accepted by this boundary.
        """
        if self.launcher is None:
            raise ServiceFault("supervisor_stop_unknown")
        outcome = self.launcher.call("close", {"jobId": str(invocation)})
        instance = outcome.get("worker_instance")
        if outcome.get("execution") == "not_started" and outcome.get("launch_closed") is True:
            instance = "launcher-never-started:" + str(invocation)
        if not isinstance(instance, str) or not instance.startswith(
            ("rootless-container:", "launcher-never-started:")
        ):
            raise ServiceFault("supervisor_stop_unknown")
        with self.store.pools.control.begin() as connection:
            self.policy._lock_authority(connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.decision_jobs WHERE job_id=:id FOR UPDATE"),
                    {"id": invocation},
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("not_found", 404)
            if row["occupied"]:
                self._close(connection, dict(row), "interrupted", True, instance)
