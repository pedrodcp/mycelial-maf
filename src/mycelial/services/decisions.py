"""Installed decision compatibility boundary with durable admission and live activation.

No HTTP ingress can submit these jobs. Application integrations supply a trusted
context guard and explicitly minimised input; owner API/SDK/CLI registration and
activation remain separate. Production planner/validation integration belongs to
its later ticket. This store never resolves secret handles or grants work scope.
"""

from __future__ import annotations

import copy
import hashlib
import secrets
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Any, Final, Literal, cast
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
from mycelial.services.recovery_session_change_types import (
    DecisionJobState,
    JobRootLink,
    SessionOperation,
    StopEvidenceFacts,
    derived_identity,
)
from mycelial.services.recovery_session_changes import bind_session_quota
from mycelial.services.restore_gate import require_restored_class
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.work import digest, timestamp
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.worker_limits import decision_seconds

CheckRole = Literal["policy_check", "planning_condition"]
_CHECK_FIELDS: dict[CheckRole, str] = {"policy_check": "effect", "planning_condition": "outcome"}
_CHECK_RESULT_LIMIT = 4096
# Session capture (ticket 47, D1-D5) records decision jobs in this one family.
_FAMILY: Final = "decision_jobs"
# Only a published close with installed stop evidence may expose a retained result.
_RELEASING_CLOSES = frozenset({"decision_closed", "decision_reconciled"})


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


def decision_change_key(job_id: UUID, operation: SessionOperation) -> UUID:
    """Name the one session change of an operation on a stable decision job.

    Each decision job has one generation, so every operation happens at most
    once per job; exact retries and restarts derive the same key.
    """
    return uuid5(job_id, operation)


def decision_job_state(
    row: Mapping[str, Any], evidence: Mapping[str, Any] | None = None
) -> DecisionJobState:
    """Describe one ``decision_jobs`` row with closed facts and digests only.

    The token verifier (``session_sha256``), the decision input, its output and
    the worker instance string never enter the state: the job, session,
    context, handler reference, evidence and instance are bound by digest.
    Raises ``ValueError`` (pydantic validation) for a row it cannot describe.
    """
    job, session, instance = row["job"], row["session"], row["worker_instance"]
    stop = None
    if evidence is not None:
        if instance is None:
            raise ValueError("decision_worker_instance_required")
        stop = StopEvidenceFacts(
            evidenceId=evidence["observationId"],
            evidenceSha256=digest(evidence),
            state=evidence["state"],
            generation=evidence["generation"],
            observedAt=evidence["observedAt"],
            workerInstanceSha256=hashlib.sha256(instance.encode()).hexdigest(),
        )
    return DecisionJobState(
        jobId=str(row["job_id"]),
        role=job["role"],
        holderId=str(row["holder"]),
        sessionId=session["sessionId"],
        generation=job["generation"],
        quotaOwnerId=str(uuid5(UUID(str(row["job_id"])), "decision-launch")),
        handlerSha256=digest(job["handlerRef"]),
        contextSha256=digest(job["context"]),
        jobState=job["state"],
        sessionState=session["state"],
        occupied=row["occupied"],
        outcome=row["outcome"],
        jobSha256=digest(job),
        sessionRecordSha256=digest(session),
        createdAt=job["createdAt"],
        expiresAt=session["expiresAt"],
        revokedAt=session.get("revokedAt"),
        stopEvidence=stop,
    )


def _closed_records(
    row: Mapping[str, Any],
    *,
    stopped: bool,
    instance: str | None,
    clock: str,
    observation: UUID | None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]:
    """Build the closed job, revoked session and optional stop evidence of one row.

    Only installed stop evidence makes the job ``stopped``; otherwise it is
    ``lost``. Once set, ``revokedAt`` never changes: a launcher reconciliation
    (D4) of a job already closed as lost (D3) keeps its original revocation
    clock. The row itself is not modified.
    """
    job, session = copy.deepcopy(dict(row["job"])), copy.deepcopy(dict(row["session"]))
    job.update(state="stopped" if stopped else "lost", updatedAt=clock)
    evidence = None
    if stopped:
        if observation is None:
            raise ValueError("decision_observation_required")
        never_started = instance is not None and instance.startswith(
            ("runtime-never-started:", "launcher-never-started:")
        )
        evidence = dict(
            observationId=str(observation),
            agentId=job["agentId"],
            jobId=job["jobId"],
            supervisorId=str(row["holder"]),
            generation=job["generation"],
            observedAt=clock,
            state="never_started" if never_started else "stopped",
            **({"launchClosed": True} if never_started else {"workerInstanceId": instance}),
        )
        validate_record("SupervisorStopEvidence", evidence)
        job["supervisorEvidenceRef"] = {
            "ownerAgentId": job["agentId"],
            "artifactId": str(observation),
        }
    session.update(state="revoked", revokedAt=session.get("revokedAt") or clock)
    validate_record("WorkerJob", job)
    validate_record("JobSessionRecord", session)
    return job, session, evidence


def _launch_records(
    agent: str,
    invocation: UUID,
    session_id: UUID,
    context: dict[str, Any],
    registration: dict[str, Any],
    seconds: int,
    created: str,
    complete_by: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build the validated running job and active session of one decision launch."""
    job = dict(
        jobId=str(invocation),
        agentId=agent,
        attemptId=str(invocation),
        generation=1,
        context=context,
        role=registration["role"],
        handlerRef=registration["handlerRef"],
        launchProfileRef=registration["launchProfileRef"],
        inputRefs=[],
        state="running",
        createdAt=created,
        updatedAt=created,
        completeBy=complete_by,
        decisionSeconds=seconds,
    )
    session = dict(
        sessionId=str(session_id),
        agentId=job["agentId"],
        jobId=job["jobId"],
        generation=1,
        context=context,
        role=job["role"],
        scopes=["job:input:read", "job:result:write"],
        issuedAt=created,
        expiresAt=complete_by,
        state="active",
    )
    validate_record("WorkerJob", job)
    validate_record("JobSessionRecord", session)
    return job, session


@dataclass(frozen=True)
class _Closing:
    """What a committed close still needs before its result may be used.

    ``key`` names a relay to publish after the owning commit (``None`` for the
    legacy path or a sticky gap). ``released`` reports that installed stop
    evidence freed the slot (D2/D4); a lost close (D3) never does.
    """

    captured: bool
    released: bool
    key: UUID | None = None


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
            retained = (
                connection.execute(
                    text("""
                    SELECT d.job_id,d.holder,d.job,d.session,d.occupied,d.outcome,
                        d.worker_instance,e.record AS evidence
                    FROM control.decision_jobs d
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
                )
                .mappings()
                .one_or_none()
            )
            if retained is None:
                raise ServiceFault("job_authority_unavailable", 403)
            if self.store.session.active(connection):
                self._require_published_close(connection, dict(retained))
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

    def _require_published_close(self, connection: Connection, row: Mapping[str, Any]) -> None:
        """D5: reuse a retained result only after its exact close was published.

        The latest change of the job must be a published D2/D4 close whose
        recorded state equals the current row: the same job, generation,
        holder, worker instance digest and stop evidence. A pending or gapped
        close, a lost close or an uncaptured job is refused.
        """
        try:
            current = decision_job_state(row, row["evidence"])
        except ValueError:
            raise ServiceFault("job_authority_unavailable", 403) from None
        closed = self.store.session.finished_decision(connection, row["job_id"], current)
        if closed is not None:
            # The marker of a finished job proves the same close (ticket 62).
            if closed not in _RELEASING_CLOSES or current.holderId != str(self.holder):
                raise ServiceFault("job_authority_unavailable", 403)
            return
        chain = self.store.session.chain(connection, _FAMILY, row["job_id"])
        if chain is None:
            raise ServiceFault("job_authority_unavailable", 403)
        chain.require_published()
        history = self.store.session.relays(connection, _FAMILY, row["job_id"])
        latest = history[-1] if history else None
        if (
            latest is None
            or latest.terminal is None
            or latest.capsule.plan.operation not in _RELEASING_CLOSES
            or latest.capsule.after != current
            or current.holderId != str(self.holder)
        ):
            raise ServiceFault("job_authority_unavailable", 403)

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
            captured = self.store.session.active(connection)
            if captured:
                # A close whose relay is still pending or gapped keeps its slot
                # until the terminal exists (D2/D4): count it as occupied.
                occupied = connection.execute(
                    text("""
                        SELECT count(*) FROM control.decision_jobs d WHERE d.occupied
                            OR EXISTS(SELECT FROM control.recovery_session_changes c
                                WHERE c.family='decision_jobs' AND c.subject=d.job_id
                                    AND c.terminal_receipt IS NULL)
                            OR EXISTS(SELECT FROM control.recovery_session_gaps g
                                WHERE g.family='decision_jobs' AND g.subject=d.job_id)
                    """)
                ).scalar_one()
            else:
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
            # A captured job derives its session ID so an exact retry after an
            # interrupted launch reproduces the reserved intent (D1).
            session_id = derived_identity(invocation, "decision-session") if captured else uuid4()
            job, session = _launch_records(
                self.store.settings.instance_id,
                invocation,
                session_id,
                context,
                registration,
                seconds,
                timestamp(now),
                timestamp(deadline),
            )
            prepared = None
            if captured:
                row = self._launch_row(invocation, job, session)
                after = decision_job_state(row)
                # Reserve the D1 intent before any owning mutation (quota owner,
                # storage charge or the slot itself).
                prepared = self.store.session.prepare(
                    connection,
                    "decision_prepared",
                    invocation,
                    decision_change_key(invocation, "decision_prepared"),
                    None,
                    proposal=after,
                )
                if prepared is not None and prepared.plan.proposal != after:
                    # An interrupted earlier attempt reserved the first clocks;
                    # reuse them exactly or refuse. They never extend a bound.
                    original = prepared.plan.proposal
                    if (
                        not isinstance(original, DecisionJobState)
                        or datetime.fromisoformat(original.expiresAt) > deadline
                    ):
                        raise ServiceFault("journal_conflict", 409)
                    if datetime.fromisoformat(original.expiresAt) <= now:
                        raise ServiceFault("authority_expired", 403)
                    job, session = _launch_records(
                        self.store.settings.instance_id,
                        invocation,
                        session_id,
                        context,
                        registration,
                        seconds,
                        original.createdAt,
                        original.expiresAt,
                    )
                    row = self._launch_row(invocation, job, session)
                    after = decision_job_state(row)
                    if after != original:
                        raise ServiceFault("journal_conflict", 409)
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
            if prepared is not None:
                self.store.session.save(connection, prepared, after)
        if prepared is not None:
            # The D1 terminal must exist before the process is dispatched.
            self._publish(prepared.key)
        return DecisionSession(invocation, token), job, normal

    def _launch_row(
        self, invocation: UUID, job: dict[str, Any], session: dict[str, Any]
    ) -> dict[str, Any]:
        """Return the safe columns of a new occupied row (never the token verifier)."""
        return dict(
            job_id=invocation,
            holder=self.holder,
            job=job,
            session=session,
            occupied=True,
            outcome="running",
            worker_instance=None,
        )

    def _publish(self, key: UUID) -> None:
        """Publish a committed relay before acknowledgement or dispatch, or deny."""
        if not self._try_publish(key):
            raise ServiceFault("journal_capture_pending")

    def _try_publish(self, key: UUID) -> bool:
        """Publish a committed relay; a failure leaves it pending for ``publish_due``."""
        try:
            self.store.session.publish(key)
        except ServiceFault, OSError, SQLAlchemyError:
            return False
        return True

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
            # A restored agent stops its new work when the operator closes the class.
            require_restored_class(connection, "execute")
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
                # A refusal is an SQL fault, and the close below still needs the transaction.
                with connection.begin_nested():
                    require_restored_class(connection, "execute")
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
            closing = self._close(
                connection,
                row,
                result.state,
                stopped,
                result.process.worker_instance if result.process is not None else None,
            )
        if closing.captured:
            # D2: the result reaches its consumer only after the published close.
            # A lost close (D3, including decision 8's degraded D2) never yields
            # a result; its relay is still published when custody allows.
            published = closing.key is not None and self._try_publish(closing.key)
            if not (closing.released and published):
                result = failed_decision(job["role"], result.process)
        return result

    def _close(
        self,
        connection: Connection,
        row: dict[str, Any],
        outcome: str,
        stopped: bool,
        instance: str | None,
    ) -> _Closing:
        """Close a decision job under its row lock; only stop evidence frees the slot.

        With capture inactive this is the legacy close. With capture active a
        close with installed stop evidence is D2 (``decision_closed``) or, for
        a launcher reconciliation, D4 (``decision_reconciled``). Without
        evidence it is the mandatory D3 ``decision_lost`` close. If a D2 close
        cannot be captured (custody loss, an unpublished chain or a refused
        relay), decision 8 degrades it to D3: the session is revoked, the
        stop observation is discarded, the slot stays occupied and the consumer
        receives ``failed_decision``. A D4 failure is refused instead, so the
        slot stays occupied.
        """
        if not self.store.session.active(connection):
            job, session, evidence = _closed_records(
                row,
                stopped=stopped,
                instance=instance,
                clock=timestamp(datetime.now(UTC)),
                observation=uuid4(),
            )
            self._write_close(connection, row["job_id"], job, session, evidence, outcome, instance)
            return _Closing(captured=False, released=stopped)
        if stopped:
            operation: SessionOperation = (
                "decision_reconciled" if outcome == "interrupted" else "decision_closed"
            )
            try:
                # The savepoint keeps a refused D2 from leaving partial SQL
                # behind before it degrades to the D3 shape.
                with connection.begin_nested():
                    return self._close_stopped(connection, row, operation, outcome, instance)
            except (ServiceFault, OSError, SQLAlchemyError, ValueError) as error:
                if operation == "decision_reconciled":
                    if isinstance(error, ValueError):
                        raise ServiceFault("journal_invalid_request", 400) from None
                    raise
            outcome = failed_decision(row["job"]["role"]).state
        return self._close_lost(connection, row, outcome)

    def _close_stopped(
        self,
        connection: Connection,
        row: dict[str, Any],
        operation: SessionOperation,
        outcome: str,
        instance: str | None,
    ) -> _Closing:
        """Commit an ordinary D2/D4 close bound to the fully published D1 chain."""
        job_id = row["job_id"]
        chain = self.store.session.chain(connection, _FAMILY, job_id)
        if chain is None:
            # A job prepared before enrollment has no captured root.
            raise ServiceFault("worker_launch_capture_required", 409)
        chain.require_published()
        root, parent = chain.link()
        before = decision_job_state(row)
        observation = derived_identity(job_id, f"decision-evidence:{operation}")

        def closed(clock: str) -> tuple[dict[str, Any], dict[str, Any] | None, DecisionJobState]:
            job, session, evidence = _closed_records(
                row, stopped=True, instance=instance, clock=clock, observation=observation
            )
            after_row = row | dict(
                job=job, session=session, occupied=False, outcome=outcome, worker_instance=instance
            )
            return after_row, evidence, decision_job_state(after_row, evidence)

        after_row, evidence, after = closed(timestamp(datetime.now(UTC)))
        prepared = self.store.session.prepare(
            connection,
            operation,
            job_id,
            decision_change_key(job_id, operation),
            before,
            root=root,
            parent_hash=parent,
            proposal=after,
        )
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        if prepared.plan.proposal != after:
            # Reuse the reserved clock of an interrupted earlier close exactly.
            original = prepared.plan.proposal
            if not isinstance(original, DecisionJobState) or original.stopEvidence is None:
                raise ServiceFault("journal_conflict", 409)
            after_row, evidence, after = closed(original.stopEvidence.observedAt)
            if after != original:
                raise ServiceFault("journal_conflict", 409)
        # Decision 54: the close's relay charge is owned by its session intent.
        bind_session_quota(connection, prepared)
        self._write_close(
            connection,
            job_id,
            after_row["job"],
            after_row["session"],
            evidence,
            outcome,
            instance,
        )
        self.store.session.save(connection, prepared, after)
        return _Closing(captured=True, released=True, key=prepared.key)

    def _close_lost(self, connection: Connection, row: dict[str, Any], outcome: str) -> _Closing:
        """Commit the mandatory D3 close: revoke the session and keep the slot occupied.

        It always commits. Without custody, an authenticated chain or a valid
        relay it records a sticky gap instead, so slot reuse and retained
        result reuse stay denied with the proof pending explicitly.
        """
        job_id = row["job_id"]
        key = decision_change_key(job_id, "decision_lost")

        def closed(clock: str) -> tuple[dict[str, Any], DecisionJobState]:
            job, session, _ = _closed_records(
                row, stopped=False, instance=None, clock=clock, observation=None
            )
            after_row = row | dict(
                job=job, session=session, occupied=True, outcome=outcome, worker_instance=None
            )
            return after_row, decision_job_state(after_row)

        after_row, after = closed(timestamp(datetime.now(UTC)))
        prepared = None
        try:
            # The chain and profile reads run in a savepoint so a database
            # error falls back to the gap without aborting the owning close.
            with connection.begin_nested():
                root, parent, deadline = self._lost_link(connection, job_id)
                prepared = self.store.session.prepare(
                    connection,
                    "decision_lost",
                    job_id,
                    key,
                    decision_job_state(row),
                    root=root,
                    parent_hash=parent,
                    proposal=after,
                    deadline=deadline,
                )
            if prepared is not None and prepared.plan.proposal != after:
                # Reuse the reserved clock of an interrupted earlier close; a
                # proposal that still differs is recorded as a gap below.
                original = prepared.plan.proposal
                if isinstance(original, DecisionJobState) and original.revokedAt is not None:
                    after_row, after = closed(original.revokedAt)
        except ServiceFault, SQLAlchemyError, OSError, ValueError:
            # A row or chain that cannot be described, or a failed read, still
            # commits the restriction; the gap keeps every dependent use denied.
            prepared = None
        self._write_close(
            connection,
            job_id,
            after_row["job"],
            after_row["session"],
            None,
            outcome,
            None,
        )
        if prepared is None or prepared.plan.proposal != after:
            self.store.session.retain_gap(connection, _FAMILY, job_id, key)
            return _Closing(captured=True, released=False)
        # Decision 54: bind the D3 intent before its relay's safety charge.
        bind_session_quota(connection, prepared)
        try:
            self.store.session.save(connection, prepared, after)
        except ServiceFault:
            self.store.session.retain_gap(connection, _FAMILY, job_id, key)
            return _Closing(captured=True, released=False)
        return _Closing(
            captured=True,
            released=False,
            key=prepared.key if prepared.receipt is not None else None,
        )

    def _lost_link(
        self, connection: Connection, job_id: UUID
    ) -> tuple[JobRootLink, str | None, float | None]:
        """Name the D1 root of a lost close, or force a gap when it cannot be resolved.

        A mandatory close may extend a pending or uncaptured root (it never
        authorizes a dependent use). If the chain cannot be authenticated the
        returned deadline has already elapsed, so ``prepare`` treats custody
        as unavailable and the change commits with a gap.
        """
        try:
            chain = self.store.session.chain(connection, _FAMILY, job_id)
        except ServiceFault:
            return JobRootLink(origin="decision_prepared", state="uncaptured"), None, 0.0
        if chain is None:
            return JobRootLink(origin="decision_prepared", state="uncaptured"), None, None
        root, parent = chain.link()
        return root, parent, None

    @staticmethod
    def _write_close(
        connection: Connection,
        job_id: UUID,
        job: dict[str, Any],
        session: dict[str, Any],
        evidence: dict[str, Any] | None,
        outcome: str,
        instance: str | None,
    ) -> None:
        """Apply one close to the locked row; evidence exists only for a stopped job."""
        if evidence is not None:
            connection.execute(
                text("INSERT INTO control.worker_evidence VALUES (:id,CAST(:body AS jsonb))"),
                {"id": UUID(evidence["observationId"]), "body": rfc8785.dumps(evidence).decode()},
            )
        connection.execute(
            text(
                "UPDATE control.decision_jobs SET job=CAST(:job AS jsonb),"
                "session=CAST(:session AS jsonb),occupied=:occupied,outcome=:outcome,"
                "worker_instance=:instance WHERE job_id=:id"
            ),
            dict(
                job=rfc8785.dumps(job).decode(),
                session=rfc8785.dumps(session).decode(),
                occupied=evidence is None,
                outcome=outcome,
                instance=instance,
                id=job_id,
            ),
        )

    def reconcile(self, invocation: UUID) -> None:
        """Close an interrupted restricted job by stable identity, never relaunch it.

        Trusted development workers without independent stopping evidence remain
        occupied. An unavailable launcher cannot free capacity. No caller-supplied
        worker evidence is accepted by this boundary.

        With session capture active this is D4: the close needs the published
        D1 (and any D3) chain, it is refused while custody is unavailable or a
        D3 gap exists (the slot stays occupied), and the call returns only
        after its terminal is published. A repeated call on a closed job
        reports that historical publication and never closes it again.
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
            captured = self.store.session.active(connection)
        if captured:
            # Resume committed relays of this row (D1/D3) without repeating
            # their mutations; a failure leaves them pending and denies below.
            try:
                self.store.session.publish_scope(_FAMILY, invocation)
            except ServiceFault, OSError, SQLAlchemyError:
                pass
        closing = None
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
                closing = self._close(connection, dict(row), "interrupted", True, instance)
            else:
                # An earlier close is acknowledged only once it is published.
                self.store.session.require(connection, _FAMILY, invocation)
        if closing is not None and closing.key is not None:
            self._publish(closing.key)
