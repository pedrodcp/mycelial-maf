"""Commit immutable intent and one dispatch claim before any protected HTTPS I/O.

This installed compatibility boundary is unavailable by default. Ticket 14 owns
the production worker-session adapter; no API can provide its own context or
permission assertions. Policy, membership, identity, deadline and storage checks
remain mandatory here even when the context adapter authorises a job.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.broker import OperationManifest, OperationRegistry
from mycelial.broker_http import BrokerHttp, DispatchDenied, SendAuthority
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import bounded_model
from mycelial.schema_validation import validate_instance
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.policy import PolicySnapshot, PolicyStore
from mycelial.services.recovery_broker_change_types import BrokerActionChangePlan
from mycelial.services.recovery_broker_changes import (
    broker_proposal_digest,
    broker_receipt_digest,
    prepare_broker_outcome,
    prepare_broker_proposal,
    publish_broker_history,
    require_broker_proposal,
)
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_policy import activation_slot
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
from mycelial.services.registered_bindings import (
    bind_journal,
    registered_content,
    require_journal,
    snapshot_reference,
)
from mycelial.services.restore_gate import require_restored_class
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, check_disk
from mycelial.services.wire import decode_value


@dataclass(frozen=True)
class BrokerContext:
    """Project authenticated, current runtime job authority from an installed adapter.

    `authority_started_at` is the original task/context start, never a retry or
    replacement job's creation time. The adapter must authenticate the opaque
    session and read current durable generation/context on every invocation.
    """

    job: dict[str, Any]
    identity: AuthenticatedIdentity
    peer_agent: UUID
    allowed_adapters: tuple[dict[str, str], ...]
    trusted_facts: dict[str, Any]
    authority_started_at: datetime
    inherited_limits: tuple[dict[str, int], ...] = ()
    allowed_purposes: frozenset[str] = frozenset({"work"})
    allowed_content_refs: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class BrokerRecord:
    """Separate safe outcome metadata from retained private intent/result content.

    When content_available is false, intent is only a minimal control summary;
    it is not a reconstructed ActionIntent and contains no private action key.
    """

    intent: dict[str, Any]
    receipt: dict[str, Any] | None = None
    result: Any = field(default=None, repr=False)
    result_available: bool = False
    content_available: bool = True
    response_status: int | None = None


ContextAuthority = Callable[[Connection, object], BrokerContext]


def _digest(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _content_allowed(context: BrokerContext, reference: dict[str, Any]) -> bool:
    """Compare exact content identity; optional media labels cannot grant access.

    Only the context's explicitly allowed refs qualify. A job's ``inputRefs``
    can also list received peer artifacts (ticket 55), which the job may read
    but must never forward through a protected operation.
    """
    return any(
        all(
            reference.get(key) == candidate.get(key)
            for key in ("ownerAgentId", "artifactId", "sha256")
        )
        for candidate in context.allowed_content_refs
    )


class ProtectedBroker:
    """Serialize action identities, but hold no database transaction during external I/O."""

    def __init__(
        self,
        store: ControlStore,
        registry: OperationRegistry,
        http: BrokerHttp,
        *,
        authority: LiveAuthority | None = None,
        context_authority: ContextAuthority | None = None,
        secret_resolver: Callable[[str], str | None] | None = None,
        compatibility_only: bool = False,
        worker_sessions: bool = False,
        retain_result: Callable[[bytes, tuple[dict[str, Any], ...], datetime], dict[str, Any]]
        | None = None,
    ) -> None:
        """Require explicit installed harness authority until the worker boundary lands."""
        self.store, self.registry, self.http = store, registry, http
        self.authority, self.context_authority = authority, context_authority
        self.secret_resolver = secret_resolver
        self.compatibility_only = compatibility_only
        self.worker_sessions, self.retain_result = worker_sessions, retain_result
        self.policy = PolicyStore(store)
        self.approvals = ApprovalStore(store)
        self.agent = UUID(store.settings.instance_id)

    def _lock(self, connection: Connection) -> None:
        require_schema(connection, runtime=True)
        self.store.check_clock(connection)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def _context(self, connection: Connection, session: object) -> BrokerContext:
        if not (self.compatibility_only or self.worker_sessions) or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        context = self.context_authority(connection, session)
        job = bounded_model(context.job)
        validate_record("WorkerJob", job)
        enabled = connection.execute(
            text("SELECT enabled FROM control.principals WHERE principal_id=:id"),
            {"id": context.identity.principal_id},
        ).scalar_one_or_none()
        if (
            enabled is not True
            or context.identity.receiver_id != self.agent
            or job["agentId"] != str(self.agent)
            or type(job["generation"]) is not int
            or job["role"] != "capability"
            or job["state"] != "running"
            or job["context"]["kind"] != "task"
            or job["context"]["taskRef"]["agentId"] != str(self.agent)
            or context.authority_started_at.tzinfo is None
            or context.authority_started_at > datetime.now(UTC)
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        self.store.assert_identity_current(connection, context.identity)
        if (
            len(context.allowed_adapters) > 64
            or len(context.inherited_limits) > 8
            or len(context.allowed_content_refs) > 64
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        return replace(
            context,
            job=job,
            trusted_facts=bounded_model(context.trusted_facts),
            allowed_adapters=tuple(bounded_model(ref) for ref in context.allowed_adapters),
            inherited_limits=tuple(bounded_model(limits) for limits in context.inherited_limits),
            allowed_content_refs=tuple(
                snapshot_reference(ref) for ref in context.allowed_content_refs
            ),
        )

    def _guard(
        self,
        connection: Connection,
        context: BrokerContext,
        body: dict[str, Any],
        permit: MembershipPermit | None = None,
        *,
        phase: Literal["propose", "claim", "dispatch"] = "dispatch",
        claim: UUID | None = None,
    ) -> tuple[datetime, PolicySnapshot, int]:
        intent, job = body["intent"], context.job
        if (
            intent["jobId"] != job["jobId"]
            or intent["generation"] != job["generation"]
            or intent["taskRef"] != job["context"]["taskRef"]
            or intent["operationId"] != job["context"]["operationId"]
            or intent["adapterRef"] not in context.allowed_adapters
            or intent["purpose"] not in context.allowed_purposes
            or body["peerAgentId"] != str(context.peer_agent)
        ):
            raise ServiceFault("action_context_changed", 403)
        reference = intent["parametersRef"]
        if not _content_allowed(context, reference):
            raise ServiceFault("registered_content_scope_denied", 403)
        source = registered_content(
            self.store, connection, reference, expected=body["parameters"], check_value=True
        )
        limits = self.policy.limits(connection, list(context.inherited_limits))
        deadline = min(
            RetentionLedger(self.store).bound(connection, source.artifact_id),
            datetime.fromisoformat(intent["completeBy"]),
            datetime.fromisoformat(job["completeBy"]),
            datetime.fromisoformat(job["context"]["completeBy"]),
            context.authority_started_at + timedelta(seconds=limits["completionSeconds"]),
        )
        if datetime.now(UTC) >= deadline:
            raise ServiceFault("authority_expired", 403)
        facts = {
            **context.trusted_facts,
            "/identity/ownerId": self.store.settings.owner_id,
            "/identity/agentId": str(self.agent),
            "/recipient/agentId": str(context.peer_agent),
            "/context/completeBy": deadline.isoformat().replace("+00:00", "Z"),
            **{f"/contract/{key}": value for key, value in job["contractRef"].items()},
        }
        snapshot = self.policy.decide(connection, "action.execute", facts)
        approval_ref = intent.get("approvalRef")
        if snapshot.decision.effect == "deny":
            raise ServiceFault("policy_denied", 403)
        if phase != "propose" and approval_ref is not None:
            if snapshot.decision.effect != "require_approval":
                raise ServiceFault("approval_path_changed", 403)
            if phase == "dispatch":
                if claim is None:
                    raise ServiceFault("dispatch_claim_unavailable", 403)
                expiry = self.approvals.assert_consumed(
                    connection,
                    UUID(approval_ref),
                    self._approval_binding(connection, context, body),
                    claim,
                    approval_seconds=limits["approvalSeconds"],
                )
                deadline = min(deadline, expiry)
        elif phase != "propose":
            self.policy.assert_current(connection, snapshot)
        if permit is not None:
            if self.authority is None or {agent for agent, _ in permit.members} != {
                self.agent,
                context.peer_agent,
            }:
                raise ServiceFault("membership_authority_unavailable", 403)
            self.authority.assert_current(connection, permit)
        return deadline, snapshot, limits["approvalSeconds"]

    def _control_row(self, connection: Connection, action_id: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.broker_actions WHERE action_id=:id FOR UPDATE"),
                {"id": action_id},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        return dict(row)

    def _control_record(self, row: dict[str, Any], content_state: str) -> BrokerRecord:
        """Expose minimal immutable safety identity, never reconstruct private intent fields."""
        receipt = row.get("receipt")
        if receipt is not None:
            validate_record("ActionReceipt", receipt)
            if receipt["actionId"] != str(row["action_id"]) or receipt["agentId"] != str(
                self.agent
            ):
                raise ServiceFault("action_result_unavailable")
        summary = dict(
            actionId=str(row["action_id"]),
            agentId=str(self.agent),
            jobId=str(row["job_id"]),
            generation=row["generation"],
            taskRef=dict(agentId=str(self.agent), taskId=str(row["task_id"])),
            operationId=str(row["operation_id"]),
            state=row["state"],
            contentState=content_state,
        )
        if row["claimed_at"] is not None:
            summary["dispatchedAt"] = (
                row["claimed_at"].astimezone(UTC).isoformat().replace("+00:00", "Z")
            )
        return BrokerRecord(
            summary, receipt, content_available=False, response_status=row.get("response_status")
        )

    def _read(
        self, connection: Connection, action_id: UUID
    ) -> tuple[BrokerRecord, dict[str, Any], Any]:
        try:
            return self._read_private(connection, action_id)
        except ServiceFault as error:
            states = {
                "content_expired": "expired",
                "content_quarantined": "quarantined",
                "source_evidence_missing": "source_missing",
            }
            if error.code not in states:
                raise
            row = self._control_row(connection, action_id)
            return self._control_record(row, states[error.code]), {}, row

    def _read_private(
        self, connection: Connection, action_id: UUID
    ) -> tuple[BrokerRecord, dict[str, Any], Any]:
        # Check only retained control metadata before fetching private body/result
        # bytes. Result expiry may be earlier than its parameter journal.
        exists = connection.execute(
            text("SELECT 1 FROM control.broker_actions WHERE action_id=:id"), {"id": action_id}
        ).scalar_one_or_none()
        if exists is None:
            raise ServiceFault("not_found", 404)
        require_record(self.store, connection, "broker_action", str(action_id))
        require_journal(self.store, connection, "broker_action", action_id)
        has_result_binding = connection.execute(
            text(
                "SELECT 1 FROM control.retention_bindings "
                "WHERE kind='broker_result' AND record_key=:key"
            ),
            {"key": str(action_id)},
        ).scalar_one_or_none()
        if has_result_binding is not None:
            require_record(self.store, connection, "broker_result", str(action_id))
            require_journal(self.store, connection, "broker_result", action_id)
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.body,p.result FROM control.broker_actions a LEFT JOIN "
                    "payload.broker_actions p USING(action_id) WHERE a.action_id=:id"
                ),
                {"id": action_id},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        body = row["body"]
        if body is None or _digest(body) != row["body_sha256"]:
            raise ServiceFault("action_body_unavailable")
        intent = dict(body["intent"])
        registered_content(
            self.store,
            connection,
            intent["parametersRef"],
            expected=body["parameters"],
            check_value=True,
        )
        validate_record("ActionIntent", intent)
        if (
            intent["actionId"] != str(action_id)
            or intent["agentId"] != str(self.agent)
            or UUID(intent["jobId"]) != row["job_id"]
            or intent["generation"] != row["generation"]
            or UUID(intent["taskRef"]["taskId"]) != row["task_id"]
            or UUID(intent["operationId"]) != row["operation_id"]
            or hashlib.sha256(intent["actionKey"].encode()).hexdigest() != row["action_key_sha256"]
            or _digest(body["parameters"]) != intent["parametersSha256"]
        ):
            raise ServiceFault("action_body_unavailable")
        intent["state"] = row["state"]
        if row["claimed_at"] is not None:
            intent["dispatchedAt"] = (
                row["claimed_at"].astimezone(UTC).isoformat().replace("+00:00", "Z")
            )
            intent["updatedAt"] = intent["dispatchedAt"]
        result = row["result"]
        if row["result_sha256"] is not None and (
            result is None or _digest(result) != row["result_sha256"]
        ):
            raise ServiceFault("action_result_unavailable")
        if row["result_sha256"] is None:
            result = None
        if result is not None and (
            result.get("value") is not None or result.get("contentRef") is not None
        ):
            require_journal(self.store, connection, "broker_result", action_id)
            if not isinstance(result.get("contentRef"), dict):
                raise ServiceFault("content_quarantined", 409)
            registered_content(
                self.store,
                connection,
                result["contentRef"],
                expected=result["value"],
                check_value=True,
            )
        receipt = (
            row["receipt"]
            if row["receipt"] is not None
            else (result["receipt"] if result is not None else None)
        )
        if receipt is not None:
            validate_record("ActionReceipt", receipt)
            if receipt["actionId"] != str(action_id) or receipt["agentId"] != intent["agentId"]:
                raise ServiceFault("action_result_unavailable")
        if receipt is not None:
            intent["updatedAt"] = receipt["observedAt"]
        validate_record("ActionIntent", intent)
        return (
            BrokerRecord(
                intent,
                receipt,
                result["value"] if result else None,
                bool(result and result.get("contentRef")),
                response_status=row["response_status"],
            ),
            body,
            row,
        )

    def inspect(self, session: object, action_id: UUID) -> BrokerRecord:
        """Read the session's uncertain state, including while custody publication is pending.

        This is read-only evidence, not a successful claim/dispatch acknowledgement.
        The historical dispatchedAt field is the source claim clock and never
        proves that HTTPS was sent or that a business effect occurred.
        """
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                context = self._context(connection, session)
                return self._owned(connection, context, action_id)[0]
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def execute(
        self,
        session: object,
        action_key: str,
        adapter_ref: dict[str, str],
        path: str,
        parameters: Any,
        *,
        purpose: str = "work",
        parameters_ref: dict[str, Any] | None = None,
    ) -> BrokerRecord:
        """Publish actual private action retention before any claim or external effect."""
        if not (self.compatibility_only or self.worker_sessions) or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        if type(action_key) is not str or not 1 <= len(action_key) <= 256:
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            context = self._context(connection, session)
            existing = connection.execute(
                text(
                    "SELECT action_id FROM control.broker_actions "
                    "WHERE task_id=:task AND operation_id=:operation AND action_key_sha256=:key"
                ),
                {
                    "task": UUID(context.job["context"]["taskRef"]["taskId"]),
                    "operation": UUID(context.job["context"]["operationId"]),
                    "key": hashlib.sha256(action_key.encode()).hexdigest(),
                },
            ).scalar_one_or_none()
        if existing is not None:
            publish_records(
                self.store,
                (
                    RecordAdmission("broker_action", str(existing), "0" * 64),
                    RecordAdmission("broker_result", str(existing), "0" * 64),
                ),
            )
        args: dict[str, Any] = dict(purpose=purpose, parameters_ref=parameters_ref)
        proposed = self._execute(
            session, action_key, adapter_ref, path, parameters, _preparing=True, **args
        )
        if isinstance(proposed, BrokerRecord):
            return proposed
        if not isinstance(proposed, RecordAdmission):
            raise ServiceFault("journal_capture_pending")

        def authorize(connection: Connection) -> None:
            self._lock(connection)
            current = self._context(connection, session)
            if (
                current.job["jobId"] != context.job["jobId"]
                or current.job["generation"] != context.job["generation"]
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            self._guard(connection, current, proposed.source_bindings, phase="propose")

        prepare_records(self.store, (proposed,), authorize)
        actual = self._execute(session, action_key, adapter_ref, path, parameters, **args)
        if isinstance(actual, BrokerRecord):
            return actual
        if not isinstance(actual, UUID):
            raise ServiceFault("journal_capture_pending")
        publish_records(self.store, (proposed,))
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            context = self._context(connection, session)
            result, body, row = self._owned(connection, context, actual)
            require_broker_proposal(self.store, connection, row)
            approval = result.intent.get("approvalRef")
            if approval is not None:
                self.approvals.require_publication(connection, UUID(approval))
        if "approvalRef" in result.intent:
            return result
        return self._dispatch(session, actual, body, self.registry.resolve(adapter_ref))

    def _execute(
        self,
        session: object,
        action_key: str,
        adapter_ref: dict[str, str],
        path: str,
        parameters: Any,
        *,
        purpose: str = "work",
        parameters_ref: dict[str, Any] | None = None,
        _preparing: bool = False,
    ) -> BrokerRecord | RecordAdmission | UUID:
        """Record once, claim once and return ledger state on every duplicate submission."""
        if not (self.compatibility_only or self.worker_sessions) or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        if type(action_key) is not str or not 1 <= len(action_key) <= 256:
            raise ServiceFault("invalid_request", 400)
        try:
            request = bounded_model(
                {
                    "adapterRef": adapter_ref,
                    "path": path,
                    "parameters": parameters,
                    "purpose": purpose,
                }
            )
            validate_record("DefinitionRef", request["adapterRef"])
            request_sha = _digest(request)
            adapter_ref, path, normal, purpose = (
                request["adapterRef"],
                request["path"],
                request["parameters"],
                request["purpose"],
            )
        except ValueError, TypeError, RecursionError:
            raise ServiceFault("invalid_request", 400) from None
        action_key = bounded_model({"actionKey": action_key})["actionKey"]
        key_sha = hashlib.sha256(action_key.encode()).hexdigest()
        try:
            # Retained evidence needs current session authority, not reinstallation
            # of a removed adapter or another expensive schema validation job.
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                context = self._context(connection, session)
                retained = self._retained(
                    connection, context, key_sha, request_sha, pending_snapshot=True
                )
            if retained is not None:
                # Finish historical custody. A spent claim never gets another send.
                self._publish_retained(retained)
                with self.store.pools.ordinary.begin() as connection:
                    self._lock(connection)
                    context = self._context(connection, session)
                    current = self._retained(connection, context, key_sha, request_sha)
                    if current is None:
                        raise ServiceFault("not_found", 404)
                    identifier = UUID(current.intent["actionId"])
                    row = self._control_row(connection, identifier)
                    if (
                        row["recovery_proposal_id"] is None
                        or row["claim_id"] is not None
                        or row["receipt"] is not None
                        or row["result_sha256"] is not None
                        or not current.content_available
                        or "approvalRef" in current.intent
                        or current.intent["jobId"] != context.job["jobId"]
                        or current.intent["generation"] != context.job["generation"]
                    ):
                        return current
                    # An interrupted publication can leave the original proposal
                    # complete without any claim. Resume only that exact action.
                    _, body, _ = self._read(connection, identifier)
                return self._dispatch(session, identifier, body, self.registry.resolve(adapter_ref))
            manifest = self.registry.resolve(adapter_ref)
            manifest.destination(path)
            validate_instance(manifest.input_schema, normal)
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                context = self._context(connection, session)
                retained = self._retained(connection, context, key_sha, request_sha)
                if retained is not None:
                    return retained
                if parameters_ref is None:
                    raise ServiceFault("registered_content_required", 403)
                parameters_ref = snapshot_reference(parameters_ref)
                if not _content_allowed(context, parameters_ref):
                    raise ServiceFault("registered_content_scope_denied", 403)
                source = registered_content(
                    self.store, connection, parameters_ref, expected=normal, check_value=True
                )
                identifier = record_id(
                    "broker_action",
                    self.store.settings.instance_id,
                    [
                        context.job["context"]["taskRef"],
                        context.job["context"]["operationId"],
                        key_sha,
                    ],
                )
                now = (
                    record_clock(
                        self.store, connection, "broker_action", str(identifier), datetime.now(UTC)
                    )
                    .isoformat()
                    .replace("+00:00", "Z")
                )
                intent = {
                    "actionId": str(identifier),
                    "actionKey": action_key,
                    "agentId": str(self.agent),
                    "jobId": context.job["jobId"],
                    "generation": context.job["generation"],
                    "taskRef": context.job["context"]["taskRef"],
                    "operationId": context.job["context"]["operationId"],
                    "adapterRef": adapter_ref,
                    "purpose": purpose,
                    "parametersRef": parameters_ref,
                    "parametersSha256": _digest(normal),
                    "state": "recorded",
                    "createdAt": now,
                    "updatedAt": now,
                    "completeBy": context.job["context"]["completeBy"],
                }
                body = {
                    "intent": intent,
                    "path": path,
                    "parameters": normal,
                    "peerAgentId": str(context.peer_agent),
                }
                deadline, snapshot, _ = self._guard(connection, context, body, phase="propose")
                intent["completeBy"] = deadline.isoformat().replace("+00:00", "Z")
                approval = (
                    record_id(
                        "broker_action", self.store.settings.instance_id, f"{identifier}/approval"
                    )
                    if snapshot.decision.effect == "require_approval"
                    else None
                )
                if approval is not None:
                    intent["approvalRef"] = str(approval)
                validate_record("ActionIntent", intent)
                encoded = rfc8785.dumps(body)
                admission = RecordAdmission(
                    "broker_action",
                    str(identifier),
                    request_sha,
                    maximum_bytes=2097152,
                    source_bounds=(deadline,),
                    source_bindings=body,
                )
                if _preparing:
                    return admission
                source_row = dict(
                    action_id=identifier,
                    job_id=UUID(context.job["jobId"]),
                    generation=context.job["generation"],
                    task_id=UUID(context.job["context"]["taskRef"]["taskId"]),
                    operation_id=UUID(context.job["context"]["operationId"]),
                    action_key_sha256=key_sha,
                    request_sha256=request_sha,
                    body_sha256=hashlib.sha256(encoded).hexdigest(),
                )
                bind_quota_owner(connection, uuid5(identifier, "broker-action"), request_sha)
                captured = prepare_broker_proposal(
                    self.store, connection, source_row, intent, snapshot
                )
                if captured is not None:
                    plan = captured.plan
                    if not isinstance(plan, BrokerActionChangePlan) or plan.occurredAt is None:
                        raise ServiceFault("journal_capture_pending")
                    now = plan.occurredAt
                    intent.update(createdAt=now, updatedAt=now)
                    encoded = rfc8785.dumps(body)
                    source_row["body_sha256"] = hashlib.sha256(encoded).hexdigest()
                    if source_row["body_sha256"] != plan.bodySha256:
                        raise ServiceFault("action_capture_stale", 409)
                complete_record(
                    self.store,
                    connection,
                    "broker_action",
                    str(identifier),
                    encoded,
                    parameters_ref,
                    until=deadline,
                    binding=request_sha,
                )
                # Reserve future result/receipt capacity before any dispatch. Later
                # failures can record uncertainty without growing unreserved storage.
                charge(connection, 2048, len(encoded) + 1048576 + 4096)
                connection.execute(
                    text(
                        "INSERT INTO payload.broker_actions(action_id,body) "
                        "VALUES (:id,CAST(:body AS jsonb))"
                    ),
                    {"id": identifier, "body": encoded.decode()},
                )
                connection.execute(
                    text(
                        "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                        "generation,action_key_sha256,request_sha256,body_sha256,"
                        "recovery_proposal_id) VALUES "
                        "(:id,:job,:task,:operation,:generation,:key,:request,:body,:capture)"
                    ),
                    {
                        "id": identifier,
                        "job": UUID(context.job["jobId"]),
                        "generation": context.job["generation"],
                        "task": UUID(context.job["context"]["taskRef"]["taskId"]),
                        "operation": UUID(context.job["context"]["operationId"]),
                        "key": key_sha,
                        "request": request_sha,
                        "body": source_row["body_sha256"],
                        "capture": UUID(captured.plan.changeId) if captured is not None else None,
                    },
                )
                bind_journal(
                    self.store,
                    connection,
                    "broker_action",
                    identifier,
                    (source,),
                    first_collected_at=datetime.fromisoformat(now),
                )
                if approval is not None:
                    self.approvals.propose(
                        connection,
                        approval,
                        self._approval_binding(connection, context, body),
                        snapshot,
                    )
                if captured is not None:
                    self.store.actions.record(
                        connection, captured, broker_proposal_digest(source_row)
                    )
            return identifier
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _owned(
        self, connection: Connection, context: BrokerContext, identifier: UUID
    ) -> tuple[BrokerRecord, dict[str, Any], Any]:
        """Check task visibility before reading private bodies or reporting content loss."""
        visible = connection.execute(
            text(
                "SELECT 1 FROM control.broker_actions WHERE action_id=:id AND "
                "task_id=:task AND operation_id=:operation"
            ),
            {
                "id": identifier,
                "task": UUID(context.job["context"]["taskRef"]["taskId"]),
                "operation": UUID(context.job["context"]["operationId"]),
            },
        ).scalar_one_or_none()
        if visible is None:
            raise ServiceFault("not_found", 404)
        return self._read(connection, identifier)

    def _approval_binding(
        self, connection: Connection, context: BrokerContext, body: dict[str, Any]
    ) -> dict[str, Any]:
        """Bind exact JSON and destination while keeping raw paths/data outside control."""
        intent = body["intent"]
        manifest = self.registry.resolve(intent["adapterRef"])
        current, _ = self.policy.current(connection, "policy")
        recipient = {
            "adapterRef": intent["adapterRef"],
            "origin": manifest.origin,
            "method": manifest.method,
            "path": body["path"],
        }
        return {
            "ownerId": self.store.settings.owner_id,
            "agentId": str(self.agent),
            "actionId": intent["actionId"],
            "context": context.job["context"],
            "recipientRef": "https-operation:" + _digest(recipient),
            "operationKind": "action.execute",
            "parametersSha256": intent["parametersSha256"],
            "dataSha256": _digest(body["parameters"]),
            "policyRef": current["definitionRef"],
            "authorityEndsAt": intent["completeBy"],
        }

    def resume_approval(self, session: object, identifier: UUID) -> BrokerRecord:
        """Explicitly resume retained intent; granting approval never launches work."""
        if not (self.compatibility_only or self.worker_sessions) or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        try:
            self._refuse_closed_approval(session, identifier)
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                context = self._context(connection, session)
                original, original_body, _ = self._owned(connection, context, identifier)
            # Resume may complete the original committed claim's publication,
            # never consume its grant or dispatch again. No SQL lock spans RPC.
            try:
                self._publish_retained(original)
                with self.store.pools.ordinary.begin() as connection:
                    self._lock(connection)
                    context = self._context(connection, session)
                    record, body, row = self._owned(connection, context, identifier)
                    self._require_retained(connection, record)
                    if any(
                        row[key] is not None for key in ("claim_id", "receipt", "result_sha256")
                    ):
                        return record
                    if "approvalRef" not in record.intent:
                        raise ServiceFault("approval_unavailable", 403)
                    manifest = self.registry.resolve(record.intent["adapterRef"])
            except ServiceFault as error:
                self._refuse_closed_approval(session, identifier)
                self._retain_claim_refusal(identifier, original_body, error, resume_session=session)
                raise
            return self._dispatch(session, identifier, body, manifest)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _refuse_closed_approval(self, session: object, identifier: UUID) -> None:
        """Keep a local refusal available before proposal and private-history proof."""
        with self.store.pools.ordinary.begin() as connection:
            if not self.store.actions.active(connection):
                return
            self._lock(connection)
            context = self._context(connection, session)
            job = context.job
            binding = job["context"]
            needs_receipt = connection.execute(
                text(
                    "SELECT receipt IS NULL FROM control.broker_actions "
                    "WHERE action_id=:id AND job_id=:job "
                    "AND task_id=:task AND operation_id=:operation AND generation=:generation "
                    "AND state='recorded' AND claim_id IS NULL AND claimed_at IS NULL "
                    "AND result_sha256 IS NULL AND response_status IS NULL "
                    "AND (receipt IS NULL OR (receipt->>'outcome'='failed' "
                    "AND receipt->>'effectState'='confirmed_not_applied')) FOR UPDATE"
                ),
                {
                    "id": identifier,
                    "job": UUID(job["jobId"]),
                    "task": UUID(binding["taskRef"]["taskId"]),
                    "operation": UUID(binding["operationId"]),
                    "generation": job["generation"],
                },
            ).scalar_one_or_none()
            if needs_receipt is None:
                return
            approval_id = record_id(
                "broker_action", self.store.settings.instance_id, f"{identifier}/approval"
            )
            row = self._local_approval(connection, approval_id, identifier)
            if row is None:
                return
            retained = row["record"]["binding"]
            if (
                retained["operationKind"] != "action.execute"
                or retained["context"] != binding
                or not self._approval_closed(connection, row)
            ):
                return
        proof_fault = None
        if row["record"]["state"] in {"pending", "granted"}:
            try:
                self.approvals.persist_denials({approval_id})
            except ServiceFault as error:
                if not capture_unavailable(error):
                    raise
                # Approval SQL can commit while its publication stays pending.
                # Keep the broker's own mandatory refusal independent of that proof.
                proof_fault = error
        if needs_receipt:
            # The receipt transaction also rechecks that no claim has been spent.
            self._finish(identifier, None, "failed", "confirmed_not_applied", None)
            raise proof_fault or ServiceFault("approval_unavailable", 403)
        if proof_fault is not None:
            raise proof_fault

    def _publish_retained(self, record: BrokerRecord) -> None:
        from mycelial.services.recovery_action import ActionClaimCapture, ActionObservationCapture

        identifier = UUID(record.intent["actionId"])
        publish_broker_history(self, identifier)
        approval = record.intent.get("approvalRef")
        if approval is not None:
            self.approvals.publish(UUID(approval))
        ActionClaimCapture(self).publish_existing(identifier)
        ActionObservationCapture(self).publish_existing(identifier)

    def _require_retained(self, connection: Connection, record: BrokerRecord) -> None:
        from mycelial.services.recovery_action import require_action_publication

        require_action_publication(self.store, connection, UUID(record.intent["actionId"]))
        approval = record.intent.get("approvalRef")
        if approval is not None:
            self.approvals.require_publication(connection, UUID(approval))

    def _retained(
        self,
        connection: Connection,
        context: BrokerContext,
        key_sha: str,
        request_sha: str,
        *,
        pending_snapshot: bool = False,
    ) -> BrokerRecord | None:
        row = (
            connection.execute(
                text(
                    "SELECT action_id,request_sha256 FROM control.broker_actions WHERE "
                    "task_id=:task AND operation_id=:operation AND action_key_sha256=:key"
                ),
                {
                    "task": UUID(context.job["context"]["taskRef"]["taskId"]),
                    "operation": UUID(context.job["context"]["operationId"]),
                    "key": key_sha,
                },
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        if row["request_sha256"] != request_sha:
            raise ServiceFault("conflict", 409)
        # Only execute's first internal snapshot can defer this check. It
        # publishes outside SQL, then reauthenticates and reads with this gate.
        result = self._read(connection, row["action_id"])[0]
        if not pending_snapshot:
            self._require_retained(connection, result)
        return result

    def _permit(self, body: dict[str, Any]) -> MembershipPermit:
        if self.authority is None:
            raise ServiceFault("membership_authority_unavailable", 403)
        return self.authority.verify(self.agent, UUID(body["peerAgentId"]))

    def _retain_claim_refusal(
        self,
        identifier: UUID,
        body: dict[str, Any],
        error: ServiceFault,
        *,
        resume_session: object | None = None,
    ) -> None:
        """Keep a definite original no-send decision separate from pending authority."""
        if self.store.settings.recovery_action_journal_profile is None:
            return
        terminal = {"authority_expired", "membership_removed", "policy_denied"}
        if resume_session is None:
            if error.code not in terminal | {
                "approval_path_changed",
                "approval_unavailable",
                "journal_capture_pending",
                "membership_not_approved",
                "policy_unavailable",
            }:
                return
        elif "approvalRef" not in body.get("intent", {}) or not (
            error.code.startswith("journal_") or error.code == "approval_unavailable"
        ):
            return
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            row = self._control_row(connection, identifier)
            if (
                row["claim_id"] is not None
                or row["receipt"] is not None
                or row["result_sha256"] is not None
                or row["body_sha256"] != _digest(body)
            ):
                return
            require_broker_proposal(self.store, connection, row, fresh=True)
            denied = (
                self._resume_restriction(connection, resume_session, identifier, body)
                if resume_session is not None
                else error.code in terminal or self._authority_closed(connection, body, error.code)
            )
        if denied:
            # Recheck the absent claim in the receipt's own locked transaction.
            # An independently pending dispatch intent remains untouched.
            self._finish(identifier, None, "failed", "confirmed_not_applied", None)

    def _resume_restriction(
        self, connection: Connection, session: object, identifier: UUID, body: dict[str, Any]
    ) -> bool:
        """Recheck local denial without publishing or spending a pending grant."""
        context = self._context(connection, session)
        original = body["intent"]
        if (
            original["jobId"] != context.job["jobId"]
            or original["generation"] != context.job["generation"]
            or self._owned(connection, context, identifier)[1] != body
        ):
            return False
        if self._authority_closed(connection, body, "approval_unavailable"):
            return True
        try:
            self._guard(connection, context, body, phase="claim")
        except ServiceFault as error:
            return error.code in {"authority_expired", "policy_denied"}
        return False

    def _authority_closed(self, connection: Connection, body: dict[str, Any], code: str) -> bool:
        """Recognize explicit restriction instead of consuming a stale or pending proof."""
        if code == "membership_not_approved":
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM control.membership_observations "
                        "WHERE agent_id IN (:local,:peer) AND state IN ('suspended','removed'))"
                    ),
                    {"local": self.agent, "peer": UUID(body["peerAgentId"])},
                ).scalar_one()
            )
        if code in {"journal_capture_pending", "policy_unavailable"}:
            slot = activation_slot(connection, "policy")
            return slot is not None and slot["record"]["state"] == "revoked"
        approval = body["intent"].get("approvalRef")
        if approval is None:
            return False
        row = self._local_approval(connection, UUID(approval), UUID(body["intent"]["actionId"]))
        return row is not None and self._approval_closed(connection, row)

    def _local_approval(
        self, connection: Connection, approval: UUID, action: UUID
    ) -> dict[str, Any] | None:
        """Read only the immutable control binding for an exact unspent approval."""
        try:
            row = self.approvals._load(connection, approval)
        except ServiceFault as error:
            if error.code in {"not_found", "approval_unavailable"}:
                return None
            raise
        record = row["record"]
        if (
            row["action_id"] != action
            or record["approvalId"] != str(approval)
            or record["binding"]["actionId"] != str(action)
            or row["consumed_claim_id"] is not None
            or record["state"] == "consumed"
        ):
            return None
        return row

    @staticmethod
    def _approval_closed(connection: Connection, row: dict[str, Any]) -> bool:
        """Use local policy only to confirm an irreversible restriction."""
        record = row["record"]
        slot = activation_slot(connection, "policy")
        if slot is not None and slot["record"]["state"] in {"active", "revoked"}:
            current = slot["record"]
            if (
                current["state"] == "revoked"
                or current["activationId"] != str(row["policy_activation_id"])
                or current["revision"] != row["policy_revision"]
                or current["definitionRef"] != record["binding"]["policyRef"]
            ):
                return True
        expiry = record.get("expiresAt", record["binding"]["authorityEndsAt"])
        return record["state"] in {"denied", "revoked", "expired"} or (
            record["state"] in {"pending", "granted"}
            and datetime.now(UTC) >= datetime.fromisoformat(expiry)
        )

    def _dispatch(
        self, session: object, identifier: UUID, body: dict[str, Any], manifest: OperationManifest
    ) -> BrokerRecord:
        from mycelial.services.recovery_action import ActionClaimCapture, require_action_profile

        recovery = ActionClaimCapture(self)
        publication_complete = False
        claim: UUID | None = None
        committed = False
        response_status = None
        try:
            prepared = recovery.prepare(session, identifier, body)
            publication_complete = prepared is None
            permit = self._permit(body)
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                context = self._context(connection, session)
                if prepared is None and require_action_profile(self.store, connection):
                    # Enrollment may commit while an older unconfigured caller
                    # waits on live membership. Its earlier legacy decision is
                    # not permission for an uncaptured source claim.
                    raise ServiceFault("journal_capture_pending")
                record, body, row = self._read(connection, identifier)
                if (
                    not record.content_available
                    or row["claim_id"] is not None
                    or row["receipt"] is not None
                    or row["result_sha256"] is not None
                ):
                    from mycelial.services.recovery_action import require_action_publication

                    require_action_publication(self.store, connection, identifier)
                    return record
                require_broker_proposal(self.store, connection, row, fresh=True)
                deadline, snapshot, approval_seconds = self._guard(
                    connection, context, body, permit, phase="claim"
                )
                binding = None
                approval = body["intent"].get("approvalRef")
                if approval is not None:
                    binding = self._approval_binding(connection, context, body)
                    if not self.approvals.ready(connection, UUID(approval), binding):
                        return record
                check_disk(connection, dispatch=True)
                if prepared is not None:
                    recovery.validate_claim(
                        connection, prepared, dict(row), body, snapshot, binding, approval_seconds
                    )
                claim = UUID(prepared.capsule.claimId) if prepared is not None else uuid4()
                connection.execute(
                    text(
                        "UPDATE control.broker_actions SET claim_id=:claim,"
                        "claimed_at=clock_timestamp(),state='uncertain' "
                        "WHERE action_id=:id AND claim_id IS NULL"
                    ),
                    {"claim": claim, "id": identifier},
                )
                if binding is not None:
                    expiry = self.approvals.consume(
                        connection,
                        UUID(approval),
                        binding,
                        claim,
                        approval_seconds=approval_seconds,
                    )
                    deadline = min(deadline, expiry)
                if prepared is not None:
                    prepared = recovery.record(connection, prepared, dict(row), body, snapshot)
            committed = True
            if prepared is not None:
                recovery.publish(prepared)
                publication_complete = True
            # From this commit onward a crash is uncertain. No lease expiry,
            # restart, lost response or new broker instance may reclaim this action.
            response = self.http.send(
                manifest,
                body["path"],
                rfc8785.dumps(body["parameters"]),
                deadline,
                lambda: self._before_send(session, identifier, claim, body, manifest),
            )
            response_received_at = datetime.now(UTC)
            if type(response.status) is not int or not 100 <= response.status <= 599:
                raise ServiceFault("invalid_transport_response")
            response_status = response.status
            try:
                with self.store.pools.ordinary.begin() as connection:
                    self._lock(connection)
                    require_journal(self.store, connection, "broker_action", identifier)
            except ServiceFault:
                # A response can arrive after expiry/quarantine. Status is safe
                # observed metadata; expired bytes must not be decoded or retained.
                return self._finish(
                    identifier, claim, "unknown", "unknown", None, response_status=response_status
                )
            outcome = "failed"
            value = None
            if 200 <= response.status < 300:
                value = decode_value(response.content)
                validate_instance(manifest.output_schema, value)
                try:
                    with self.store.pools.ordinary.begin() as connection:
                        self._lock(connection)
                        require_journal(self.store, connection, "broker_action", identifier)
                except ServiceFault:
                    return self._finish(
                        identifier,
                        claim,
                        "unknown",
                        "unknown",
                        None,
                        response_status=response_status,
                    )
                outcome = "succeeded"
            result_ref = None
            if outcome == "succeeded" and self.retain_result is not None:
                try:
                    with self.store.pools.ordinary.begin() as connection:
                        self._lock(connection)
                        source = registered_content(
                            self.store, connection, body["intent"]["parametersRef"]
                        )
                        retain_until = min(
                            RetentionLedger(self.store).bound(connection, source.artifact_id),
                            response_received_at
                            + timedelta(seconds=self.store.settings.result_retention_seconds),
                        )
                    result_ref = snapshot_reference(
                        self.retain_result(
                            rfc8785.dumps(value), (body["intent"]["parametersRef"],), retain_until
                        )
                    )
                except Exception:
                    # The effect may already have occurred. A retention callback
                    # error cannot rerun HTTPS or retain unbound response bytes.
                    result_ref = None
            if result_ref is None:
                value = None
            # HTTP success alone does not prove a business effect. Reconciliation
            # requires separate authoritative evidence in the recovery boundary.
            return self._finish(
                identifier,
                claim,
                outcome,
                "unknown",
                value,
                result_ref=result_ref,
                response_status=response_status,
                response_received_at=response_received_at,
            )
        except DispatchDenied:
            return self._finish(identifier, claim, "failed", "confirmed_not_applied", None)
        except (ServiceFault, ValueError, TypeError) as error:
            if not committed and isinstance(error, ServiceFault):
                self._retain_claim_refusal(identifier, body, error)
            if not publication_complete or (
                isinstance(error, ServiceFault)
                and (
                    error.code.startswith("journal_")
                    or error.code.startswith("action_capture")
                    or error.code == "action_observation_capture_unavailable"
                )
            ):
                # A pending independent terminal cannot become a successful
                # acknowledgement or a fabricated no-effect receipt.
                raise
            if not committed:
                return self._finish(identifier, None, "failed", "confirmed_not_applied", None)
            return self._finish(
                identifier, claim, "unknown", "unknown", None, response_status=response_status
            )

    def _before_send(
        self,
        session: object,
        identifier: UUID,
        claim: UUID,
        body: dict[str, Any],
        manifest: OperationManifest,
    ) -> SendAuthority:
        secret = None
        if manifest.secret_handle is not None:
            if self.secret_resolver is None:
                raise ServiceFault("credential_unavailable")
            secret = self.secret_resolver(manifest.secret_handle)
            if secret is None:
                raise ServiceFault("credential_unavailable")
        permit = self._permit(body)
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            context = self._context(connection, session)
            from mycelial.services.recovery_action import require_action_publication

            require_action_publication(self.store, connection, identifier)
            deadline, _, _ = self._guard(connection, context, body, permit, claim=claim)
            _, retained, row = self._read(connection, identifier)
            if (
                retained != body
                or row["claim_id"] != claim
                or row["state"] != "uncertain"
                or row["result_sha256"] is not None
                or row["receipt"] is not None
            ):
                raise ServiceFault("dispatch_claim_unavailable", 403)
            check_disk(connection, dispatch=True)
            # The class can close after the claim. The claim then stays held and is not repeated.
            require_restored_class(connection, "external")
            return SendAuthority(secret, deadline)

    def _finish(
        self,
        identifier: UUID,
        claim: UUID | None,
        outcome: str,
        effect: str,
        value: Any,
        *,
        result_ref: dict[str, Any] | None = None,
        response_status: int | None = None,
        response_received_at: datetime | None = None,
    ) -> BrokerRecord:
        """Record safe observed outcome independently of private payload availability.

        The claim remains spent even when content expires, is quarantined, or a
        retainer fails. Only fresh registered bytes may enter the private result
        journal. No missing payload can establish absence of an external effect.
        """
        from mycelial.services.recovery_action import (
            ActionObservationCapture,
            require_action_profile,
            require_action_publication,
        )

        if response_status is not None and (
            type(response_status) is not int or not 100 <= response_status <= 599
        ):
            response_status = None
        observation = ActionObservationCapture(self)
        prepared = observation.prepare(identifier, claim, outcome, effect, response_status)
        result_admission = None
        capture_gap = False
        if result_ref is not None:
            try:
                result_ref = snapshot_reference(result_ref)
                actual_result_ref = result_ref

                def authorize_result(connection: Connection) -> None:
                    self._lock(connection)
                    current = self._control_row(connection, identifier)
                    if current["claim_id"] != claim or current["receipt"] is not None:
                        raise ServiceFault("action_result_unavailable")
                    _, body, _ = self._read_private(connection, identifier)
                    source = registered_content(
                        self.store, connection, body["intent"]["parametersRef"]
                    )
                    registered_content(
                        self.store,
                        connection,
                        actual_result_ref,
                        expected=value,
                        check_value=True,
                        sources=(source,),
                    )

                with self.store.pools.ordinary.begin() as connection:
                    authorize_result(connection)
                    if response_received_at is None:
                        raise ServiceFault("content_quarantined", 409)
                    retained = registered_content(self.store, connection, result_ref)
                    until = RetentionLedger(self.store).bound(connection, retained.artifact_id)
                result_admission = RecordAdmission(
                    "broker_result",
                    str(identifier),
                    _digest([value, result_ref]),
                    maximum_bytes=2097152,
                    source_bounds=(until,),
                    source_bindings=result_ref,
                    collected_at=response_received_at,
                )
                prepare_records(self.store, (result_admission,), authorize_result)
            except ServiceFault as error:
                capture_gap = capture_unavailable(error) and optional_capture_gap(error)
                result_ref = None
                result_admission = None
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            row = self._control_row(connection, identifier)
            if (
                row["claim_id"] != claim
                or row["receipt"] is not None
                or row["result_sha256"] is not None
            ):
                require_action_publication(self.store, connection, identifier)
                try:
                    return self._read(connection, identifier)[0]
                except ServiceFault:
                    return self._control_record(row, "unavailable")
            supplemental = (
                prepare_broker_outcome(
                    self.store, connection, row, outcome, effect, response_status
                )
                if prepared is None
                else None
            )
            if (
                prepared is None
                and supplemental is None
                and require_action_profile(self.store, connection)
            ):
                # Another producer may enroll after legacy preparation commits.
                # Its earlier decision never authorizes an uncaptured receipt.
                raise ServiceFault("journal_capture_pending")
            receipt = dict(
                receiptId=str(uuid4()),
                agentId=str(self.agent),
                actionId=str(identifier),
                observedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                outcome=outcome,
                effectState=effect,
                evidenceRefs=[],
            )
            if supplemental is not None:
                plan = supplemental.plan
                if (
                    not isinstance(plan, BrokerActionChangePlan)
                    or plan.observation is None
                    or plan.occurredAt is None
                ):
                    raise ServiceFault("journal_capture_pending")
                receipt.update(receiptId=plan.observation.receiptId, observedAt=plan.occurredAt)
            validate_record("ActionReceipt", receipt)
            result_sha = None
            if capture_gap:
                mark_record_gap(connection)
            if result_ref is not None:
                try:
                    with connection.begin_nested():
                        # This optional path may read fresh private data. Its failure
                        # never prevents the independent control receipt below.
                        _, body, _ = self._read_private(connection, identifier)
                        source = registered_content(
                            self.store, connection, body["intent"]["parametersRef"]
                        )
                        retained = registered_content(
                            self.store,
                            connection,
                            result_ref,
                            expected=value,
                            check_value=True,
                            sources=(source,),
                        )
                        result = {"receipt": receipt, "value": value, "contentRef": result_ref}
                        encoded = rfc8785.dumps(result)
                        if len(encoded) > 1048576 + 4096:
                            raise ServiceFault("action_result_unavailable")
                        if response_received_at is None:
                            raise ServiceFault("content_quarantined", 409)
                        complete_record(
                            self.store,
                            connection,
                            "broker_result",
                            str(identifier),
                            encoded,
                            result_ref,
                            until=RetentionLedger(self.store).bound(
                                connection, retained.artifact_id
                            ),
                            binding=_digest([value, result_ref]),
                        )
                        bind_journal(
                            self.store,
                            connection,
                            "broker_result",
                            identifier,
                            (retained,),
                            first_collected_at=response_received_at,
                        )
                        written = connection.execute(
                            text(
                                "UPDATE payload.broker_actions SET result=CAST(:result AS jsonb) "
                                "WHERE action_id=:id AND EXISTS (SELECT 1 "
                                "FROM control.retention_bindings "
                                "WHERE kind='broker_result' AND record_key=CAST(:id AS text) "
                                "AND delete_by>clock_timestamp())"
                            ),
                            {"id": identifier, "result": encoded.decode()},
                        )
                        verify_record_transaction(connection)
                        if written.rowcount == 1:
                            result_sha = hashlib.sha256(encoded).hexdigest()
                except (ServiceFault, ValueError, TypeError, SQLAlchemyError) as error:
                    result_sha = None
                    if optional_capture_gap(error):
                        mark_record_gap(connection)
                    # Drop unusable response bytes, preserving actual observed
                    # outcome/effect metadata and the original dispatch fence.
                    pass
            connection.execute(
                text(
                    "UPDATE control.broker_actions SET receipt=CAST(:receipt AS jsonb),"
                    "response_status=:status,result_sha256=:sha,state=:state,"
                    "recovery_receipt_id=:capture WHERE action_id=:id"
                ),
                dict(
                    id=identifier,
                    receipt=rfc8785.dumps(receipt).decode(),
                    status=response_status,
                    sha=result_sha,
                    state="settled" if effect != "unknown" and claim is not None else row["state"],
                    capture=UUID(supplemental.plan.changeId) if supplemental is not None else None,
                ),
            )
            if prepared is not None:
                prepared = observation.record(connection, prepared)
            if supplemental is not None:
                self.store.actions.record(
                    connection, supplemental, broker_receipt_digest(row, receipt)
                )
            current = self._control_row(connection, identifier)
            try:
                recorded = self._read(connection, identifier)[0]
            except ServiceFault:
                recorded = self._control_record(current, "unavailable")
        if prepared is not None:
            observation.publish(prepared)
        if result_admission is not None and result_sha is not None:
            publish_records(self.store, (result_admission,))
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                return self._read(connection, identifier)[0]
        return recorded
