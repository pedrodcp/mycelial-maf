"""Retain owning provider acceptance before acknowledgement or dependent task use.

Custody chooses the first task identity. The provider repeats all ordinary online
admission checks before accepting, commits its immutable relay with task SQL, and
publishes outside SQL locks. Missing payload or a reservation alone never accepts
work. This family does not attest provider lifecycle/session capture completeness.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, text

from mycelial.services.approvals import ApprovalStore
from mycelial.services.goals import timestamp
from mycelial.services.policy import PolicySnapshot
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ApprovalConsumption,
    ApprovalConsumptionPlan,
    ApprovedTaskAcceptancePlan,
    ApprovedTaskAcceptedCapsule,
    ClientProfile,
    JournalClient,
    ObservationTaskRef,
    ReservedTaskAcceptance,
    TaskAcceptanceIntent,
    TaskAcceptancePlan,
    TaskAcceptancePlans,
    TaskAcceptedCapsule,
    TaskAcceptedCapsules,
    TransactionState,
    accepted_request_transaction_id,
    protected_json,
    task_acceptance_entities,
    task_acceptance_scopes,
    task_acceptance_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.restore_gate import restored_closed_task
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_relay, peer_publisher

MAX_ACCEPTANCES = 4096
RELAY_BYTES = 24576
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 768 KiB is held.
MIN_RECLAIM_RELAYS = 32


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class WorkCaptureProfile:
    """Pin protected custody identity shared by provider-owned capture boundaries."""

    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class AcceptanceProposal:
    """Carry one checked source plan to the external custody boundary."""

    profile: WorkCaptureProfile
    plan: TaskAcceptancePlans


@dataclass(frozen=True)
class PreparedAcceptance:
    """Carry the exact independently reserved task and source authority plan."""

    proposal: AcceptanceProposal
    intent: AppendReceipt


@dataclass(frozen=True)
class _Relay:
    capsule: TaskAcceptedCapsules
    intent: AppendReceipt
    terminal: AppendReceipt | None


def work_capture_profile(store: ControlStore, connection: Connection) -> WorkCaptureProfile:
    """Authenticate protected profile, actual database authority and durable enrollment."""
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        value = ClientProfile.model_validate(protected_json(Path(path), 65536))
    except OSError, ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    digest = _hash(value.model_dump())
    actual = tuple(
        connection.execute(
            text(
                "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                "FROM control.instance WHERE singleton"
            )
        ).one()
    )
    enrolled = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_work_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if (
        actual
        != ("agent", store.settings.instance_id, store.settings.owner_id, store.settings.network_id)
        or (value.authorityRef.kind, value.authorityRef.id) != actual[:2]
        or (enrolled is not None and enrolled != digest)
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    return WorkCaptureProfile(Path(path), value, digest)


def require_work_profile(store: ControlStore, connection: Connection) -> bool:
    """Reject profile omission/substitution after durable provider capture enrollment."""
    enrolled = (
        connection.execute(
            text("SELECT 1 FROM control.recovery_work_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    )
    if enrolled or store.settings.recovery_journal_profile is not None:
        work_capture_profile(store, connection)
        return True
    return False


def ensure_work_enrollment(
    store: ControlStore, connection: Connection, profile: WorkCaptureProfile
) -> None:
    """Durably pin the provider capture profile once, under the caller's storage lock.

    Shared by provider acceptance and session capture (ticket 47 decision 2), so
    both families are signed under one enrollment. The enrollment is its own
    quota owner and charge; callers run it before any other charge of their
    transaction (acceptance) or in a dedicated transaction (session startup).
    """
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_work_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is not None:
        return
    bind_quota_owner(
        connection,
        uuid5(UUID(store.settings.instance_id), "work-capture-enrollment"),
        profile.sha256,
    )
    charge(connection, 4096, 0)
    connection.execute(
        text(
            "INSERT INTO control.recovery_work_enrollment(singleton,profile_sha256) "
            "VALUES(true,:sha)"
        ),
        {"sha": profile.sha256},
    )


def propose_acceptance(
    store: ControlStore,
    connection: Connection,
    row: dict[str, Any],
    claimed: dict[str, Any],
    snapshot: PolicySnapshot,
    limits: dict[str, Any],
    prepared: PreparedAcceptance | None,
    *,
    approval_binding: dict[str, Any],
) -> AcceptanceProposal | None:
    """Recheck enrollment under the owning storage lock, then pin safe first facts."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    profile = work_capture_profile(store, connection)
    if snapshot.decision.effect not in {"allow", "require_approval"}:
        raise ServiceFault("work_acceptance_unavailable", 409)
    if not row["reserved"] or row["decision"]["decision"] != "pending":
        raise ServiceFault("work_acceptance_unavailable", 409)
    ensure_work_enrollment(store, connection, profile)
    terms = row["terms"]
    facts: dict[str, Any] = dict(
        providerAgentId=store.settings.instance_id,
        requesterAgentId=str(row["requester_id"]),
        requesterPrincipalId=str(row["principal_id"]),
        requestId=str(row["request_id"]),
        taskRef=ObservationTaskRef(agentId=store.settings.instance_id, taskId=str(uuid4())),
        rootGoalAgentId=terms["rootGoalRef"]["agentId"],
        rootGoalId=terms["rootGoalRef"]["goalId"],
        allocationId=terms["requestUnitRef"]["allocationId"],
        operationId=terms["operationId"],
        parentTaskRef=terms.get("parentTaskRef"),
        requestSha256=row["request_sha256"],
        claimedAllocationSha256=_hash(claimed),
        acceptedTermsSha256=_hash(terms),
        capabilitySha256=_hash(terms["capabilityRef"]),
        beforeDecisionRevision=row["decision"]["revision"],
        beforeDecisionSha256=_hash(row["decision"]),
        policyActivationId=str(snapshot.activation_id),
        policyRevision=snapshot.revision,
        inheritedLimitsSha256=_hash({k: v for k, v in limits.items() if type(v) is int}),
        receivedAt=timestamp(row["received_at"]),
        acceptEndsAt=timestamp(row["accept_ends_at"]),
        completeBy=terms["completeBy"],
        inputMode=terms["inputMode"],
        inputRequired=terms["inputRequired"],
    )
    if snapshot.decision.effect == "require_approval":
        approvals = ApprovalStore(store)
        if row["approval_id"] is None or not approvals.ready(
            connection, row["approval_id"], approval_binding
        ):
            raise ServiceFault("approval_unavailable", 403)
        grant = approvals._load(connection, row["approval_id"])
        record = grant["record"]
        expires = approvals._effective_expiry(record, limits["approvalSeconds"])
        if datetime.now(UTC) >= expires:
            raise ServiceFault("approval_unavailable", 403)
        plan: TaskAcceptancePlans = ApprovedTaskAcceptancePlan(
            **facts,
            policySha256=snapshot.sha256,
            approval=ApprovalConsumptionPlan(
                approvalId=str(row["approval_id"]),
                bindingSha256=grant["binding_sha256"],
                beforeRevision=record["revision"],
                afterRevision=record["revision"] + 1,
                beforeRecordSha256=_hash(record),
                grantedAt=record["grantedAt"],
                expiresAt=timestamp(expires),
            ),
        )
    else:
        plan = TaskAcceptancePlan(**facts)
    if prepared is not None:
        if (
            profile.sha256 != prepared.proposal.profile.sha256
            or plan.stable_binding() != prepared.proposal.plan.stable_binding()
        ):
            raise ServiceFault("work_acceptance_plan_stale", 409)
        plan = prepared.proposal.plan
    return AcceptanceProposal(profile, plan)


def reserve_acceptance(proposal: AcceptanceProposal) -> PreparedAcceptance:
    """Reserve outside source SQL and recover the original task on exact retries."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        reserved = client.reserve_task_acceptance(
            TaskAcceptanceIntent(
                transactionId=task_acceptance_transaction_id(profile.value.authorityRef, plan),
                bindingSha256=plan.transition_binding(),
                requestBindingSha256=plan.stable_binding(),
                scopes=task_acceptance_scopes(plan),
                entities=task_acceptance_entities(plan),
                acceptance=plan,
            )
        )
    return PreparedAcceptance(
        AcceptanceProposal(profile, reserved.acceptance), reserved.intentReceipt
    )


def retain_acceptance(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedAcceptance,
    row: dict[str, Any],
    view: dict[str, Any],
    generation: int,
) -> None:
    """Commit exact observed acceptance in the same transaction as its task and reservation."""
    profile, plan = prepared.proposal.profile, prepared.proposal.plan
    if work_capture_profile(store, connection).sha256 != profile.sha256 or (
        row["decision"]["decision"] != "accepted"
        or not row["reserved"]
        or row["decision"]["taskRef"] != plan.taskRef.model_dump()
        or view["taskRef"] != plan.taskRef.model_dump()
        or _hash(row["terms"]) != plan.acceptedTermsSha256
        or view["revision"] != 1
        or view["executionObservation"]["state"] != "not_started"
    ):
        raise ServiceFault("work_acceptance_plan_stale", 409)
    count = connection.execute(
        text("SELECT count(*) FROM control.recovery_work_acceptances")
    ).scalar_one()
    if count >= MAX_ACCEPTANCES:
        raise ServiceFault("journal_capacity_exceeded", 429)
    # The requester caused this relay, so its own limit pays until a reclaim.
    charge_relay(
        connection,
        "work_acceptance",
        UUID(prepared.intent.transactionId),
        RELAY_BYTES,
        publisher=peer_publisher(connection, store.settings.instance_id, row["requester_id"]),
        admission=True,
    )
    observed = {
        **plan.model_dump(),
        "intentHash": prepared.intent.recordHash,
        "acceptedAt": row["decision"]["decidedAt"],
        "afterDecisionRevision": row["decision"]["revision"],
        "afterDecisionSha256": _hash(row["decision"]),
        "initialTaskSha256": _hash(view),
        "coordinatorGeneration": generation,
    }
    approval_id = None
    if isinstance(plan, ApprovedTaskAcceptancePlan):
        approval_id = UUID(plan.approval.approvalId)
        grant = ApprovalStore(store)._load(connection, approval_id)
        record = grant["record"]
        if (
            grant["consumed_claim_id"] != UUID(plan.taskRef.taskId)
            or record["state"] != "consumed"
            or record["revision"] != plan.approval.afterRevision
            or grant["binding_sha256"] != plan.approval.bindingSha256
            or record["grantedAt"] != plan.approval.grantedAt
        ):
            raise ServiceFault("work_acceptance_plan_stale", 409)
        observed["approval"] = ApprovalConsumption(
            **plan.approval.model_dump(),
            consumedAt=record["consumedAt"],
            afterRecordSha256=_hash(record),
        ).model_dump()
        capsule: TaskAcceptedCapsules = ApprovedTaskAcceptedCapsule.model_validate(
            {**observed, "kind": "approved_task_accepted"}
        )
    else:
        capsule = TaskAcceptedCapsule.model_validate({**observed, "kind": "task_accepted"})
    if capsule.transition_binding() != prepared.intent.bindingSha256:
        raise ServiceFault("work_acceptance_plan_stale", 409)
    connection.execute(
        text(
            "INSERT INTO control.recovery_work_acceptances "
            "(requester_id,request_id,task_id,transaction_id,capsule,intent_receipt,approval_id) "
            "VALUES(:sender,:request,:task,:tx,CAST(:capsule AS jsonb),"
            "CAST(:intent AS jsonb),:approval)"
        ),
        {
            "sender": row["requester_id"],
            "request": row["request_id"],
            "task": row["task_id"],
            "tx": UUID(prepared.intent.transactionId),
            "approval": approval_id,
            "capsule": capsule.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


def _relay(connection: Connection, sender: UUID, request: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT capsule,intent_receipt,terminal_receipt,approval_id "
                "FROM control.recovery_work_acceptances "
                "WHERE requester_id=:sender AND request_id=:request"
            ),
            {"sender": sender, "request": request},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        capsule = TypeAdapter(TaskAcceptedCapsules).validate_python(row["capsule"])
        expected_approval = (
            UUID(capsule.approval.approvalId)
            if isinstance(capsule, ApprovedTaskAcceptedCapsule)
            else None
        )
        if row["approval_id"] != expected_approval:
            raise ValueError("invalid_acceptance_approval_key")
        if (capsule.requesterAgentId, capsule.requestId) != (str(sender), str(request)):
            raise ValueError("invalid_acceptance_source_key")
        return _Relay(
            capsule,
            AppendReceipt.model_validate(row["intent_receipt"]),
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None,
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(profile: WorkCaptureProfile, relay: _Relay, *, pending: bool = False) -> None:
    try:
        ReservedTaskAcceptance(intentReceipt=relay.intent, acceptance=relay.capsule.plan())
        TransactionState(
            state="committed" if relay.terminal is not None else "pending",
            intentReceipt=relay.intent,
            terminalReceipt=relay.terminal,
        )
        if relay.capsule.intentHash != relay.intent.recordHash:
            raise ValueError("invalid_acceptance_link")
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, relay.intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def _source(connection: Connection, relay: _Relay) -> None:
    capsule = relay.capsule
    row = (
        connection.execute(
            text(
                "SELECT r.decision,r.request_sha256,r.task_id AS request_task_id,r.approval_id,"
                "r.terms,t.record "
                "FROM control.work_requests r JOIN control.work_tasks t "
                "USING(requester_id,request_id) "
                "WHERE r.requester_id=:sender AND r.request_id=:request AND t.task_id=:task"
            ),
            {
                "sender": UUID(capsule.requesterAgentId),
                "request": UUID(capsule.requestId),
                "task": UUID(capsule.taskRef.taskId),
            },
        )
        .mappings()
        .one_or_none()
    )
    if row is None or (
        str(row["request_task_id"]) != capsule.taskRef.taskId
        or _hash(row["decision"]) != capsule.afterDecisionSha256
        or row["request_sha256"] != capsule.requestSha256
        or _hash(row["terms"]) != capsule.acceptedTermsSha256
        or row["record"]["taskRef"] != capsule.taskRef.model_dump()
        or row["record"]["requesterAgentId"] != capsule.requesterAgentId
        or _hash(row["record"]["acceptedTerms"]) != capsule.acceptedTermsSha256
        or row["record"]["revision"] < capsule.initialTaskRevision
    ):
        raise ServiceFault("work_acceptance_evidence_conflict", 409)

    if isinstance(capsule, ApprovedTaskAcceptedCapsule):
        if row["approval_id"] != UUID(capsule.approval.approvalId):
            raise ServiceFault("work_acceptance_evidence_conflict", 409)
        # Publication reports a historical committed consumption. Expiry now must
        # never spend another grant or erase the original task/consumption clock.
        grant = (
            connection.execute(
                text(
                    "SELECT record,binding_sha256,consumed_claim_id FROM control.approvals "
                    "WHERE approval_id=:id"
                ),
                {"id": UUID(capsule.approval.approvalId)},
            )
            .mappings()
            .one_or_none()
        )
        if grant is None or (
            grant["consumed_claim_id"] != UUID(capsule.taskRef.taskId)
            or grant["binding_sha256"] != capsule.approval.bindingSha256
            or _hash(grant["record"]) != capsule.approval.afterRecordSha256
            or grant["record"]["state"] != "consumed"
        ):
            raise ServiceFault("work_acceptance_evidence_conflict", 409)


def _closed_acceptance(
    store: ControlStore, connection: Connection, sender: UUID, request: UUID
) -> bool:
    """Authenticate a closed task from the marker that replaced its acceptance.

    The marker (ticket 62) holds the signed terminal and the hashes of the rows
    that ``_source`` compares. The transaction ID binds the requester and request.
    """
    row = (
        connection.execute(
            text(
                "SELECT r.decision,r.request_sha256,r.task_id,r.approval_id,r.terms,t.record "
                "FROM control.work_requests r JOIN control.work_tasks t "
                "ON t.task_id=r.task_id AND t.requester_id=r.requester_id "
                "AND t.request_id=r.request_id "
                "WHERE r.requester_id=:sender AND r.request_id=:request"
            ),
            {"sender": sender, "request": request},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return False
    profile = work_capture_profile(store, connection).value
    marker = retained_head(
        connection,
        "work_acceptance",
        row["task_id"],
        profile,
        lambda _: accepted_request_transaction_id(profile.authorityRef, str(sender), str(request)),
    )
    if marker is None:
        return False
    approval = None
    if row["approval_id"] is not None:
        grant = (
            connection.execute(
                text(
                    "SELECT record,binding_sha256,consumed_claim_id FROM control.approvals "
                    "WHERE approval_id=:id"
                ),
                {"id": row["approval_id"]},
            )
            .mappings()
            .one_or_none()
        )
        if grant is None or grant["consumed_claim_id"] != row["task_id"]:
            raise ServiceFault("work_acceptance_evidence_conflict", 409)
        approval = hashlib.sha256(
            (_hash(grant["record"]) + grant["binding_sha256"]).encode()
        ).hexdigest()
    terms = _hash(row["terms"])
    if (
        marker.facts
        != {
            "decisionSha256": _hash(row["decision"]),
            "requestSha256": row["request_sha256"],
            "termsSha256": terms,
            "approvalSha256": approval,
        }
        or row["record"]["lifecycle"] == "open"
        or row["record"]["taskRef"] != row["decision"].get("taskRef")
        or row["record"]["taskRef"]["taskId"] != str(row["task_id"])
        or row["record"]["requesterAgentId"] != str(sender)
        or _hash(row["record"]["acceptedTerms"]) != terms
    ):
        raise ServiceFault("work_acceptance_evidence_conflict", 409)
    return True


def acceptance_transaction(connection: Connection, task: UUID) -> UUID | None:
    """Return the acceptance identity of a task from its relay or its marker."""
    return connection.execute(
        text(
            "SELECT transaction_id FROM control.recovery_work_acceptances WHERE task_id=:task "
            "UNION SELECT head_change_key FROM control.recovery_relay_tombstones "
            "WHERE relay_kind='work_acceptance' AND subject=:task"
        ),
        {"task": task},
    ).scalar_one_or_none()


def require_acceptance_publication(
    store: ControlStore, connection: Connection, sender: UUID, request: UUID
) -> None:
    """Authenticate exact provider acceptance before acknowledgement or dependent use."""
    from mycelial.services.recovery_first_bound import require_first_bound
    from mycelial.services.recovery_records import RecordAdmission

    task = connection.execute(
        text(
            "SELECT task_id FROM control.work_requests "
            "WHERE requester_id=:sender AND request_id=:request"
        ),
        {"sender": sender, "request": request},
    ).scalar_one_or_none()
    if task is not None:
        require_first_bound(store, connection, "task_input", task)
        received = connection.execute(
            text("SELECT input_received FROM control.work_tasks WHERE task_id=:task"),
            {"task": task},
        ).scalar_one()
        if received:
            part = RecordAdmission("task_input", f"{task}/input", "0" * 64)
            require_first_bound(store, connection, "task_input", part.identifier(store))
    if not require_work_profile(store, connection):
        return
    relay = _relay(connection, sender, request)
    if relay is None:
        if _closed_acceptance(store, connection, sender, request):
            return
        if task is not None and restored_closed_task(connection, task):
            return
        raise ServiceFault("work_acceptance_capture_required", 409)
    _verify(work_capture_profile(store, connection), relay)
    _source(connection, relay)


def publish_acceptance(store: ControlStore, sender: UUID, request: UUID) -> None:
    """Retry custody only; never repeat acceptance SQL or renew its original clocks."""
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        relay = _relay(connection, sender, request)
        if relay is None:
            return
        profile = work_capture_profile(store, connection)
        _verify(profile, relay, pending=True)
        _source(connection, relay)
    if relay.terminal is not None:
        return
    with JournalClient(profile.path) as client:
        terminal = client.commit_intent(relay.intent, relay.capsule)
    with store.pools.ordinary.begin() as connection:
        if work_capture_profile(store, connection).sha256 != profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        connection.execute(
            text(
                "UPDATE control.recovery_work_acceptances "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE requester_id=:sender AND request_id=:request AND terminal_receipt IS NULL"
            ),
            {"sender": sender, "request": request, "receipt": terminal.model_dump_json()},
        )
        require_acceptance_publication(store, connection, sender, request)


def publish_pending_acceptance(store: ControlStore) -> None:
    """Publish at most one pending source acceptance; mandatory stopping stays independent."""
    with store.pools.ordinary.begin() as connection:
        row = connection.execute(
            text(
                "SELECT requester_id,request_id FROM control.recovery_work_acceptances "
                "WHERE terminal_receipt IS NULL ORDER BY requester_id,request_id LIMIT 1"
            )
        ).one_or_none()
    if row is not None:
        publish_acceptance(store, row[0], row[1])


class WorkAcceptanceRelays:
    """Replace the acceptance of each closed task with one marker (ticket 62)."""

    kind: RelayKind = "work_acceptance"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return the published acceptances of closed tasks.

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
                SELECT c.requester_id,c.request_id,c.transaction_id
                FROM control.recovery_work_acceptances c JOIN control.work_tasks t USING(task_id)
                WHERE c.terminal_receipt IS NOT NULL AND t.record->>'lifecycle' IN
                    ('completed','failed','cancelled','expired')
                ORDER BY c.transaction_id OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            relay = _relay(connection, row.requester_id, row.request_id)
            if relay is None or relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay)
            # The marker replaces every check of this source, so run them once more.
            _source(connection, relay)
            candidates.append(
                RelayCandidate(
                    row.transaction_id,
                    place,
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                    seals=True,
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
