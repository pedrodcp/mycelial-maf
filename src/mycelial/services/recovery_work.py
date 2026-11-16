"""Retain owning provider acceptance before acknowledgement or dependent task use.

Custody chooses the first task identity. The provider repeats all ordinary online
admission checks before accepting, commits its immutable relay with task SQL, and
publishes outside SQL locks. Missing payload or a reservation alone never accepts
work. This family does not attest provider lifecycle/session capture completeness.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.goals import timestamp
from mycelial.services.policy import PolicySnapshot
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    EntityRef,
    JournalClient,
    ObservationTaskRef,
    ReservedTaskAcceptance,
    TaskAcceptanceIntent,
    TaskAcceptancePlan,
    TaskAcceptedCapsule,
    TransactionState,
    protected_json,
    task_acceptance_transaction_id,
    verify_append_receipt,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_ACCEPTANCES = 4096
RELAY_BYTES = 24576


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class AcceptanceProposal:
    """Carry one checked source plan to the external custody boundary."""

    profile: _Profile
    plan: TaskAcceptancePlan


@dataclass(frozen=True)
class PreparedAcceptance:
    """Carry the exact independently reserved task and source authority plan."""

    proposal: AcceptanceProposal
    intent: AppendReceipt


@dataclass(frozen=True)
class _Relay:
    capsule: TaskAcceptedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _profile(store: ControlStore, connection: Connection) -> _Profile:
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
    return _Profile(Path(path), value, digest)


def require_work_profile(store: ControlStore, connection: Connection) -> bool:
    """Reject profile omission/substitution after durable provider capture enrollment."""
    enrolled = (
        connection.execute(
            text("SELECT 1 FROM control.recovery_work_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    )
    if enrolled or store.settings.recovery_journal_profile is not None:
        _profile(store, connection)
        return True
    return False


def propose_acceptance(
    store: ControlStore,
    connection: Connection,
    row: dict[str, Any],
    claimed: dict[str, Any],
    snapshot: PolicySnapshot,
    limits: dict[str, Any],
    prepared: PreparedAcceptance | None,
) -> AcceptanceProposal | None:
    """Recheck enrollment under the owning storage lock, then pin safe first facts."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    profile = _profile(store, connection)
    if snapshot.decision.effect != "allow":
        # Approval consumption needs its own exact combined acceptance plan.
        # Never consume an approval through an uncaptured fallback.
        raise ServiceFault("work_acceptance_approval_capture_required", 409)
    if not row["reserved"] or row["decision"]["decision"] != "pending":
        raise ServiceFault("work_acceptance_unavailable", 409)
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_work_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is None:
        charge(connection, 4096, 0)
        connection.execute(
            text(
                "INSERT INTO control.recovery_work_enrollment(singleton,profile_sha256) "
                "VALUES(true,:sha)"
            ),
            {"sha": profile.sha256},
        )
    terms = row["terms"]
    plan = TaskAcceptancePlan(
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
                scopes=["child"],
                entities=[EntityRef(family="work_tasks", id=plan.taskRef.taskId)],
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
    if _profile(store, connection).sha256 != profile.sha256 or (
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
    charge(connection, RELAY_BYTES, 0)
    capsule = TaskAcceptedCapsule.model_validate(
        {
            **plan.model_dump(),
            "kind": "task_accepted",
            "intentHash": prepared.intent.recordHash,
            "acceptedAt": row["decision"]["decidedAt"],
            "afterDecisionRevision": row["decision"]["revision"],
            "afterDecisionSha256": _hash(row["decision"]),
            "initialTaskSha256": _hash(view),
            "coordinatorGeneration": generation,
        }
    )
    connection.execute(
        text(
            "INSERT INTO control.recovery_work_acceptances "
            "(requester_id,request_id,task_id,transaction_id,capsule,intent_receipt) "
            "VALUES(:sender,:request,:task,:tx,CAST(:capsule AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "sender": row["requester_id"],
            "request": row["request_id"],
            "task": row["task_id"],
            "tx": UUID(prepared.intent.transactionId),
            "capsule": capsule.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


def _relay(connection: Connection, sender: UUID, request: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT capsule,intent_receipt,terminal_receipt "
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
        capsule = TaskAcceptedCapsule.model_validate(row["capsule"])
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


def _verify(profile: _Profile, relay: _Relay, *, pending: bool = False) -> None:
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
                "SELECT r.decision,r.request_sha256,r.task_id AS request_task_id,r.terms,t.record "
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


def require_acceptance_publication(
    store: ControlStore, connection: Connection, sender: UUID, request: UUID
) -> None:
    """Authenticate exact provider acceptance before acknowledgement or dependent use."""
    if not require_work_profile(store, connection):
        return
    relay = _relay(connection, sender, request)
    if relay is None:
        raise ServiceFault("work_acceptance_capture_required", 409)
    _verify(_profile(store, connection), relay)
    _source(connection, relay)


def publish_acceptance(store: ControlStore, sender: UUID, request: UUID) -> None:
    """Retry custody only; never repeat acceptance SQL or renew its original clocks."""
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        relay = _relay(connection, sender, request)
        if relay is None:
            return
        profile = _profile(store, connection)
        _verify(profile, relay, pending=True)
        _source(connection, relay)
    if relay.terminal is not None:
        return
    with JournalClient(profile.path) as client:
        terminal = client.commit_intent(relay.intent, relay.capsule)
    with store.pools.ordinary.begin() as connection:
        if _profile(store, connection).sha256 != profile.sha256:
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
