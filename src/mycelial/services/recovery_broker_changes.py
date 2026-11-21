"""Bind broker proposal, supplemental outcome and reconciliation evidence to their owners."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_broker_change_types import (
    BrokerActionChangePlan,
    BrokerActionOperation,
    BrokerObservationFacts,
    BrokerProposalFacts,
)
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.broker import ProtectedBroker
    from mycelial.services.policy import PolicySnapshot
    from mycelial.services.recovery_action_changes import PreparedActionChange
    from mycelial.services.store import ControlStore

MAX_TASK_EFFECT_ROWS = 128


def _sha256(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _clock(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _identity(row: Mapping[str, Any]) -> dict[str, Any]:
    return dict(
        subjectId=str(row["action_id"]),
        jobId=str(row["job_id"]),
        taskId=str(row["task_id"]),
        operationId=str(row["operation_id"]),
        generation=row["generation"],
        actionKeySha256=row["action_key_sha256"],
        requestSha256=row["request_sha256"],
        bodySha256=row["body_sha256"],
    )


def broker_proposal_digest(row: Mapping[str, Any]) -> str:
    """Hash the immutable source columns of the retained proposal."""
    return _sha256(_identity(row))


def broker_receipt_digest(row: Mapping[str, Any], receipt: dict[str, Any]) -> str:
    """Tie received evidence to the exact proposal and immutable source claim."""
    claim = row["claim_id"]
    claimed_at = row["claimed_at"]
    return _sha256(
        {
            "proposalSha256": broker_proposal_digest(row),
            "claimId": str(claim) if claim is not None else None,
            "claimedAt": _clock(claimed_at) if claimed_at is not None else None,
            "receiptSha256": _sha256(receipt),
        }
    )


def _change_id(row: Mapping[str, Any], operation: BrokerActionOperation) -> UUID:
    return action_change_id(row["action_id"], operation)


def prepare_broker_proposal(
    store: ControlStore,
    connection: Connection,
    row: Mapping[str, Any],
    intent: dict[str, Any],
    snapshot: PolicySnapshot,
) -> PreparedActionChange | None:
    """Reserve the exact source intent before the broker or approval changes SQL."""
    changes = store.actions
    if not changes.active(connection):
        return None
    return changes.prepare(
        connection,
        BrokerActionChangePlan(
            **_identity(row),
            changeId=str(_change_id(row, "broker_proposed")),
            operation="broker_proposed",
            beforeSha256=None,
            occurredAt=intent["createdAt"],
            proposal=BrokerProposalFacts(
                parametersSha256=intent["parametersSha256"],
                adapterSha256=_sha256(intent["adapterRef"]),
                policyActivationId=str(snapshot.activation_id),
                policyRevision=snapshot.revision,
                policySha256=snapshot.sha256,
                approvalId=intent.get("approvalRef"),
                completeBy=intent["completeBy"],
            ),
        ),
    )


def require_broker_proposal(
    store: ControlStore, connection: Connection, row: Mapping[str, Any], *, fresh: bool = False
) -> None:
    """Enforce proof on captured acknowledgements and before any new claim."""
    changes = store.actions
    marker = row["recovery_proposal_id"]
    expected = _change_id(row, "broker_proposed")
    if marker is None:
        if changes.active(connection) and (fresh or changes.has_event(connection, expected)):
            raise ServiceFault("journal_capture_pending")
        return
    if marker != expected:
        raise ServiceFault("journal_capture_pending")
    changes.require(
        connection,
        "broker_actions",
        row["action_id"],
        change_id=marker,
        after_sha256=broker_proposal_digest(row),
    )


def _outcome_operation(
    row: Mapping[str, Any],
) -> Literal["outcome_unclaimed", "outcome_legacy"]:
    return "outcome_unclaimed" if row["claim_id"] is None else "outcome_legacy"


def broker_observation_plan(
    row: Mapping[str, Any],
    operation: Literal["outcome_unclaimed", "outcome_legacy", "effect_reconciled"],
    receipt: dict[str, Any],
    *,
    preexisting: bool = False,
    response_status: int | None = None,
    claim_record_hash: str | None = None,
    adapter_sha256: str | None = None,
    parameters_sha256: str | None = None,
) -> BrokerActionChangePlan:
    """Bind an observed receipt to its owning local state and any spent claim."""
    claim = row["claim_id"]
    claimed_at = _clock(row["claimed_at"]) if row["claimed_at"] is not None else None
    before = dict(
        state=row["state"],
        claimId=str(claim) if claim is not None else None,
        claimedAt=claimed_at,
        receiptSha256=_sha256(row["receipt"]) if row["receipt"] is not None else None,
    )
    return BrokerActionChangePlan(
        **_identity(row),
        changeId=str(_change_id(row, operation)),
        operation=operation,
        beforeSha256=_sha256(before),
        occurredAt=_clock(datetime.fromisoformat(receipt["observedAt"])),
        observation=BrokerObservationFacts(
            receiptId=receipt["receiptId"],
            outcome=receipt["outcome"],
            effectState=receipt["effectState"],
            responseStatus=response_status,
            claimId=str(claim) if claim is not None else None,
            claimedAt=claimed_at,
            claimRecordHash=claim_record_hash,
            adapterSha256=adapter_sha256,
            parametersSha256=parameters_sha256,
            receiptSha256=_sha256(receipt) if preexisting else None,
        ),
    )


def prepare_broker_outcome(
    store: ControlStore,
    connection: Connection,
    row: Mapping[str, Any],
    outcome: str,
    effect: str,
    status: int | None,
) -> PreparedActionChange | None:
    """Reserve the narrow local no-send outcome or a legacy transport receipt."""
    changes = store.actions
    if not changes.active(connection) or row["claim_id"] == row["action_id"]:
        return None
    change = _change_id(row, _outcome_operation(row))
    receipt = dict(
        receiptId=str(record_id("broker_result", store.settings.instance_id, str(change))),
        observedAt=_clock(datetime.now(UTC)),
        outcome=outcome,
        effectState=effect,
    )
    plan = broker_observation_plan(row, _outcome_operation(row), receipt, response_status=status)
    bind_quota_owner(connection, change, plan.requestSha256)
    return changes.prepare(connection, plan, mandatory=plan.operation == "outcome_unclaimed")


def require_broker_outcome(
    store: ControlStore, connection: Connection, row: Mapping[str, Any]
) -> None:
    """Require the exact signed terminal before using a supplemental receipt."""
    marker = row["recovery_receipt_id"]
    if marker is None:
        if (
            (row["receipt"] is not None or row["result_sha256"] is not None)
            and row["claim_id"] != row["action_id"]
            and store.actions.active(connection)
        ):
            raise ServiceFault("journal_capture_pending")
        return
    if row["receipt"] is None or marker != _change_id(row, _outcome_operation(row)):
        raise ServiceFault("journal_capture_pending")
    store.actions.require(
        connection,
        "broker_actions",
        row["action_id"],
        change_id=marker,
        after_sha256=broker_receipt_digest(row, row["receipt"]),
    )


def publish_broker_history(broker: ProtectedBroker, action: UUID) -> None:
    """Resume a stored event or attest exact legacy evidence with no fresh dispatch."""
    store = broker.store
    changes = store.actions
    changes.publish(action_change_id(action, "broker_proposed"))
    with store.pools.ordinary.begin() as connection:
        broker._lock(connection)
        if not changes.active(connection):
            return
        row = broker._control_row(connection, action)
        if row["claim_id"] == action:
            return
        receipt = row["receipt"]
        if receipt is None and row["result_sha256"] is not None:
            receipt = broker._read(connection, action)[0].receipt
        if receipt is None:
            return
        change = _change_id(row, _outcome_operation(row))
        if row["recovery_receipt_id"] is None:
            if changes.has_event(connection, change):
                raise ServiceFault("journal_capture_pending")
            broker._control_record({**row, "receipt": receipt}, "unavailable")
            plan = broker_observation_plan(
                row,
                _outcome_operation(row),
                receipt,
                preexisting=True,
                response_status=row["response_status"],
            )
            bind_quota_owner(connection, change, plan.requestSha256)
            prepared = changes.prepare(connection, plan)
            if prepared is None:
                raise ServiceFault("journal_capture_pending")
            connection.execute(
                text(
                    "UPDATE control.broker_actions SET recovery_receipt_id=:change,"
                    "receipt=COALESCE(receipt,CAST(:receipt AS jsonb)) "
                    "WHERE action_id=:id"
                ),
                {"id": action, "change": change, "receipt": rfc8785.dumps(receipt).decode()},
            )
            changes.record(connection, prepared, broker_receipt_digest(row, receipt))
    changes.publish(change)


def require_effect_reconciliation(
    store: ControlStore,
    connection: Connection,
    row: Mapping[str, Any],
    receipt: dict[str, Any],
    marker: UUID | None,
) -> None:
    """Require the exact installed adapter's signed effect before dependent use."""
    changes = store.actions
    if marker is None:
        if changes.active(connection):
            raise ServiceFault("journal_capture_pending")
        return
    action = row["action_id"]
    if marker != action_change_id(action, "effect_reconciled"):
        raise ServiceFault("journal_capture_pending")
    changes.require(
        connection,
        "broker_actions",
        action,
        change_id=marker,
        after_sha256=broker_receipt_digest(row, receipt),
    )


def task_effect_state(store: ControlStore, connection: Connection, task: UUID) -> str:
    """Project only independently usable effects and keep uncertainty visible."""
    rows = (
        connection.execute(
            text(
                "SELECT a.action_id,a.job_id,a.task_id,a.operation_id,a.generation,"
                "a.action_key_sha256,a.request_sha256,a.body_sha256,a.claim_id,a.claimed_at,"
                "a.receipt,a.result_sha256,a.recovery_receipt_id,"
                "r.receipt AS known_effect,r.recovery_change_id "
                "FROM (SELECT * FROM control.broker_actions WHERE task_id=:task LIMIT :take) a "
                "LEFT JOIN control.action_reconciliations r ON r.action_id=a.action_id "
                "AND r.request_sha256=a.request_sha256"
            ),
            {"task": task, "take": MAX_TASK_EFFECT_ROWS + 1},
        )
        .mappings()
        .all()
    )
    if len(rows) > MAX_TASK_EFFECT_ROWS:
        return "unknown"
    applied = False
    for item in rows:
        if item["claim_id"] is None:
            continue
        row = dict(item)
        receipt = row["known_effect"]
        if receipt is None:
            return "unknown"
        try:
            require_broker_outcome(store, connection, row)
            require_effect_reconciliation(
                store, connection, row, receipt, row["recovery_change_id"]
            )
        except ServiceFault:
            # Read-only cancellation must keep showing a possible effect while
            # its exact observation proof is absent or cannot be verified.
            return "unknown"
        applied = applied or receipt.get("effectState") == "confirmed_applied"
    return "confirmed_applied" if applied else "none"
