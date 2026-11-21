"""Bind action plans to verified disclosure controls at their owning SQL seam."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Connection

from mycelial.services.recovery_action_change_base import action_change_id, action_clock
from mycelial.services.recovery_action_changes import PreparedActionChange
from mycelial.services.recovery_approval_consumption_types import (
    ApprovalConsumption,
    ApprovalConsumptionPlan,
)
from mycelial.services.recovery_disclosure_change_types import (
    DisclosureActionChangePlan,
    DisclosureActionFamily,
    DisclosureActionOperation,
)
from mycelial.services.recovery_first_bound import digest
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

_COMMON_FIELDS = (
    "action_id",
    "transfer_id",
    "recipient_id",
    "policy_activation_id",
    "policy_revision",
    "approval_id",
    "claim_id",
    "revision",
    "state",
    "created_at",
)
_DECISION_FIELDS = (
    "disclosure_id",
    "sender_id",
    "origin_artifact_id",
    "origin_revision",
    "request_sha256",
    "expires_at",
    "claimed_at",
    "authority_ends_at",
)
_SEND_FIELDS = ("scope_id", "principal_id", "artifact_id", "body_sha256", "outcome")


def _wire_value(value: Any) -> Any:
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return value


def disclosure_action_digest(family: DisclosureActionFamily, row: dict[str, Any]) -> str:
    """Hash the bounded owning control state and exact stored decision-set binding."""
    decision = family == "disclosure_decisions"
    fields = _DECISION_FIELDS if decision else _SEND_FIELDS
    values = {name: _wire_value(row[name]) for name in (*_COMMON_FIELDS, *fields)}
    values["policy_sha256"] = row["policy_ref"]["sha256"]
    if not decision:
        values["decisions_sha256"] = digest(row["decisions"])
    return digest(values)


def disclosure_action_plan(
    family: DisclosureActionFamily,
    operation: DisclosureActionOperation,
    row: dict[str, Any],
    *,
    sender: str,
    occurred_at: datetime,
    before_sha256: str | None = None,
    approval: ApprovalConsumptionPlan | None = None,
    claim_ends: datetime | None = None,
) -> DisclosureActionChangePlan:
    """Build an action from source SQL and digests, with no private request fields."""
    decision = family == "disclosure_decisions"
    subject = row["disclosure_id"] if decision else row["action_id"]
    revision = row["revision"] - 1
    return DisclosureActionChangePlan(
        family=family,
        operation=operation,
        changeId=str(action_change_id(subject, operation, revision)),
        subjectId=str(subject),
        requestSha256=row["request_sha256"] if decision else row["body_sha256"],
        beforeSha256=before_sha256,
        occurredAt=_wire_value(occurred_at),
        revision=revision,
        actionId=str(row["action_id"]),
        transferId=str(row["transfer_id"]),
        senderId=str(row["sender_id"]) if decision else sender,
        recipientId=str(row["recipient_id"]),
        artifactId=str(row["origin_artifact_id"] if decision else row["artifact_id"]),
        policyActivationId=str(row["policy_activation_id"]),
        policyRevision=row["policy_revision"],
        policySha256=row["policy_ref"]["sha256"],
        expiresAt=_wire_value(row["expires_at"]) if decision else row["body"]["completeBy"],
        claimEndsAt=_wire_value(claim_ends),
        originRevision=row["origin_revision"] if decision else None,
        decisionsSha256=None if decision else digest(row["decisions"]),
        state=row["state"],
        claimId=_wire_value(row["claim_id"]),
        outcome=None if decision else row["outcome"],
        approvalId=_wire_value(row["approval_id"]),
        approval=approval,
    )


def disclosure_plan_clock(prepared: PreparedActionChange) -> datetime:
    """Use the originally reserved clock rather than refreshing the action lifetime."""
    value = prepared.plan.occurredAt
    if value is None:
        raise ServiceFault("journal_capture_pending")
    return action_clock(value)


class DisclosureActionCapture:
    """Join the same source fields to signed evidence in both disclosure ledgers."""

    def __init__(self, store: ControlStore, family: DisclosureActionFamily) -> None:
        """Bind capture to this authority and one finite disclosure control table."""
        self.family = family
        self.sender = store.settings.instance_id
        self.actions = store.actions

    def active(self, connection: Connection) -> bool:
        """Check if this source uses action capture."""
        return self.actions.active(connection)

    def require(self, connection: Connection, row: dict[str, Any]) -> None:
        """Match the owning marker and current control state to its signed proof."""
        key = "disclosure_id" if self.family == "disclosure_decisions" else "action_id"
        self.actions.require(
            connection,
            self.family,
            row[key],
            change_id=row["recovery_action_change_id"],
            after_sha256=disclosure_action_digest(self.family, row),
        )

    def prepare(
        self,
        connection: Connection,
        row: dict[str, Any],
        operation: DisclosureActionOperation,
        occurred_at: datetime,
        *,
        before: dict[str, Any] | None = None,
        approval: ApprovalConsumptionPlan | None = None,
        mandatory: bool = False,
        claim_ends: datetime | None = None,
    ) -> PreparedActionChange | None:
        """Reserve exact facts and mark the accompanying owning write."""
        if not self.active(connection):
            return None
        before_sha256 = None if before is None else disclosure_action_digest(self.family, before)
        plan = disclosure_action_plan(
            self.family,
            operation,
            row,
            sender=self.sender,
            occurred_at=occurred_at,
            before_sha256=before_sha256,
            approval=approval,
            claim_ends=claim_ends,
        )
        prepared = self.actions.prepare(connection, plan, mandatory=mandatory)
        row["recovery_action_change_id"] = UUID(plan.changeId)
        return prepared

    def record(
        self,
        connection: Connection,
        prepared: PreparedActionChange | None,
        row: dict[str, Any],
        approval: ApprovalConsumption | None = None,
    ) -> None:
        """Queue the immutable relay in the same SQL as its owning state."""
        if prepared is not None:
            self.actions.record(
                connection,
                prepared,
                disclosure_action_digest(self.family, row),
                approval=approval,
            )

    def publish(self, change_id: UUID) -> None:
        """Retry only the committed change selected by an authenticated owner."""
        self.actions.publish(change_id)
