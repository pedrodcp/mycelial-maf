"""Validate closed original-authority and sender disclosure actions."""

from typing import Any, Literal, Self

from pydantic import Field, model_validator

from mycelial.services.recovery_action_change_base import (
    ActionChangePlanBase,
    ActionClock,
    ActionDigest,
    ActionSubjectId,
    action_clock,
)
from mycelial.services.recovery_approval_consumption_types import ApprovalConsumptionPlan

DisclosureActionFamily = Literal["disclosure_decisions", "disclosure_sends"]
DisclosureActionOperation = Literal[
    "disclosure_decision_proposed",
    "disclosure_decision_advanced",
    "disclosure_decision_closed",
    "disclosure_decision_claimed",
    "disclosure_send_prepared",
    "disclosure_send_claimed",
    "disclosure_send_observed",
]
DisclosureActionState = Literal[
    "pending", "approved", "denied", "revoked", "expired", "prepared", "uncertain", "settled"
]
DisclosureOutcome = Literal["delivered", "not_sent", "unknown"]


class DisclosureActionChangePlan(ActionChangePlanBase):
    """Keep exact authority references and bounds without retaining private metadata."""

    family: DisclosureActionFamily
    operation: DisclosureActionOperation
    actionId: ActionSubjectId
    transferId: ActionSubjectId
    senderId: ActionSubjectId
    recipientId: ActionSubjectId
    artifactId: ActionSubjectId
    policyActivationId: ActionSubjectId
    policyRevision: int = Field(ge=1, le=2**53 - 1)
    policySha256: ActionDigest
    expiresAt: ActionClock
    claimEndsAt: ActionClock | None = None
    originRevision: int | None = Field(default=None, ge=1, le=2**53 - 1)
    decisionsSha256: ActionDigest | None = None
    state: DisclosureActionState
    claimId: ActionSubjectId | None = None
    outcome: DisclosureOutcome | None = None
    approvalId: ActionSubjectId | None = None
    approval: ApprovalConsumptionPlan | None = None

    @model_validator(mode="after")
    def validate_transition(self) -> Self:
        """Separate original decisions, sender claims and transport observations."""
        decisions = self.family == "disclosure_decisions"
        initial = self.operation in {"disclosure_decision_proposed", "disclosure_send_prepared"}
        claim = self.operation in {"disclosure_decision_claimed", "disclosure_send_claimed"}
        if (
            decisions != self.operation.startswith("disclosure_decision_")
            or decisions != (self.originRevision is not None)
            or decisions == (self.decisionsSha256 is not None)
            or (not decisions and self.subjectId != self.actionId)
            or self.occurredAt is None
            or initial != (self.revision == 0 and self.beforeSha256 is None)
            or (not initial and (self.revision == 0 or self.beforeSha256 is None))
            or (initial and self.claimId is not None)
            or (claim and self.claimId is None)
            or (self.operation == "disclosure_send_claimed") != (self.claimEndsAt is not None)
            or (claim and (self.approval is None) != (self.approvalId is None))
            or (self.approval is not None and not claim)
            or (self.approval is not None and self.approval.approvalId != self.approvalId)
        ):
            raise ValueError("disclosure_action_invalid_binding")
        valid_state = {
            "disclosure_decision_proposed": {"pending", "approved", "denied"},
            "disclosure_decision_advanced": {"pending", "approved"},
            "disclosure_decision_closed": {"revoked", "expired"},
            "disclosure_decision_claimed": {"approved"},
            "disclosure_send_prepared": {"prepared"},
            "disclosure_send_claimed": {"uncertain"},
            "disclosure_send_observed": {"settled", "uncertain"},
        }
        if self.state not in valid_state[self.operation]:
            raise ValueError("disclosure_action_invalid_state")
        if decisions or self.operation == "disclosure_send_prepared":
            if self.outcome is not None:
                raise ValueError("disclosure_action_invalid_outcome")
        elif (
            self.claimId is None
            or self.outcome is None
            or (self.state == "uncertain") != (self.outcome == "unknown")
        ):
            raise ValueError("disclosure_action_invalid_outcome")
        if self.operation not in {
            "disclosure_decision_closed",
            "disclosure_send_observed",
        } and action_clock(self.occurredAt) >= action_clock(self.expiresAt):
            raise ValueError("disclosure_action_invalid_clock")
        original_end = action_clock(self.expiresAt)
        if self.claimEndsAt is not None and not (
            action_clock(self.occurredAt) < action_clock(self.claimEndsAt) <= original_end
        ):
            raise ValueError("disclosure_action_invalid_claim_expiry")
        return self

    def retry_binding(self) -> dict[str, Any]:
        """Keep the original disclosure decision expiry across retries."""
        excluded = {"occurredAt"}
        if self.operation == "disclosure_decision_proposed":
            excluded.add("expiresAt")
        return self.model_dump(exclude=excluded)
