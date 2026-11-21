"""Bind the closed facts of one approval lifecycle transition."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from mycelial.services.recovery_action_change_base import (
    ActionChangePlanBase,
    ActionClock,
    ActionDigest,
    ActionSubjectId,
    action_clock,
)

ApprovalOperation = Literal[
    "approval_proposed",
    "approval_granted",
    "approval_owner_revoked",
    "approval_policy_revoked",
    "approval_expired",
]
PositiveSafeInt = Annotated[int, Field(ge=1, le=2**53 - 1)]


class ApprovalChangePlan(ActionChangePlanBase):
    """Retain original authority bounds and exact lifecycle identity without the binding body."""

    family: Literal["approvals"] = "approvals"
    operation: ApprovalOperation
    actionId: ActionSubjectId
    bindingSha256: ActionDigest
    policyActivationId: ActionSubjectId
    policyRevision: PositiveSafeInt
    policySha256: ActionDigest
    authorityEndsAt: ActionClock
    occurredAt: ActionClock
    beforeState: Literal["pending", "granted"] | None
    priorExpiresAt: ActionClock | None
    commandId: ActionSubjectId | None
    principalId: ActionSubjectId | None
    approvalSeconds: int | None = Field(ge=1, le=2147483647)
    requestedExpiresAt: ActionClock | None

    @model_validator(mode="after")
    def validate_approval_change(self) -> Self:
        """Validate the exact clocks, predecessor, and authenticated owner command."""
        if self.approval is not None:
            raise ValueError("approval_change_separate_consumption")
        at = action_clock(self.occurredAt)
        bound = action_clock(self.authorityEndsAt)
        prior_expiry = action_clock(self.priorExpiresAt) if self.priorExpiresAt else bound
        owner_command = self.operation in {"approval_granted", "approval_owner_revoked"}
        if (self.commandId is not None) != owner_command or (
            self.principalId is not None
        ) != owner_command:
            raise ValueError("approval_change_command_binding")
        if self.operation == "approval_granted":
            if self.beforeState != "pending" or self.approvalSeconds is None:
                raise ValueError("approval_change_grant_source")
            if at >= self.grant_expiry():
                raise ValueError("approval_change_grant_expiry")
        elif self.approvalSeconds is not None or self.requestedExpiresAt is not None:
            raise ValueError("approval_change_grant_fields")
        if self.operation == "approval_proposed":
            if self.revision != 0 or self.beforeState is not None or self.beforeSha256 is not None:
                raise ValueError("approval_change_proposal_source")
        elif self.revision < 1 or self.beforeState is None or self.beforeSha256 is None:
            raise ValueError("approval_change_predecessor")
        if (self.priorExpiresAt is not None) != (self.beforeState == "granted"):
            raise ValueError("approval_change_prior_expiry")
        if prior_expiry > bound or (at >= prior_expiry) != (self.operation == "approval_expired"):
            raise ValueError("approval_change_clock_order")
        return self

    def grant_expiry(self) -> datetime:
        """Calculate expiry from the first grant clock and original bounded request."""
        if self.approvalSeconds is None:
            raise ValueError("approval_change_grant_fields")
        expiry = min(
            action_clock(self.authorityEndsAt),
            action_clock(self.occurredAt) + timedelta(seconds=self.approvalSeconds),
        )
        if self.requestedExpiresAt is not None:
            expiry = min(expiry, action_clock(self.requestedExpiresAt))
        return expiry


class ConfigurationApprovalClaimPlan(ActionChangePlanBase):
    """Bind an original-owner copy decision and its exact single-use approval."""

    family: Literal["configuration_claims"] = "configuration_claims"
    operation: Literal["configuration_approval_claimed"] = "configuration_approval_claimed"
    occurredAt: ActionClock
    claimId: ActionSubjectId
    actionId: ActionSubjectId
    recipientPrincipalId: ActionSubjectId
    policyActivationId: ActionSubjectId
    policyRevision: PositiveSafeInt
    authorityEndsAt: ActionClock
    deleteBy: ActionClock

    @model_validator(mode="after")
    def valid_configuration_claim(self) -> Self:
        """Accept one exact claim within the original copy and grant bounds."""
        if (
            self.claimId != self.subjectId
            or self.revision != 0
            or self.beforeSha256 is None
            or self.approval is None
            or not action_clock(self.occurredAt)
            < min(action_clock(self.deleteBy), action_clock(self.approval.expiresAt))
            or action_clock(self.deleteBy) > action_clock(self.authorityEndsAt)
        ):
            raise ValueError("configuration_approval_claim_binding")
        return self
