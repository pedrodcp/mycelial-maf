"""Closed source facts for independently retained accounting transitions."""

from __future__ import annotations

import hashlib
from typing import Annotated, Literal, Self, get_args

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.services.recovery_allocation_limit_types import (
    AllocationLimitsState,
    validate_allocation_limits_change,
)
from mycelial.services.recovery_capacity_accounting_types import (
    CapacityAccountingState,
    validate_capacity_change,
)
from mycelial.services.recovery_goal_accounting_types import (
    GoalAccountingState,
    PlanAccountingState,
)

GoalOperation = Literal[
    "goal_submit",
    "goal_change",
    "goal_expire",
    "goal_outcome",
    "goal_renewal_policy",
    "goal_renewal",
]
PlanOperation = Literal[
    "plan_begin",
    "plan_block",
    "plan_activate",
    "plan_abandon",
    "plan_step_prepare",
    "plan_step_abandon",
    "plan_step_release",
]
CapacityOperation = Literal["work_reservation_admitted", "work_reservation_released"]
AccountingOperation = (
    GoalOperation
    | PlanOperation
    | CapacityOperation
    | Literal["storage_adjustment", "publisher_adjustment", "allocation_limits_tighten"]
)
AccountingFamily = Literal[
    "goals", "work_capacity", "storage_usage", "publication_usage", "request_allocations"
]
AccountingKind = Literal["goal", "plan", "capacity", "storage", "publisher", "allocation_limits"]
AccountingId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
SubjectId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
AccountingDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]

_OPERATIONS: dict[AccountingOperation, tuple[AccountingFamily, AccountingKind]] = {
    **dict.fromkeys(get_args(GoalOperation), ("goals", "goal")),
    **dict.fromkeys(get_args(PlanOperation), ("goals", "plan")),
    "plan_block": ("goals", "goal"),
    **dict.fromkeys(get_args(CapacityOperation), ("work_capacity", "capacity")),
    "storage_adjustment": ("storage_usage", "storage"),
    "publisher_adjustment": ("publication_usage", "publisher"),
    "allocation_limits_tighten": ("request_allocations", "allocation_limits"),
}


class QuotaAccountingState(BaseModel):
    """Retain numeric quota only, with no payload or configuration fields."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["storage", "publisher"]
    controlBytes: int = Field(ge=0, le=128 * 1048576)
    payloadBytes: int = Field(ge=0, le=256 * 1048576)
    controlCharged: int = Field(default=0, ge=0, le=2**53 - 1)
    controlReleased: int = Field(default=0, ge=0, le=2**53 - 1)
    payloadCharged: int = Field(default=0, ge=0, le=2**53 - 1)
    payloadReleased: int = Field(default=0, ge=0, le=2**53 - 1)

    @model_validator(mode="after")
    def limits(self) -> Self:
        """Apply the smaller per-principal quota bounds."""
        if self.kind == "publisher" and (
            self.controlBytes > 4 * 1048576 or self.payloadBytes > 16 * 1048576
        ):
            raise ValueError("accounting_publisher_bounds")
        return self


AccountingState = Annotated[
    GoalAccountingState
    | PlanAccountingState
    | CapacityAccountingState
    | QuotaAccountingState
    | AllocationLimitsState,
    Field(discriminator="kind"),
]


class AccountingChangePlan(BaseModel):
    """Bind a source operation to its business identity and pre-mutation state."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    operation: AccountingOperation
    changeId: AccountingId
    subjectId: SubjectId
    requestSha256: AccountingDigest | None = None
    before: AccountingState | None

    @property
    def family(self) -> AccountingFamily:
        """Return the single journal family granted to this operation."""
        return _OPERATIONS[self.operation][0]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject a snapshot for a different accounting operation."""
        before_kind = "goal" if self.operation == "plan_begin" else _OPERATIONS[self.operation][1]
        if self.before is not None and self.before.kind != before_kind:
            raise ValueError("accounting_before_type")
        if (self.before is None) != (self.operation == "goal_submit"):
            raise ValueError("accounting_before_required")
        if isinstance(self.before, (GoalAccountingState, PlanAccountingState)):
            goal = self.before if isinstance(self.before, GoalAccountingState) else self.before.goal
            if goal.goalId != self.subjectId:
                raise ValueError("accounting_goal_subject")
        if isinstance(self.before, AllocationLimitsState) and (
            self.before.allocationId != self.subjectId or self.requestSha256 is None
        ):
            raise ValueError("accounting_allocation_subject")
        return self

    def validate_completion(self, after: AccountingState) -> None:
        """Keep the recorded result in the same closed state family."""
        if after.kind != _OPERATIONS[self.operation][1]:
            raise ValueError("accounting_after_type")
        if isinstance(after, CapacityAccountingState):
            if not isinstance(self.before, CapacityAccountingState):
                raise ValueError("accounting_capacity_before_required")
            validate_capacity_change(self.operation, self.before, after)
        elif isinstance(after, AllocationLimitsState):
            if not isinstance(self.before, AllocationLimitsState) or (
                self.requestSha256 != hashlib.sha256(rfc8785.dumps(after.model_dump())).hexdigest()
            ):
                raise ValueError("accounting_allocation_plan_mismatch")
            validate_allocation_limits_change(self.before, after)
        elif isinstance(after, QuotaAccountingState):
            if not isinstance(self.before, QuotaAccountingState) or (
                self.before.controlBytes + after.controlCharged - after.controlReleased
                != after.controlBytes
                or self.before.payloadBytes + after.payloadCharged - after.payloadReleased
                != after.payloadBytes
                or self.before.controlCharged
                or self.before.controlReleased
                or self.before.payloadCharged
                or self.before.payloadReleased
            ):
                raise ValueError("accounting_quota_delta")
        else:
            goal = after if isinstance(after, GoalAccountingState) else after.goal
            if goal.goalId != self.subjectId:
                raise ValueError("accounting_goal_subject")
            prior = self.before
            if isinstance(prior, PlanAccountingState):
                prior = prior.goal
            if isinstance(prior, GoalAccountingState) and (
                goal.goalRevision < prior.goalRevision
                or goal.inheritedLimits != prior.inheritedLimits
                or goal.deadline != prior.deadline
                or goal.budget.requestsUsed < prior.budget.requestsUsed
                or goal.budget.revisionsUsed < prior.budget.revisionsUsed
            ):
                raise ValueError("accounting_goal_regression")
