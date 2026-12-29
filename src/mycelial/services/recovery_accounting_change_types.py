"""Closed source facts for independently retained accounting transitions."""

from __future__ import annotations

import hashlib
from datetime import datetime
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
    "goal_request_exhausted",
]
PlanOperation = Literal[
    "plan_begin",
    "plan_block",
    "plan_activate",
    "plan_abandon",
    "plan_step_prepare",
    "plan_step_abandon",
    "plan_step_release",
    "plan_check_begin",
    "plan_check_complete",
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

    def closing(self) -> QuotaAccountingState:
        """Return the final state of a reservation whose SQL change never committed.

        A SQL change records only its net effect, so it never both charges and
        releases control bytes. The one byte in each direction keeps the total and
        separates this state from a change that committed with no net effect.
        """
        return self.model_copy(update={"controlCharged": 1, "controlReleased": 1})

    @property
    def closed(self) -> bool:
        """Report whether this state closes a reservation without a SQL change."""
        return self.controlCharged > 0 and self.controlReleased > 0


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
    ownerOperationId: AccountingId | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    before: AccountingState | None
    proposal: AccountingState | None = Field(default=None, exclude_if=lambda value: value is None)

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
        if self.ownerOperationId is not None and not isinstance(self.before, QuotaAccountingState):
            raise ValueError("accounting_quota_owner")
        if self.operation == "goal_request_exhausted" and self.proposal is None:
            raise ValueError("accounting_goal_exhaustion_proposal_required")
        if isinstance(self.before, (GoalAccountingState, PlanAccountingState)):
            goal = self.before if isinstance(self.before, GoalAccountingState) else self.before.goal
            if goal.goalId != self.subjectId:
                raise ValueError("accounting_goal_subject")
        if isinstance(self.before, AllocationLimitsState) and (
            self.before.allocationId != self.subjectId or self.requestSha256 is None
        ):
            raise ValueError("accounting_allocation_subject")
        if self.proposal is not None:
            self.validate_completion(self.proposal)
        return self

    def validate_completion(self, after: AccountingState) -> None:
        """Keep the recorded result in the same closed state family."""
        if after.kind != _OPERATIONS[self.operation][1]:
            raise ValueError("accounting_after_type")
        if self.proposal is not None and after != self.proposal:
            raise ValueError("accounting_proposal_mismatch")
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
            if self.operation == "goal_request_exhausted":
                if not isinstance(prior, GoalAccountingState):
                    raise ValueError("accounting_goal_exhaustion_before_required")
                expected = prior.model_copy(
                    update={
                        "goalRevision": prior.goalRevision + 1,
                        "lifecycle": "blocked" if prior.lifecycle == "active" else prior.lifecycle,
                        "updatedAt": goal.updatedAt,
                    }
                )
                if goal != expected or datetime.fromisoformat(
                    goal.updatedAt
                ) < datetime.fromisoformat(prior.updatedAt):
                    raise ValueError("accounting_goal_exhaustion_mismatch")
            if self.operation in {"plan_check_begin", "plan_check_complete"}:
                self._validate_plan_check(after)

    def _validate_plan_check(self, after: GoalAccountingState | PlanAccountingState) -> None:
        before = self.before
        if (
            not isinstance(before, PlanAccountingState)
            or not isinstance(after, PlanAccountingState)
            or after.check is None
        ):
            raise ValueError("accounting_plan_check_states")
        if self.operation == "plan_check_begin":
            if (
                before.check is not None
                or after.check.state != "checking"
                or after.model_copy(update={"check": None}) != before
            ):
                raise ValueError("accounting_plan_check_start")
        elif (
            before.check is None
            or before.check.state != "checking"
            or after.check.state not in {"matched", "unverified"}
            or after.check.model_copy(update={"state": "checking"}) != before.check
            or after.model_copy(update={"check": before.check}) != before
        ):
            raise ValueError("accounting_plan_check_finish")
