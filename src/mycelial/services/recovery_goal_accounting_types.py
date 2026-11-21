"""Closed control facts for goal budgets and plan reservations."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

_Counter = Annotated[int, Field(ge=0, le=2**53 - 1)]
_Revision = Annotated[int, Field(ge=1, le=2**53 - 1)]
_Id = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
_Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_SUBGOAL_CHECK_DOMAIN = b"mycelial-plan-check-invocation-v1\x00"


def _utc_clock(value: str) -> str:
    if datetime.fromisoformat(value).utcoffset() != timedelta(0):
        raise ValueError("goal_accounting_clock_requires_utc")
    return value


_Clock = Annotated[str, Field(min_length=20, max_length=40), AfterValidator(_utc_clock)]


class _ControlFacts(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class GoalBudgetFacts(_ControlFacts):
    """Keep cumulative use and ceilings independent of available capacity."""

    requestLimit: _Counter
    requestsUsed: _Counter
    revisionLimit: _Counter
    revisionsUsed: _Counter

    @model_validator(mode="after")
    def within_limits(self) -> Self:
        """Reject counters that exceed their recorded ceilings."""
        if self.requestsUsed > self.requestLimit or self.revisionsUsed > self.revisionLimit:
            raise ValueError("goal_accounting_budget_exceeded")
        return self


class GoalInheritedLimits(_ControlFacts):
    """Preserve the numeric limits pinned when the root starts."""

    rootOutstandingLimit: _Counter
    completionSeconds: _Counter
    acceptanceSeconds: _Counter
    inputDeliverySeconds: _Counter
    delegationDepth: _Counter
    methodDepth: _Counter
    expandedPlanSteps: _Counter
    plannerSeconds: _Counter
    runningTaskLimit: _Counter


class GoalRenewalFacts(_ControlFacts):
    """Identify one explicit renewal policy floor or processed interval."""

    policySha256: _Digest
    intervalIndex: _Counter
    renewalId: _Id | None = None
    recordedAt: _Clock
    targetRequestRemaining: _Counter | None = None
    targetRevisionRemaining: _Counter | None = None


class GoalAccountingState(_ControlFacts):
    """Expose only the recoverable root budget and fresh-work gate."""

    kind: Literal["goal"] = "goal"
    goalId: _Id
    goalKind: Literal["finite", "standing"]
    goalRevision: _Revision
    lifecycle: Literal[
        "active", "blocked", "suspended", "achieved", "failed", "cancelled", "expired"
    ]
    satisfactionState: Literal["unknown", "satisfied", "unsatisfied"]
    updatedAt: _Clock
    deadline: _Clock | None = None
    scopeClosedAt: _Clock | None = None
    budget: GoalBudgetFacts
    inheritedLimits: GoalInheritedLimits
    renewal: GoalRenewalFacts | None = None


class PlanStepAccountingFacts(_ControlFacts):
    """Keep the first operation identity and clocks without the step label or input."""

    stepSha256: _Digest
    operationId: _Id
    startedAt: _Clock
    acceptBy: _Clock
    inputDueBy: _Clock
    completeBy: _Clock
    released: bool

    @model_validator(mode="after")
    def bounded_times(self) -> Self:
        """Keep acceptance and input delivery within the original work bounds."""
        started = datetime.fromisoformat(self.startedAt)
        complete = datetime.fromisoformat(self.completeBy)
        if any(
            not started <= datetime.fromisoformat(clock) <= complete
            for clock in (self.acceptBy, self.inputDueBy)
        ):
            raise ValueError("goal_accounting_invalid_step_clock")
        return self


class PlanCheckAccountingFacts(_ControlFacts):
    """Keep a spent subgoal check and dependency outcome without its private input."""

    stepSha256: _Digest
    invocationId: _Id
    # A definition already passes the 4096-node bounded model. The count keeps
    # reconstruction within that same bound without imposing a tighter limit.
    checkCount: int = Field(ge=1, le=4096)
    checkRefsSha256: _Digest
    inputSha256: _Digest
    startedAt: _Clock
    completeBy: _Clock
    state: Literal["checking", "matched", "unverified"]

    @model_validator(mode="after")
    def bounded_clocks(self) -> Self:
        """Retain the first check window across an exact source retry."""
        if datetime.fromisoformat(self.startedAt) > datetime.fromisoformat(self.completeBy):
            raise ValueError("goal_accounting_check_clock")
        return self

    def invocation_ids(self) -> list[str]:
        """Recover each decision's UUIDv4 wire identity without storing the list."""
        prefix = hashlib.sha256(
            _SUBGOAL_CHECK_DOMAIN
            + UUID(self.invocationId).bytes
            + bytes.fromhex(self.checkRefsSha256)
        )
        ids = []
        for index in range(self.checkCount):
            fingerprint = prefix.copy()
            fingerprint.update(index.to_bytes(4, "big"))
            ids.append(str(UUID(bytes=fingerprint.digest()[:16], version=4)))
        return ids


class PlanAccountingState(_ControlFacts):
    """Keep the charged attempt and optional reservation facts outside plan content."""

    kind: Literal["plan"] = "plan"
    goal: GoalAccountingState
    attemptId: _Id
    planId: _Id
    holderId: _Id
    attemptState: Literal["planning", "active", "superseded", "obstacle"]
    revision: _Revision
    createdAt: _Clock
    completeBy: _Clock
    evaluationId: _Id | None = None
    step: PlanStepAccountingFacts | None = None
    check: PlanCheckAccountingFacts | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    predecessorAttemptId: _Id | None = None
    retainedOperations: list[_Id] = Field(default_factory=list, max_length=64)
    retainedCheckInvocations: list[_Id] = Field(
        default_factory=list, max_length=64, exclude_if=lambda value: not value
    )

    @model_validator(mode="after")
    def charged_attempt(self) -> Self:
        """Require one already-spent revision and a bounded original attempt."""
        if self.revision > self.goal.budget.revisionsUsed or datetime.fromisoformat(
            self.createdAt
        ) > datetime.fromisoformat(self.completeBy):
            raise ValueError("goal_accounting_invalid_attempt")
        if (
            self.retainedOperations or self.retainedCheckInvocations
        ) and self.predecessorAttemptId is None:
            raise ValueError("goal_accounting_missing_predecessor")
        if self.retainedOperations != sorted(set(self.retainedOperations)) or (
            self.retainedCheckInvocations != sorted(set(self.retainedCheckInvocations))
        ):
            raise ValueError("goal_accounting_invalid_reservations")
        if self.step is not None and self.check is not None:
            raise ValueError("goal_accounting_step_and_check")
        return self
