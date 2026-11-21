"""Define the shared identity and retry binding for typed action evidence."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, Self
from uuid import UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.services.recovery_approval_consumption_types import ApprovalConsumptionPlan

ActionFamily = Literal[
    "approvals",
    "broker_actions",
    "configuration_claims",
    "disclosure_decisions",
    "disclosure_sends",
    "work_attempts",
]
ActionSubjectId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
ActionChangeId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
ActionDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
ActionClock = Annotated[str, Field(min_length=20, max_length=32)]


def action_change_id(subject: UUID, operation: str, revision: int = 0) -> UUID:
    """Derive the event identity from its owning state and finite operation."""
    return uuid5(subject, f"mycelial:action-change:v1:{operation}:{revision}")


def action_clock(value: str) -> datetime:
    """Read a bounded UTC timestamp without accepting an implicit timezone."""
    result = datetime.fromisoformat(value)
    offset = result.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise ValueError("action_change_invalid_clock")
    return result


class ActionChangePlanBase(BaseModel):
    """Bind a stable operation, its request, and the original source state."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    changeId: ActionChangeId
    subjectId: ActionSubjectId
    requestSha256: ActionDigest
    beforeSha256: ActionDigest | None
    occurredAt: ActionClock | None
    revision: int = Field(default=0, ge=0, le=2**53 - 1)
    approval: ApprovalConsumptionPlan | None = None

    @model_validator(mode="after")
    def validate_source_plan(self) -> Self:
        """Use the exact event namespace and validate any retained clock."""
        operation = self.model_dump().get("operation")
        if not isinstance(operation, str) or self.changeId != str(
            action_change_id(UUID(self.subjectId), operation, self.revision)
        ):
            raise ValueError("action_change_invalid_identity")
        if self.occurredAt is not None:
            action_clock(self.occurredAt)
        return self

    def retry_binding(self) -> dict[str, Any]:
        """Compare invariant facts before adopting the original planned clock."""
        return self.model_dump(exclude={"occurredAt"})


class RequesterActionChangePlan(ActionChangePlanBase):
    """Retain one exact spent requester attempt and its optional atomic approval."""

    family: Literal["work_attempts"] = "work_attempts"
    operation: Literal["requester_claim"] = "requester_claim"
    occurredAt: ActionClock
    goalId: ActionSubjectId
    requestId: ActionSubjectId
    operationId: ActionSubjectId
    recipientId: ActionSubjectId
    claimId: ActionSubjectId
    acceptBy: ActionClock
    attemptsBefore: int = Field(ge=0, le=2**53 - 2)

    @model_validator(mode="after")
    def valid_claim(self) -> Self:
        """Keep every spent attempt under the original acceptance bound."""
        if (
            self.beforeSha256 is None
            or self.revision != 0
            or action_clock(self.occurredAt) >= action_clock(self.acceptBy)
        ):
            raise ValueError("action_change_invalid_requester_claim")
        return self
