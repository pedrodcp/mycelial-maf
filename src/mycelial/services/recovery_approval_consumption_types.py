"""Validate a bounded single-use approval plan and its atomic observation."""

from datetime import datetime, timedelta
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_SAFE = 2**53 - 1
PositiveInt = Annotated[int, Field(ge=1, le=MAX_SAFE)]
Uuid = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


def _utc_instant(value: str) -> datetime:
    """Require explicit UTC retention evidence, never local or inferred clocks."""
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() != timedelta(0):
        raise ValueError("journal_utc_required")
    return instant


class ApprovalConsumptionPlan(BaseModel):
    """Bind an exact granted before-state and its single permitted revision delta."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    approvalId: Uuid
    bindingSha256: Digest
    beforeRevision: PositiveInt
    afterRevision: PositiveInt
    beforeRecordSha256: Digest
    grantedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Allow one consumption within the original grant, never a renewed lifetime."""
        if self.afterRevision != self.beforeRevision + 1 or _utc_instant(
            self.grantedAt
        ) >= _utc_instant(self.expiresAt):
            raise ValueError("journal_invalid_approval_consumption")
        return self


class ApprovalConsumption(ApprovalConsumptionPlan):
    """Retain the owning SQL transaction's actual consumption clock and after-state."""

    consumedAt: str = Field(min_length=20, max_length=40)
    afterRecordSha256: Digest

    @model_validator(mode="after")
    def valid_consumption(self) -> Self:
        """Reject a consumed observation outside its exact original grant lifetime."""
        if (
            not _utc_instant(self.grantedAt)
            <= _utc_instant(self.consumedAt)
            < _utc_instant(self.expiresAt)
        ):
            raise ValueError("journal_invalid_approval_consumption_clock")
        return self
