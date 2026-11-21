"""Retain exact post-claim limit revisions without storing profile bodies."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.limits import LOCAL_FIELDS
from mycelial.services.control_backup_v29 import LIMITS

MAX_SAFE = 2**53 - 1
Identifier = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Number = Annotated[int, Field(ge=-MAX_SAFE, le=MAX_SAFE)]
_LOCAL = LOCAL_FIELDS | {"priorityDefault", "priorityCeiling", "priorityAgeSeconds"}


class AllocationLimitsState(BaseModel):
    """Name one held allocation revision and the immutable claim or acceptance evidence."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["allocation_limits"] = "allocation_limits"
    allocationId: Identifier
    goalId: Identifier
    bindingSha256: Digest
    claimedByAgentId: Identifier
    claimedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)
    minimumRequestsUsed: int = Field(ge=1, le=MAX_SAFE)
    phase: Literal["claimed", "accepted"]
    anchorRecordHash: Digest
    revision: int = Field(ge=2, le=MAX_SAFE)
    recordSha256: Digest
    numericLimits: dict[str, Number]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Validate the original claim clocks and the closed numeric field set."""
        claimed = datetime.fromisoformat(self.claimedAt)
        expires = datetime.fromisoformat(self.expiresAt)
        if (
            claimed.utcoffset() != timedelta(0)
            or expires.utcoffset() != timedelta(0)
            or claimed >= expires
            or set(self.numericLimits) != set(LIMITS)
        ):
            raise ValueError("allocation_limit_state")
        return self


def validate_allocation_limits_change(
    before: AllocationLimitsState, after: AllocationLimitsState
) -> None:
    """Keep first-claim identity and permit only tighter inherited limits."""
    mutable_fields = {"revision", "recordSha256", "numericLimits"}
    if (
        before.model_dump(exclude=mutable_fields) != after.model_dump(exclude=mutable_fields)
        or after.revision != before.revision + 1
        or after.recordSha256 == before.recordSha256
        or after.numericLimits == before.numericLimits
    ):
        raise ValueError("allocation_limit_revision")
    require_inherited_limits(before.numericLimits, after.numericLimits)


def allocation_limits_change_id(allocation: str, revision: int) -> UUID:
    """Keep one source update identity per allocation and exact prior revision."""
    return uuid5(NAMESPACE_URL, f"mycelial-allocation-limits-v1:{allocation}:{revision}")


def require_inherited_limits(before: dict[str, int], after: dict[str, int]) -> None:
    """Apply the field-specific inheritance rules to attested numeric facts."""
    for name in LIMITS:
        prior, current = before[name], after[name]
        if name in _LOCAL:
            continue
        if name == "replayRetentionSeconds":
            if current < prior:
                raise ValueError("allocation_limit_weakened")
        elif current > prior:
            raise ValueError("allocation_limit_weakened")
