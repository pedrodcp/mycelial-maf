"""Closed control facts for provider pending reservations."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

_Identifier = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
_Count = Annotated[int, Field(ge=0, le=2147483647)]
_Time = Annotated[str, Field(min_length=20, max_length=40)]


class CapacityAccountingState(BaseModel):
    """Observe a single request hold and the actual provider capacity counters."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["capacity"] = "capacity"
    requestId: _Identifier
    requesterId: _Identifier
    principalId: _Identifier
    requestSha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    offeredAcceptBy: _Time
    revision: int = Field(ge=0, le=2**53 - 1)
    pending: _Count
    running: _Count
    returnReserved: _Count
    reserved: bool
    receivedAt: _Time | None = None
    acceptEndsAt: _Time | None = None
    deleteBy: _Time | None = None
    decidedAt: _Time | None = None
    decisionRevision: Annotated[int, Field(ge=1, le=2**53 - 1)] | None = None
    decision: Literal["pending", "declined", "expired", "withdrawn", "accepted"] | None = None
    pendingLimit: Annotated[int, Field(ge=1, le=2147483647)] | None = None
    acceptanceSeconds: Annotated[int, Field(ge=1, le=2147483647)] | None = None
    stoppedTaskId: _Identifier | None = None
    stoppedTaskRevision: Annotated[int, Field(ge=1, le=2**53 - 1)] | None = None
    stoppedAt: _Time | None = None

    @model_validator(mode="after")
    def validate_state(self) -> Self:
        """Keep the original timing information and require a real request decision."""
        offered = _instant(self.offeredAcceptBy)
        if self.running != self.returnReserved:
            raise ValueError("journal_capacity_return_mismatch")
        if (self.pendingLimit is None) != (self.acceptanceSeconds is None):
            raise ValueError("journal_capacity_limits_mismatch")
        if self.decision is None:
            if (
                self.reserved
                or self.receivedAt is not None
                or self.acceptEndsAt is not None
                or self.deleteBy is not None
                or self.decidedAt is not None
                or self.decisionRevision is not None
            ):
                raise ValueError("journal_capacity_request_absent")
        elif (
            self.receivedAt is None
            or self.acceptEndsAt is None
            or self.deleteBy is None
            or self.decisionRevision is None
        ):
            raise ValueError("journal_capacity_request_incomplete")
        else:
            received, ends, delete = map(
                _instant, (self.receivedAt, self.acceptEndsAt, self.deleteBy)
            )
            if not received < ends <= offered:
                raise ValueError("journal_capacity_clock_mismatch")
            if self.acceptanceSeconds is not None:
                duration = timedelta(seconds=self.acceptanceSeconds)
                if ends - received > duration or (ends != offered and ends - received != duration):
                    raise ValueError("journal_capacity_clock_mismatch")
            if self.decision == "pending" and received >= delete:
                raise ValueError("journal_capacity_expired_at_admission")
            if (self.decision == "pending") != (self.decidedAt is None) or (
                self.decidedAt is not None and _instant(self.decidedAt) < received
            ):
                raise ValueError("journal_capacity_decision_clock_mismatch")
        if (self.stoppedTaskId is None) != (self.stoppedTaskRevision is None) or (
            self.stoppedTaskId is None
        ) != (self.stoppedAt is None):
            raise ValueError("journal_capacity_stop_mismatch")
        if self.stoppedAt is not None and (
            self.decision != "accepted"
            or self.decidedAt is None
            or _instant(self.stoppedAt) < _instant(self.decidedAt)
        ):
            raise ValueError("journal_capacity_stop_clock_mismatch")
        return self


def _instant(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("journal_capacity_clock_must_be_utc")
    return parsed


def validate_capacity_change(
    operation: str, before: CapacityAccountingState, after: CapacityAccountingState
) -> None:
    """Bind a single pending-counter change to one exact admitted or closed hold."""
    fields = {
        "requestId",
        "requesterId",
        "principalId",
        "requestSha256",
        "offeredAcceptBy",
        "pendingLimit",
        "acceptanceSeconds",
        "running",
        "returnReserved",
    }
    if (
        before.model_dump(include=fields) != after.model_dump(include=fields)
        or after.revision != before.revision + 1
    ):
        raise ValueError("journal_capacity_transition_mismatch")
    if operation == "work_reservation_admitted":
        if (
            before.decision is not None
            or before.pendingLimit is None
            or after.decision != "pending"
            or after.decisionRevision != 1
            or not after.reserved
            or after.pending != before.pending + 1
            or after.pending + after.returnReserved > before.pendingLimit
        ):
            raise ValueError("journal_capacity_admission_mismatch")
        return
    if operation != "work_reservation_released" or (
        not before.reserved
        or before.decision in {None, "pending"}
        or (before.decision == "accepted" and before.stoppedTaskId is None)
        or after.reserved
        or after.pending != before.pending - 1
        or before.model_dump(exclude={"pending", "reserved", "revision"})
        != after.model_dump(exclude={"pending", "reserved", "revision"})
    ):
        raise ValueError("journal_capacity_release_mismatch")
