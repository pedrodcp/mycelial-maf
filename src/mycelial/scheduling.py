"""Account only observed eligible waiting; priority grants no execution authority."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

# Polling is a hint, not proof that readiness persisted across an arbitrary gap.
# Slow/outage intervals earn no credit. Fractional observations remain durable.
MAX_OBSERVATION_GAP = timedelta(seconds=5)


@dataclass(frozen=True)
class ReadyWaiting:
    """Persist owner priority and earned time independently of the current ready interval."""

    base_priority: int
    eligible_microseconds: int = 0
    ready_at: datetime | None = None
    observed_at: datetime | None = None
    observer: str | None = None
    active_microseconds: int | None = None
    priority_ceiling: int = 3
    priority_age_seconds: int = 60

    def observe(
        self, ready: bool, now: datetime, observer: str, *, active_microseconds: int | None = None
    ) -> ReadyWaiting:
        """Freeze blocked/unobserved time; a new runtime preserves credit and FIFO order."""
        earned = self.eligible_microseconds
        if ready and self.ready_at is not None and self.observed_at is not None:
            elapsed = now - self.observed_at
            if (
                self.observer == observer
                and active_microseconds is None
                and timedelta(0) <= elapsed <= MAX_OBSERVATION_GAP
            ):
                earned += elapsed // timedelta(microseconds=1)
            elif (
                self.observer == observer
                and active_microseconds is not None
                and self.active_microseconds is not None
                and elapsed >= timedelta(0)
            ):
                earned += max(0, active_microseconds - self.active_microseconds)
        return replace(
            self,
            eligible_microseconds=earned,
            ready_at=(self.ready_at or now) if ready else None,
            observed_at=now,
            observer=observer,
            active_microseconds=active_microseconds,
        )

    def priority(self) -> int:
        """Bound effective priority by local owner settings, never requester input."""
        return min(
            self.priority_ceiling,
            self.base_priority
            + self.eligible_microseconds // (self.priority_age_seconds * 1000000),
        )

    def snapshot(self, task_ref: dict[str, str], now: datetime) -> dict[str, Any]:
        """Expose the versioned read model without leaking internal observer identity."""
        result: dict[str, Any] = {
            "taskRef": task_ref,
            "ready": self.ready_at is not None,
            "basePriority": self.base_priority,
            "effectivePriority": self.priority(),
            "eligibleReadySeconds": self.eligible_microseconds // 1000000,
            "observedAt": (self.observed_at or now).isoformat().replace("+00:00", "Z"),
        }
        if self.ready_at is not None:
            result["readyAt"] = self.ready_at.isoformat().replace("+00:00", "Z")
        return result


def scheduling_order(item: tuple[UUID, ReadyWaiting]) -> tuple[int, datetime, UUID]:
    """Rank ready tasks by bounded priority, current ready time and stable identity."""
    task, waiting = item
    return (-waiting.priority(), waiting.ready_at or datetime.max.replace(tzinfo=UTC), task)
