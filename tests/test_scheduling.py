"""Verify ready waiting through the scheduler's durable value boundary."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from mycelial.scheduling import ReadyWaiting, scheduling_order

pytestmark = pytest.mark.acceptance("A45", "A68")
START = datetime(2026, 11, 9, tzinfo=UTC)


def test_waiting_credit_survives_blockage_and_restart_without_downtime_credit() -> None:
    waiting = ReadyWaiting(base_priority=1)
    for seconds in range(121):
        waiting = waiting.observe(True, START + timedelta(seconds=seconds), "first")
    assert waiting.snapshot({}, START)["effectivePriority"] == 3
    blocked = waiting.observe(False, START + timedelta(seconds=121), "first")
    assert blocked.eligible_microseconds == 120_000_000
    resumed = blocked.observe(True, START + timedelta(hours=1), "second")
    assert resumed.eligible_microseconds == 120_000_000
    assert resumed.ready_at == START + timedelta(hours=1)
    restarted = resumed.observe(True, START + timedelta(hours=2), "third")
    assert restarted.eligible_microseconds == 120_000_000
    assert restarted.ready_at == resumed.ready_at


def test_unobserved_gap_and_fractional_polls_do_not_invent_or_lose_credit() -> None:
    waiting = ReadyWaiting(base_priority=0).observe(True, START, "first")
    for tick in range(1, 121):
        waiting = waiting.observe(True, START + timedelta(milliseconds=500 * tick), "first")
    assert waiting.snapshot({}, START)["effectivePriority"] == 1
    waiting = waiting.observe(True, START + timedelta(hours=1), "first")
    assert waiting.eligible_microseconds == 60_000_000


def test_owner_priority_then_current_readiness_then_stable_task_id() -> None:
    early = ReadyWaiting(base_priority=1).observe(True, START, "first")
    high = ReadyWaiting(base_priority=3).observe(True, START + timedelta(seconds=1), "first")
    same = ReadyWaiting(base_priority=3).observe(True, START + timedelta(seconds=1), "first")
    items = [(UUID(int=3), early), (UUID(int=2), high), (UUID(int=1), same)]
    assert [task.int for task, _ in sorted(items, key=scheduling_order)] == [1, 2, 3]


def test_full_queue_rotations_earn_only_observed_scheduler_uptime() -> None:
    waiting = ReadyWaiting(base_priority=0).observe(True, START, "runtime", active_microseconds=0)
    # A bounded scan revisits this task only every eight seconds. The scheduler
    # continued observing ready waiting during those rotations.
    waiting = waiting.observe(
        True, START + timedelta(seconds=64), "runtime", active_microseconds=64_000_000
    )
    assert waiting.snapshot({}, START)["effectivePriority"] == 1
    # No scheduler observations during the next hour: no extra credit.
    waiting = waiting.observe(
        True, START + timedelta(hours=1), "runtime", active_microseconds=64_000_000
    )
    assert waiting.eligible_microseconds == 64_000_000


def test_owner_ageing_settings_bound_the_increase() -> None:
    waiting = ReadyWaiting(base_priority=0, priority_ceiling=2, priority_age_seconds=10)
    waiting = waiting.observe(True, START, "runtime", active_microseconds=0)
    waiting = waiting.observe(
        True, START + timedelta(seconds=30), "runtime", active_microseconds=30_000_000
    )
    assert waiting.snapshot({}, START)["effectivePriority"] == 2


def test_remote_limits_cannot_assign_the_executing_owners_ageing_rules() -> None:
    from mycelial.limits import effective_limits, reference_limits

    local = reference_limits()
    local.update(priorityCeiling=2, priorityAgeSeconds=10)
    result = effective_limits(
        local,
        [
            {
                "priorityDefault": 0,
                "priorityCeiling": 0,
                "priorityAgeSeconds": 1,
                "runningTaskLimit": 1,
            }
        ],
    )
    assert (
        result["priorityDefault"],
        result["priorityCeiling"],
        result["priorityAgeSeconds"],
        result["runningTaskLimit"],
    ) == (1, 2, 10, 1)
