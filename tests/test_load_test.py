"""Check the numbers of the load test and its comparison with the published limits."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from typing import Any

import pytest

from mycelial.limits import reference_limits
from tools.load_profile import (
    PARALLEL_STEPS,
    PLAN_DEPTH,
    PLAN_GRAPH,
    PLAN_STEPS,
    REFERENCE,
    SMALL,
    SOAK,
    burst_starts,
    event_schedule,
    goal_offsets,
)
from tools.load_report import (
    RunRecords,
    Task,
    dispatch_waits,
    drain_seconds,
    evaluate,
    growth,
    percentile,
)

FORBIDDEN = {"accepted tasks lost": 0, "repeated executions": 0}


def test_reference_profile_has_the_numbers_of_the_release_plan() -> None:
    assert (REFERENCE.agents, REFERENCE.providers, REFERENCE.monitors) == (50, 10, 40)
    assert (REFERENCE.warm_up_seconds, REFERENCE.measure_seconds) == (300, 1800)
    assert SOAK == replace(REFERENCE, name="soak", measure_seconds=7200)
    assert REFERENCE.goal_period_seconds == 40
    # The release plan requires the default budgets and time limits.
    assert REFERENCE.limits() == {**reference_limits(), "name": "load-reference"}
    assert goal_offsets(REFERENCE) == [4.0 * index for index in range(10)]

    def depth(step: str) -> int:
        return 1 + max((depth(other) for other in PLAN_GRAPH[step]), default=0)

    assert len(PLAN_GRAPH) == PLAN_STEPS == 8
    assert max(map(depth, PLAN_GRAPH)) == PLAN_DEPTH == 3
    assert PARALLEL_STEPS == 2


def test_event_schedule_adds_each_burst_to_the_steady_events() -> None:
    events = event_schedule(REFERENCE)
    steady = [moment for moment, burst in events if not burst]
    assert len(steady) == 2100 * 10 and steady[-1] < 2100
    starts = burst_starts(REFERENCE)
    assert starts == [450, 750, 1050, 1350, 1650, 1950]
    for start in starts:
        burst = [moment for moment, extra in events if extra and start <= moment < start + 5]
        assert len(burst) == 100
    assert events == sorted(events)


@pytest.mark.parametrize(
    "change",
    [
        {"agents": 51},
        {"providers": 0},
        {"providers": 50},
        {"finite_goals": 41},
        {"events_per_second": 0},
        {"measure_seconds": 0},
    ],
)
def test_profile_refuses_a_topology_that_it_cannot_give(change: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="invalid_load_profile"):
        replace(REFERENCE, **change).checked()


def test_percentile_is_an_actual_sample() -> None:
    values = [float(value) for value in range(1, 101)]
    assert [percentile(values, percent) for percent in (50, 95, 99, 100)] == [50, 95, 99, 100]
    assert percentile([3.0, 1.0], 95) == 3
    assert percentile([], 95) is None


def test_dispatch_wait_excludes_only_the_time_without_a_free_slot() -> None:
    def task(decided: float, started: float, ended: float, provider: str = "a") -> Task:
        return Task(provider, decided, "accepted", decided, started, ended)

    # Two jobs fill both slots from 1 to 4. The third task is ready at 2 and starts at 5.
    tasks = [task(0, 0, 4), task(1, 1, 6), task(2, 5, 7), task(2, 5, 7, "b")]
    free, blocked = dispatch_waits(tasks, 2)
    assert free == [0, 0, 1, 3]
    assert blocked == [0, 0, 2, 0]
    # Without a free slot until the end of time, all the wait is blocked time.
    held = [replace(tasks[0], ended=None), replace(tasks[1], ended=None), tasks[2]]
    assert dispatch_waits(held, 2)[1][2] == 3


def test_drain_time_compares_with_the_level_before_the_burst() -> None:
    backlog = [(1.0, 2), (9.0, 3), (12.0, 80), (15.0, 60), (18.0, 3), (21.0, 0)]
    assert drain_seconds(backlog, 10, 15) == 3
    assert drain_seconds(backlog[:-2], 10, 15) == float("inf")
    assert drain_seconds([], 10, 15) is None


def test_growth_needs_enough_samples() -> None:
    assert growth([(index, 100.0 if index < 8 else 112.0) for index in range(16)]) == (
        pytest.approx(0.12)
    )
    assert growth([(0, 1.0), (1, 2.0)]) is None


def good_records() -> RunRecords:
    """Return the records of a short run that obeys each limit."""
    profile = SMALL
    begin, end = 0.0, float(profile.measure_seconds)
    bursts = [30.0, 90.0, 150.0]
    events = [(moment, 0.05, "ok") for moment in range(180)] + [(31.0, 0.1, "ok")] * 30
    return RunRecords(
        begin=begin,
        end=end,
        events=events,
        membership=[(moment, 0.02, "ok") for moment in range(180)],
        status_burst=[(200.0, 0.02, "ok"), (200.0, 0.01, "rate_limited")],
        reassessments=[(moment, moment + 1.0) for moment in range(180)],
        tasks=[
            Task("p", at, "accepted", at + 1, at + 1.5, at + 3, at + 600, "completed", at + 0.5)
            for at in range(0, 180, 25)
        ],
        goals=Counter(achieved=2),
        errors=Counter(rate_limited=500, busy=3),
        calls=5000,
        membership_requests=900,
        backlog=[(float(at), 0) for at in range(0, 200, 3)],
        bursts=bursts,
        host=[(float(at), 0.3, 0.4) for at in range(0, 180, 3)],
        swapped_pages=0,
        rss={"p": [(float(at), 100 * 1024 * 1024) for at in range(0, 180, 3)]},
        killed=[],
        forbidden=dict(FORBIDDEN),
        active_objects=[(float(at), 5) for at in range(0, 180, 3)],
    )


def failed(records: RunRecords, name: str = "small") -> list[str]:
    report = evaluate(replace(SMALL, name=name), records, slots=2)
    names = [gate["name"] for gate in report["gates"] if not gate["passed"]]
    assert report["passed"] is (not names)
    return names


def test_a_run_inside_each_limit_passes_and_shows_each_category() -> None:
    records = good_records()
    assert failed(records) == []
    assert failed(records, "soak") == []
    report = evaluate(SMALL, records, slots=2)
    assert report["statistics"]["acceptanceSeconds"]["count"] == 8
    # The limit applies from the send. The time from the claim stays in the report.
    assert report["statistics"]["acceptanceSeconds"]["max"] == 0.5
    assert report["statistics"]["claimToDecisionSeconds"]["max"] == 1
    assert report["categories"]["controllerErrors"] == {"rate_limited": 500, "busy": 3}
    assert report["categories"]["statusBurst"] == {"ok": 1, "rate_limited": 1}
    assert report["membershipRequestsPerSecond"] == 5


@pytest.mark.parametrize(
    ("change", "gate"),
    [
        ({"events": [(0.0, 0.05, "ok")]}, "offered events"),
        ({"events": [(0.0, 0.3, "ok")] * 210}, "event receipt p95"),
        ({"reassessments": [(0.0, None)]}, "events without an evaluation"),
        ({"membership": [(0.0, 0.2, "ok")]}, "membership query p95"),
        ({"membership_requests": 18001}, "membership requests per second"),
        ({"errors": Counter(storage_unavailable=60)}, "unexpected errors"),
        ({"swapped_pages": 1}, "swapped pages"),
        ({"swapped_pages": None}, "swapped pages"),
        ({"killed": ["p"]}, "killed for memory"),
        ({"killed": None}, "killed for memory"),
        ({"rss": {}}, "agent memory p95"),
        ({"host": []}, "mean processor use"),
        ({"backlog": []}, "burst backlog drain"),
        ({"forbidden": {"accepted tasks lost": 1}}, "accepted tasks lost"),
        ({"forbidden": {"accepted tasks lost": None}}, "accepted tasks lost"),
    ],
)
def test_one_bad_or_missing_measurement_fails_the_run(change: dict[str, Any], gate: str) -> None:
    assert gate in failed(replace(good_records(), **change))


def test_incomplete_or_late_tasks_are_not_fast_successes() -> None:
    records = good_records()
    first = records.tasks[0]
    for bad, gate in (
        (replace(first, lifecycle="expired"), "tasks in time"),
        (replace(first, ended=700.0), "tasks in time"),
        (replace(first, ended=None), "tasks in time"),
        (replace(first, decision="none", decided=None), "requests without a decision"),
        (replace(first, decided=16.0), "acceptance maximum"),
        (replace(first, released=None), "decisions without a send time"),
    ):
        assert gate in failed(replace(records, tasks=[bad, *records.tasks[1:]]))


def test_soak_also_limits_growth() -> None:
    records = good_records()
    mib = 1024 * 1024
    records.rss = {"p": [(float(at), (100 + at) * mib // 2) for at in range(180)]}
    records.active_objects = [(float(at), 5 + at) for at in range(180)]
    assert failed(records) == []
    assert failed(records, "soak") == ["agent memory growth", "active object growth"]
