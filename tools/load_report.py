"""Compare the raw records of one load run with the limits of the release plan.

This module does no I/O. A run passes only when each check has data and passes. A
check without data fails: absent evidence is not a success.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from tools.load_profile import LoadProfile

MIB = 1024 * 1024
# The load itself must be near the planned load, or the result is for another test.
OFFERED_FLOOR = 0.95
MEMBERSHIP_CEILING = 100
RSS_LIMIT = 192 * MIB
DRAIN_SECONDS = 30
# A published limit gave these answers. The caller waits and asks again.
WAITS = frozenset({"rate_limited", "busy"})


def percentile(values: Sequence[float], percent: float) -> float | None:
    """Return the nearest-rank percentile: an actual sample, never a smaller estimate."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(percent / 100 * len(ordered)) - 1)]


def summary(values: Iterable[float]) -> dict[str, float | int | None]:
    """Return the sample count and the three published percentiles, and the maximum."""
    samples = list(values)
    return {
        "count": len(samples),
        "p50": percentile(samples, 50),
        "p95": percentile(samples, 95),
        "p99": percentile(samples, 99),
        "max": max(samples, default=None),
    }


@dataclass(frozen=True)
class Task:
    """One accepted or refused work request, from the databases of both agents."""

    provider: str
    sent: float
    decision: str
    decided: float | None = None
    started: float | None = None
    ended: float | None = None
    complete_by: float | None = None
    lifecycle: str | None = None
    # All permission checks passed, and the requester starts to send. ``sent`` is earlier:
    # the requester stores its claim, and then does the last checks.
    released: float | None = None


@dataclass
class RunRecords:
    """All raw records of one measured window. Times are seconds on one clock."""

    begin: float
    end: float
    # (send time, seconds, outcome); outcome "ok", "rate_limited" or an error code.
    events: list[tuple[float, float, str]] = field(default_factory=list)
    membership: list[tuple[float, float, str]] = field(default_factory=list)
    status_burst: list[tuple[float, float, str]] = field(default_factory=list)
    # (durable receipt, recorded evaluation or None)
    reassessments: list[tuple[float, float | None]] = field(default_factory=list)
    tasks: list[Task] = field(default_factory=list)
    # From the decision to ask for work until the requester knows the acceptance.
    request_seconds: list[float] = field(default_factory=list)
    goals: Counter[str] = field(default_factory=Counter)
    # Refusals and errors of the controllers, with their code. See ``WAITS``.
    errors: Counter[str] = field(default_factory=Counter)
    calls: int = 0
    membership_requests: int = 0
    # (time, pending inbox and outbox records in all agents)
    backlog: list[tuple[float, int]] = field(default_factory=list)
    bursts: list[float] = field(default_factory=list)
    # (time, busy share of all processors, used share of the memory)
    host: list[tuple[float, float, float]] = field(default_factory=list)
    swapped_pages: int | None = None
    # agent -> [(time, bytes)] of the main service process
    rss: dict[str, list[tuple[float, int]]] = field(default_factory=dict)
    killed: list[str] | None = None
    # Counts that must be zero. ``None`` tells that the check did not run.
    forbidden: dict[str, int | None] = field(default_factory=dict)
    # (time, retained active objects in all agents)
    active_objects: list[tuple[float, int]] = field(default_factory=list)


@dataclass(frozen=True)
class Gate:
    """One comparison with its measured value."""

    name: str
    value: float | int | None
    limit: str
    passed: bool

    def record(self) -> dict[str, Any]:
        """Return the public form."""
        return {
            "name": self.name,
            "value": round(self.value, 6) if isinstance(self.value, float) else self.value,
            "limit": self.limit,
            "passed": self.passed,
        }


def at_most(name: str, value: float | int | None, limit: float, unit: str = "") -> Gate:
    """Pass when a value exists and is not more than the limit."""
    return Gate(name, value, f"<= {limit:g}{unit}", value is not None and value <= limit)


def below(name: str, value: float | int | None, limit: float, unit: str = "") -> Gate:
    """Pass when a value exists and is less than the limit."""
    return Gate(name, value, f"< {limit:g}{unit}", value is not None and value < limit)


def at_least(name: str, value: float | int | None, limit: float, unit: str = "") -> Gate:
    """Pass when a value exists and is not less than the limit."""
    return Gate(name, value, f">= {limit:g}{unit}", value is not None and value >= limit)


def dispatch_waits(tasks: Sequence[Task], slots: int) -> tuple[list[float], list[float]]:
    """Divide the wait of each started task into free time and blocked time.

    A task is blocked while its provider already runs ``slots`` jobs. The plan sets a
    limit only for the time with a free slot, and wants the blocked time separately.
    """
    free, blocked = [], []
    for task in tasks:
        if task.decided is None or task.started is None:
            continue
        full = 0.0
        changes = sorted(
            change
            for other in tasks
            if other is not task and other.provider == task.provider and other.started is not None
            for change in (
                (other.started, 1),
                (other.ended if other.ended is not None else math.inf, -1),
            )
        )
        running, since = 0, None
        for moment, change in changes:
            running += change
            if running >= slots and since is None:
                since = moment
            elif running < slots and since is not None:
                full += max(0.0, min(moment, task.started) - max(since, task.decided))
                since = None
        free.append(max(0.0, task.started - task.decided - full))
        blocked.append(full)
    return free, blocked


def drain_seconds(backlog: Sequence[tuple[float, int]], burst: float, end: float) -> float | None:
    """Return the time after a burst until the backlog is at its level before the burst."""
    before = [count for moment, count in backlog if burst - 30 <= moment < burst]
    after = [(moment, count) for moment, count in backlog if moment >= end]
    if not before or not after:
        return None
    normal = max(before)
    return next((moment - end for moment, count in after if count <= normal), math.inf)


def growth(samples: Sequence[tuple[float, float]]) -> float | None:
    """Compare the median of the last quarter with the median of the first quarter."""
    if len(samples) < 8:
        return None
    values = [value for _, value in sorted(samples)]
    quarter = len(values) // 4
    first, last = percentile(values[:quarter], 50), percentile(values[-quarter:], 50)
    if not first or last is None:
        return None
    return last / first - 1


def _unexpected(records: Sequence[tuple[float, float, str]]) -> int:
    return sum(outcome != "ok" and outcome not in WAITS for _, _, outcome in records)


def evaluate(profile: LoadProfile, records: RunRecords, *, slots: int) -> dict[str, Any]:
    """Return the complete report of one run: statistics, categories and all checks."""
    seconds = records.end - records.begin
    accepted = [task for task in records.tasks if task.decision == "accepted"]
    decided_tasks = [task for task in records.tasks if task.decided is not None]
    acceptance = [
        task.decided - task.released
        for task in decided_tasks
        if task.decided is not None and task.released is not None
    ]
    claimed = [task.decided - task.sent for task in decided_tasks if task.decided is not None]
    free, blocked = dispatch_waits(records.tasks, slots)
    evaluated = [done - receipt for receipt, done in records.reassessments if done is not None]
    receipts = [elapsed for _, elapsed, outcome in records.events if outcome == "ok"]
    membership = [elapsed for _, elapsed, outcome in records.membership if outcome == "ok"]
    in_time = sum(
        task.lifecycle == "completed"
        and task.ended is not None
        and task.complete_by is not None
        and task.ended <= task.complete_by
        for task in accepted
    )
    calls = records.calls + len(records.events) + len(records.membership)
    unexpected = (
        _unexpected(records.events)
        + _unexpected(records.membership)
        + sum(count for code, count in records.errors.items() if code not in WAITS)
    )
    planned_events = (
        profile.events_per_second * seconds + len(records.bursts) * profile.burst_events
    )
    drains = [
        drain_seconds(records.backlog, burst, burst + profile.burst_seconds)
        for burst in records.bursts
    ]
    known = [drain for drain in drains if drain is not None]
    rss = [float(size) for samples in records.rss.values() for _, size in samples]
    receipt, decided = summary(receipts), summary(acceptance)
    dispatch, reassess = summary(free), summary(evaluated)
    queries = summary(membership)
    gates = [
        at_least("offered events", len(records.events) / planned_events, OFFERED_FLOOR),
        at_least(
            "offered work requests",
            len(records.tasks) / (profile.requests_per_second * seconds),
            OFFERED_FLOOR,
        ),
        at_most("event receipt p95", receipt["p95"], 0.25, " s"),
        at_most("event receipt p99", receipt["p99"], 1, " s"),
        at_most("acceptance p95", decided["p95"], 2, " s"),
        at_most("acceptance p99", decided["p99"], 5, " s"),
        at_most("acceptance maximum", decided["max"], 15, " s"),
        at_most(
            "requests without a decision",
            sum(task.decided is None for task in records.tasks),
            0,
        ),
        at_most(
            "decisions without a send time",
            sum(task.released is None for task in decided_tasks),
            0,
        ),
        at_most("dispatch with a free slot p95", dispatch["p95"], 2, " s"),
        at_most("reassessment p95", reassess["p95"], 5, " s"),
        at_most(
            "events without an evaluation",
            sum(done is None for _, done in records.reassessments),
            0,
        ),
        at_most("membership query p95", queries["p95"], 0.1, " s"),
        at_most("membership query p99", queries["p99"], 0.5, " s"),
        at_most(
            "membership requests per second",
            records.membership_requests / seconds,
            MEMBERSHIP_CEILING,
        ),
        below("unexpected errors", unexpected / calls if calls else None, 0.01),
        at_least("tasks in time", in_time / len(accepted) if accepted else None, 0.99),
        below(
            "mean processor use",
            sum(busy for _, busy, _ in records.host) / len(records.host) if records.host else None,
            0.8,
        ),
        below("host memory", max((used for _, _, used in records.host), default=None), 0.85),
        at_most("swapped pages", records.swapped_pages, 0),
        at_most("killed for memory", None if records.killed is None else len(records.killed), 0),
        at_most("agent memory p95", percentile(rss, 95), RSS_LIMIT, " bytes"),
        Gate(
            "burst backlog drain",
            max(known, default=None),
            f"<= {DRAIN_SECONDS} s",
            bool(drains) and len(known) == len(drains) and max(known) <= DRAIN_SECONDS,
        ),
        *(at_most(name, count, 0) for name, count in sorted(records.forbidden.items())),
    ]
    if profile.name == "soak":
        gates += [
            at_most(
                "agent memory growth",
                max(
                    (
                        change
                        for samples in records.rss.values()
                        if (change := growth([(at, float(size)) for at, size in samples]))
                        is not None
                    ),
                    default=None,
                ),
                0.1,
            ),
            at_most(
                "active object growth",
                growth([(at, float(count)) for at, count in records.active_objects]),
                0.1,
            ),
        ]
    return {
        "profile": profile.name,
        "seconds": seconds,
        "passed": all(gate.passed for gate in gates),
        "gates": [gate.record() for gate in gates],
        "statistics": {
            "eventReceiptSeconds": receipt,
            "acceptanceSeconds": decided,
            "claimToDecisionSeconds": summary(claimed),
            "requestToKnownAcceptanceSeconds": summary(records.request_seconds),
            "dispatchFreeSeconds": dispatch,
            "dispatchBlockedSeconds": summary(blocked),
            "reassessmentSeconds": reassess,
            "membershipQuerySeconds": queries,
            "taskSeconds": summary(
                task.ended - task.sent for task in accepted if task.ended is not None
            ),
            "statusBurstSeconds": summary(
                elapsed for _, elapsed, outcome in records.status_burst if outcome == "ok"
            ),
        },
        "categories": {
            "events": dict(Counter(outcome for _, _, outcome in records.events)),
            "membershipQueries": dict(Counter(outcome for _, _, outcome in records.membership)),
            "statusBurst": dict(Counter(outcome for _, _, outcome in records.status_burst)),
            "decisions": dict(Counter(task.decision for task in records.tasks)),
            "tasks": dict(Counter(task.lifecycle or "unknown" for task in accepted)),
            "goals": dict(records.goals),
            "controllerErrors": dict(records.errors),
        },
        "membershipRequestsPerSecond": records.membership_requests / seconds,
    }
