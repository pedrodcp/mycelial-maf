"""Describe the fifty-agent capacity profile as plain numbers and send times.

This module does no I/O. ``REFERENCE`` is the profile of the release plan
(``.scratch/framework/workload-and-release.md``). ``SMALL`` keeps the same shape on
a small computer. It tests the load program only, and it proves no capacity.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from typing import Any

from mycelial.limits import reference_limits

OWNERS = 2
PLAN_STEPS = 8
PLAN_DEPTH = 3
# Three levels. The limit of the requesting agent permits two running steps at a time.
PLAN_GRAPH: dict[str, tuple[str, ...]] = {
    "a1": (),
    "a2": (),
    "a3": (),
    "b1": ("a1", "a2"),
    "b2": ("a2",),
    "b3": ("a3",),
    "c1": ("b1", "b2"),
    "c2": ("b3",),
}
# The requester sends no third step before one of two is complete.
PARALLEL_STEPS = 2
EVENT_BYTES = 4096
INPUT_BYTES = 16384
OUTPUT_BYTES = 4096


@dataclass(frozen=True)
class LoadProfile:
    """One size of the test. All rates are for the full network, per second."""

    name: str
    agents: int
    providers: int
    finite_goals: int
    events_per_second: float
    requests_per_second: float
    warm_up_seconds: int
    measure_seconds: int
    burst_events: int
    burst_seconds: int
    burst_every_seconds: int
    membership_poll_seconds: int
    status_burst_per_second: int
    status_burst_seconds: int
    handler_milliseconds: int
    # Bounds of the shared services. They are part of the recorded result.
    database_memory: str
    database_cpus: str
    database_connections: int
    database_buffers: str
    issuer_memory: str
    # The only changes to the published default limits, for a slow computer.
    changed_limits: tuple[tuple[str, int], ...] = ()

    @property
    def monitors(self) -> int:
        """Return the number of agents that each keep one standing goal."""
        return self.agents - self.providers

    @property
    def goal_period_seconds(self) -> float:
        """Return the time between two starts of a finite goal in one agent."""
        return PLAN_STEPS * self.finite_goals / self.requests_per_second

    def limits(self) -> dict[str, Any]:
        """Return the owner limits of each agent: the published defaults and any change."""
        limits = reference_limits()
        return {**limits, "name": f"load-{self.name}", **dict(self.changed_limits)}

    def checked(self) -> LoadProfile:
        """Refuse a profile that the topology can't give."""
        if (
            self.agents % OWNERS
            or self.providers % OWNERS
            or not 0 < self.providers < self.agents
            or not 0 < self.finite_goals <= self.monitors
            or min(self.events_per_second, self.requests_per_second) <= 0
            or self.warm_up_seconds < 0
            or self.measure_seconds <= 0
        ):
            raise ValueError("invalid_load_profile")
        return self

    def record(self) -> dict[str, Any]:
        """Return every number, for the manifest of a result."""
        return asdict(self) | {
            "plan_graph": {key: list(value) for key, value in PLAN_GRAPH.items()}
        }


REFERENCE = LoadProfile(
    name="reference",
    agents=50,
    providers=10,
    finite_goals=10,
    events_per_second=10,
    requests_per_second=2,
    warm_up_seconds=300,
    measure_seconds=1800,
    burst_events=100,
    burst_seconds=5,
    burst_every_seconds=300,
    membership_poll_seconds=5,
    status_burst_per_second=200,
    status_burst_seconds=5,
    handler_milliseconds=250,
    database_memory="8g",
    database_cpus="6",
    database_connections=400,
    database_buffers="2GB",
    issuer_memory="2g",
).checked()

SOAK = replace(REFERENCE, name="soak", measure_seconds=7200)

SMALL = replace(
    REFERENCE,
    name="small",
    agents=6,
    providers=2,
    finite_goals=1,
    events_per_second=1,
    requests_per_second=0.04,
    warm_up_seconds=30,
    measure_seconds=180,
    burst_events=10,
    burst_every_seconds=60,
    status_burst_per_second=20,
    database_memory="1g",
    database_cpus="2",
    database_connections=100,
    database_buffers="256MB",
    issuer_memory="1g",
    changed_limits=(
        ("acceptanceSeconds", 60),
        ("inputDeliverySeconds", 90),
        ("plannerSeconds", 10),
    ),
).checked()

PROFILES = {profile.name: profile for profile in (REFERENCE, SOAK, SMALL)}


def event_schedule(profile: LoadProfile) -> list[tuple[float, bool]]:
    """Return each event as (seconds after the start of the load, part of a burst).

    The steady events continue during a burst, so a burst is additional load. The
    first burst comes one half period after the start of the measurement. Then each
    burst has time to drain before the run ends.
    """
    end = profile.warm_up_seconds + profile.measure_seconds
    steady = [
        (index / profile.events_per_second, False)
        for index in range(int(end * profile.events_per_second))
    ]
    burst = [
        (start + index * profile.burst_seconds / profile.burst_events, True)
        for start in burst_starts(profile)
        for index in range(profile.burst_events)
    ]
    return sorted(steady + burst)


def burst_starts(profile: LoadProfile) -> list[float]:
    """Return the start of each burst, in seconds after the start of the load."""
    first = profile.warm_up_seconds + profile.burst_every_seconds / 2
    end = profile.warm_up_seconds + profile.measure_seconds
    count = int((end - first) // profile.burst_every_seconds) + 1 if first < end else 0
    return [first + index * profile.burst_every_seconds for index in range(count)]


def goal_offsets(profile: LoadProfile) -> list[float]:
    """Spread the first starts of the finite goals over one period."""
    return [
        index * profile.goal_period_seconds / profile.finite_goals
        for index in range(profile.finite_goals)
    ]
