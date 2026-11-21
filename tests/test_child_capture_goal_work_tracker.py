"""The root tracker publishes each goal_work commit before its next remote call (ticket 46 N4/S4).

``require_goal_work_publication`` denies the requester's guard while a
goal_work relay of the attempt is unpublished. A tracker pass that committed a
change and then held the relay across a provider request or allocation
reconcile (seconds, or a timeout) denied the requester for that whole call.
Each commit's relay is now published before the next remote I/O.
"""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

import mycelial.services.goal_work as goal_work_module
from mycelial.services.goal_work import GoalWorkTracker
from mycelial.services.settings import ServiceFault


class _Staged:
    def __init__(self) -> None:
        self.record: dict[str, Any] = {
            "withdrawalState": "none",
            "requestState": "sent",
            "cancelRequested": False,
            "cancellationState": "none",
        }


def _tracker(
    events: list[str], decision: dict[str, Any], *, allocation_fault: bool = False
) -> tuple[GoalWorkTracker, UUID, UUID]:
    goal, request, provider, authority = uuid4(), uuid4(), uuid4(), uuid4()
    me = uuid4()

    @contextmanager
    def begin() -> Any:
        yield object()

    pools = SimpleNamespace(begin=begin)
    store = SimpleNamespace(
        pools=SimpleNamespace(ordinary=pools, control=pools),
        settings=SimpleNamespace(instance_id=str(me)),
    )
    row = {
        "action_id": uuid4(),
        "provider_id": provider,
        "message": None,
        "record": {
            "claimId": str(uuid4()),
            "terms": {
                "requestUnitRef": {"authorityAgentId": str(authority), "allocationId": str(uuid4())}
            },
        },
    }
    commits = iter(range(1, 100))

    def commit(connection: Any, staged: Any) -> UUID:
        number = next(commits)
        events.append(f"commit{number}")
        return UUID(int=number)

    work = SimpleNamespace(
        _attempt=lambda connection, goal, request: row,
        _ensure=lambda connection, current: _Staged(),
        _commit=commit,
        _save=lambda staged, record: None,
        require_published=lambda actions, keys: None,
    )
    goals = SimpleNamespace(
        lock=lambda connection: None,
        load=lambda connection, goal: {"record": {"goalRef": {}}},
        advance=lambda connection, root: None,
        agent=me,
    )

    def request_decision(identifier: UUID) -> dict[str, Any]:
        events.append("provider.request")
        return decision

    client = SimpleNamespace(requester=me, provider=provider, request=request_decision)

    def reconcile(allocation: UUID) -> None:
        events.append("allocation.reconcile")
        if allocation_fault:
            raise ServiceFault("temporarily_unavailable")

    tracker = object.__new__(GoalWorkTracker)
    tracker.work = work  # type: ignore[assignment]
    tracker.goals = goals  # type: ignore[assignment]
    tracker.store = store  # type: ignore[assignment]
    tracker.clients = {provider: client}  # type: ignore[dict-item]
    tracker.roots = {authority: SimpleNamespace(reconcile=reconcile)}  # type: ignore[dict-item]
    tracker.fence = None
    tracker.after = None
    return tracker, goal, request


@pytest.fixture
def events(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record commits, publications and remote calls in their actual order."""
    recorded: list[str] = []

    def publish(store: Any, key: UUID) -> None:
        recorded.append(f"publish{key.int}")

    monkeypatch.setattr(goal_work_module, "_publish_child", publish)
    return recorded


def test_each_commit_is_published_before_the_next_remote_call(events: list[str]) -> None:
    tracker, goal, request = _tracker(events, {"decision": "pending"})
    tracker._reconcile(goal, request)
    assert events == [
        "commit1",
        "publish1",
        "provider.request",
        "commit2",
        "publish2",
        "allocation.reconcile",
    ]


def test_an_allocation_outage_still_leaves_the_observation_published(events: list[str]) -> None:
    tracker, goal, request = _tracker(events, {"decision": "pending"}, allocation_fault=True)
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker._reconcile(goal, request)
    # The provider observation was published before the failing reconcile.
    assert events.index("publish2") < events.index("allocation.reconcile")
