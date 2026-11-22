"""The requester resumes committed root goal_work relays before its guard (ticket 46 N4).

The root tracker commits ``goal_work`` changes for an attempt independently of
the requester. If its publication is still outstanding (for example its poll
stopped on a later peer fault), ``_guard`` denies the attempt with
``journal_capture_pending``. ``_resume_child`` therefore completes custody of
those committed relays too, exactly as it does for the attempt's own changes.
It never repeats a mutation, and durable gaps still deny.
"""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.services.requester import WorkRequester
from mycelial.services.settings import ServiceFault


class _Result:
    def __init__(self, rows: list[tuple[str, UUID]]) -> None:
        self.rows = rows

    def all(self) -> list[tuple[str, UUID]]:
        return self.rows


class _Connection:
    """Answer the pending-relay query from committed rows and record its predicate."""

    def __init__(self, relays: list[tuple[str, UUID, bool]], actions: set[UUID]) -> None:
        self.relays = relays
        self.actions = actions
        self.statements: list[str] = []

    def execute(self, statement: Any, values: dict[str, Any]) -> _Result:
        sql = str(statement)
        self.statements.append(sql)
        families = {"work_attempts", "goal_work"} if "'goal_work'" in sql else {"work_attempts"}
        rows = [
            (family, subject)
            for family, subject, published in self.relays
            if not published
            and (
                (family in families and subject in self.actions)
                or (family == "work_tasks" and subject == values["parent"])
            )
        ]
        return _Result(rows)


class _Child:
    def __init__(self, relays: list[tuple[str, UUID, bool]], gaps: set[tuple[str, UUID]]) -> None:
        self.relays = relays
        self.gaps = gaps
        self.published: list[tuple[str, UUID]] = []

    def active(self, connection: Any) -> bool:
        return True

    def publish_scope(self, family: str, subject: UUID) -> None:
        self.published.append((family, subject))
        self.relays[:] = [
            (f, s, True if (f, s) == (family, subject) else done) for f, s, done in self.relays
        ]

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        if (family, subject) in self.gaps or any(
            (f, s) == (family, subject) and not done for f, s, done in self.relays
        ):
            raise ServiceFault("journal_capture_pending")


def _requester(child: _Child, connection: _Connection, parent: UUID | None) -> WorkRequester:
    requester = object.__new__(WorkRequester)

    @contextmanager
    def begin() -> Any:
        yield connection

    requester.store = SimpleNamespace(  # type: ignore[assignment]
        child=child, pools=SimpleNamespace(ordinary=SimpleNamespace(begin=begin))
    )
    requester.compatibility_only = True
    scope = SimpleNamespace(goal_id=uuid4(), operation_id=uuid4(), parent_task_id=parent)
    requester.context_authority = lambda connection, session: scope  # type: ignore[assignment,return-value]
    requester._key = lambda scope: {"goal": scope.goal_id, "operation": scope.operation_id}  # type: ignore[method-assign]
    return requester


def test_committed_root_goal_work_relay_is_published_before_the_guard_check() -> None:
    action, other = uuid4(), uuid4()
    relays = [("goal_work", action, False), ("goal_work", other, False)]
    child = _Child(relays, set())
    connection = _Connection(relays, {action})
    requester = _requester(child, connection, None)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        child.require(connection, "goal_work", action)
    requester._resume_child(object())
    # Only this operation's attempt is resumed; another root row is untouched.
    assert child.published == [("goal_work", action)]
    child.require(connection, "goal_work", action)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        child.require(connection, "goal_work", other)


def test_attempt_and_parent_relays_are_still_resumed() -> None:
    action, parent = uuid4(), uuid4()
    relays = [("work_attempts", action, False), ("work_tasks", parent, False)]
    child = _Child(relays, set())
    requester = _requester(child, _Connection(relays, {action}), parent)
    requester._resume_child(object())
    assert sorted(child.published) == sorted([("work_attempts", action), ("work_tasks", parent)])


def test_a_durable_goal_work_gap_still_denies_after_the_resume() -> None:
    action = uuid4()
    relays: list[tuple[str, UUID, bool]] = []
    child = _Child(relays, {("goal_work", action)})
    connection = _Connection(relays, {action})
    _requester(child, connection, None)._resume_child(object())
    assert child.published == []
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        child.require(connection, "goal_work", action)


def test_inactive_compatibility_boundary_is_refused() -> None:
    child = _Child([], set())
    requester = _requester(child, _Connection([], set()), None)
    requester.compatibility_only = False
    with pytest.raises(ServiceFault, match="^execution_boundary_unavailable$"):
        requester._resume_child(object())
