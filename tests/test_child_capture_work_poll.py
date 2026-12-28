"""Keep the provider expiry/settlement batch fair and isolated (ticket 46 review F2, F8).

``WorkStore.poll`` runs mandatory expiries in a bounded batch of four due tasks.
A task whose settlement stays deferred (for example behind a sticky custody gap)
must not starve the others, and a revision conflict on one task must not stop the
other expiries of the batch. Each task has its own transaction (ticket 64).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import work as work_module
from mycelial.services.settings import ServiceFault
from mycelial.services.work import WorkStore


@dataclass
class _Result:
    rows: list[Any] = field(default_factory=list)

    def mappings(self) -> _Result:
        return self

    def __iter__(self) -> Iterator[Any]:
        return iter(self.rows)


@dataclass
class _Connection:
    """Serve the due batch and model transactions over an effect log."""

    due: set[UUID]
    committed: list[UUID] = field(default_factory=list)
    frames: list[list[UUID]] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        values = parameters or {}
        if "FROM control.work_tasks WHERE" in sql:
            after = values["after"]
            rows = sorted(task for task in self.due if after is None or task > after)
            return _Result([{"task_id": task, "requester_id": uuid4()} for task in rows[:4]])
        return _Result()

    def record(self, task: UUID) -> None:
        (self.frames[-1] if self.frames else self.committed).append(task)

    @contextmanager
    def begin(self) -> Iterator[None]:
        self.frames.append([])
        try:
            yield
        except BaseException:
            self.frames.pop()
            raise
        effects = self.frames.pop()
        (self.frames[-1] if self.frames else self.committed).extend(effects)


@dataclass
class _Pool:
    connection: _Connection

    @contextmanager
    def begin(self) -> Iterator[_Connection]:
        with self.connection.begin():
            yield self.connection


def _store(
    connection: _Connection,
    deferred: set[UUID],
    conflict: set[UUID],
) -> WorkStore:
    work = object.__new__(WorkStore)
    pool = _Pool(connection)
    work.store = cast(
        Any,
        SimpleNamespace(
            child=SimpleNamespace(publish_due=lambda: None),
            pools=SimpleNamespace(ordinary=pool, control=pool),
            settings=SimpleNamespace(input_retention_seconds=60),
        ),
    )
    seams = cast(Any, work)
    seams.fence = lambda connection, generation: None
    seams._pending_after = None
    seams._due_after = None
    seams._task_row = lambda connection, sender, task: {"task_id": task}
    seams._advance_task = lambda connection, row: None
    seams._publish_capacity = lambda: None

    def settle(connection: _Connection, row: dict[str, Any]) -> None:
        task = row["task_id"]
        connection.record(task)
        if task in conflict:
            # A concurrent owner committed first; the capture lock rejects it.
            raise ServiceFault("conflict", 409)
        if task not in deferred:
            connection.due.discard(task)

    work.cancellation = cast(Any, SimpleNamespace(settle_pending=settle))
    return work


@pytest.fixture(autouse=True)
def _no_acceptance(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(work_module, "publish_pending_acceptance", lambda store: None)


def test_deferred_tasks_with_the_lowest_ids_cannot_starve_the_others() -> None:
    tasks = sorted(uuid4() for _ in range(6))
    deferred = set(tasks[:4])
    connection = _Connection(due=set(tasks))
    work = _store(connection, deferred, set())
    for _ in range(2):
        work.poll()
    # Without the rotating cursor every poll would re-select the four deferred tasks.
    assert connection.due == deferred
    # The short page wrapped, so the next poll starts again from the oldest.
    assert work._due_after is None
    work.poll()
    assert connection.committed[-4:] == tasks[:4]


def test_one_conflicting_expiry_does_not_stop_the_batch() -> None:
    tasks = sorted(uuid4() for _ in range(4))
    connection = _Connection(due=set(tasks))
    work = _store(connection, set(), {tasks[1]})
    work.poll()
    assert connection.committed == [tasks[0], tasks[2], tasks[3]]
    assert connection.due == {tasks[1]}


def test_other_faults_still_abort_the_batch() -> None:
    tasks = sorted(uuid4() for _ in range(2))
    connection = _Connection(due=set(tasks))
    work = _store(connection, set(), set())

    def broken(connection: _Connection, row: dict[str, Any]) -> None:
        raise ServiceFault("journal_invalid_request", 400)

    work.cancellation = cast(Any, SimpleNamespace(settle_pending=broken))
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        work.poll()


def test_a_rolled_back_expiry_is_retried_before_the_next_task() -> None:
    """Ticket 64: the task must join its own pending reservation first."""
    tasks = sorted(uuid4() for _ in range(3))
    connection = _Connection(due=set(tasks))
    work = _store(connection, set(), set())
    attempts: list[UUID] = []

    def settle(connection: _Connection, row: dict[str, Any]) -> None:
        attempts.append(row["task_id"])
        connection.record(row["task_id"])
        if attempts == [tasks[0]]:
            raise ServiceFault("temporarily_unavailable")
        connection.due.discard(row["task_id"])

    work.cancellation = cast(Any, SimpleNamespace(settle_pending=settle))
    work.poll()
    assert attempts == [tasks[0], tasks[0], tasks[1], tasks[2]]
    assert connection.committed == tasks
