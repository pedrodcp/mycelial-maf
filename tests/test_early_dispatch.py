"""Verify that a task which can start does not wait for a later scheduler tick."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest

from mycelial.services import workers as workers_module
from mycelial.services.scheduling import WorkScheduler
from mycelial.services.workers import WorkerStore


class _Connection:
    """Answer the page of open tasks by the cursor, and no ready task."""

    def __init__(self, tasks: list[UUID]) -> None:
        self.tasks = tasks

    def execute(self, _: object, parameters: dict[str, Any] | None = None) -> Any:
        page: list[UUID] = []
        if parameters is not None:
            after = parameters["after"]
            page = [task for task in sorted(self.tasks) if after is None or task > after][:4]
        rows = SimpleNamespace(all=lambda: page)
        return SimpleNamespace(scalars=lambda: rows, mappings=lambda: rows)


def test_a_short_page_starts_the_next_scan_at_the_first_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _Connection([UUID(int=value) for value in range(2, 8)])
    probed: list[int] = []
    scheduler = WorkScheduler.__new__(WorkScheduler)
    scheduler.after = None
    scheduler.store = cast(
        Any,
        SimpleNamespace(
            pools=SimpleNamespace(
                ordinary=SimpleNamespace(begin=lambda: nullcontext(connection)),
            )
        ),
    )
    scheduler.work = cast(
        Any,
        SimpleNamespace(
            fence=lambda *_: 1,
            policy=SimpleNamespace(_lock_authority=lambda _: None),
            require_capacity_accounting=lambda _: None,
        ),
    )
    monkeypatch.setattr(scheduler, "probe", lambda task: probed.append(task.int))
    assert scheduler._scan() == []
    assert probed == [2, 3, 4, 5]
    scheduler._scan()
    assert probed[4:] == [6, 7]
    # The new task has an earlier ID than each task of the last page.
    connection.tasks.append(UUID(int=1))
    scheduler._scan()
    assert probed[6:] == [1, 2, 3, 4]


def test_the_end_of_a_job_asks_for_the_next_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("stop", "replacement", "checkpoint", "launch"):
        monkeypatch.setattr(workers_module, f"publish_pending_{name}", lambda _: None)
    signals: list[bool] = []
    job: Future[None] = Future()
    workers = WorkerStore.__new__(WorkerStore)
    workers.store = cast(Any, SimpleNamespace(session=SimpleNamespace(publish_due=lambda: None)))
    workers.work = cast(Any, SimpleNamespace(on_ready=lambda: signals.append(True)))
    workers.scheduler = cast(Any, SimpleNamespace(candidates=lambda: [UUID(int=1)]))
    workers.executor = cast(Any, SimpleNamespace(submit=lambda *_: job))
    workers.executions = set()
    monkeypatch.setattr(workers, "interrupted", lambda: None)
    monkeypatch.setattr(workers, "prepare", lambda _: ())
    workers.poll()
    assert workers.executions == {job} and signals == []
    job.set_result(None)
    assert signals == [True]
