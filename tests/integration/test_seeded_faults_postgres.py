"""Break seeded database commits of two real services while they finish real work.

Each seed takes other places from one shuffled list, so all seeds together break every place.
Print and keep the seed: the same seed gives the same faults in the same order.
"""

from __future__ import annotations

import json
import os
import platform
import random
import socket
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from dataclasses import replace
from typing import Any, Self
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_scheduling_postgres import limits
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    allocation_case,
    authority_environment,
    decided,
    disclosure_environment,
    input_with_disclosure,
    request_with_disclosure,
    work_environment,
)
from tests.integration.test_workers_postgres import install_worker
from tools.commit_fault_fixture import CommitPoint, commit_fault, crash_when_reached, persistent
from tools.service_fixture import start_service, wait_for_service_ready

__all__ = ["allocation_case", "authority_environment", "disclosure_environment", "work_environment"]
pytestmark = [
    pytest.mark.acceptance("A04", "A06", "A13", "A43", "A46", "A55", "A56", "A57", "A78"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SEEDED_FAULT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real seeded fault qualification",
    ),
]

SEEDS = (1, 2, 3)
ROOT, PROVIDER = "root", "provider"
# Each place is one commit that work between two agents depends on.
PLACES = (
    (ROOT, "request_allocations", "INSERT"),
    (ROOT, "request_allocations", "UPDATE"),
    (ROOT, "disclosure_decisions", "INSERT"),
    (PROVIDER, "disclosure_offers", "INSERT"),
    (PROVIDER, "inbox", "INSERT"),
    (PROVIDER, "work_requests", "INSERT"),
    (PROVIDER, "work_tasks", "INSERT"),
    (PROVIDER, "work_tasks", "UPDATE"),
    (PROVIDER, "worker_jobs", "INSERT"),
    (PROVIDER, "worker_jobs", "UPDATE"),
)
DATABASE = "database"


def rounds(seed: int) -> list[tuple[str, CommitPoint | None]]:
    """Return the faults of one seed; the last round kills the database server itself."""
    chance = random.Random(36)  # noqa: S311 - a repeatable test order, not a secret
    faults: list[tuple[str, CommitPoint | None]] = []
    for side, table, event in PLACES:
        for mode in ("drop", "hold"):
            change = chance.choice((1, 2)) if event == "UPDATE" and side == PROVIDER else 1
            faults.append((side, CommitPoint(table, event, mode, change)))  # type: ignore[arg-type]
    chance.shuffle(faults)
    return [*faults[seed - 1 :: len(SEEDS)], (DATABASE, None)]


class RunLedger:
    """Count real worker runs outside MAF, by the text that each run received."""

    def __init__(self) -> None:
        """Listen on this computer only."""
        self.runs: Counter[str] = Counter()
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.server.accept()
            except OSError:
                return
            with connection:
                connection.settimeout(5)
                try:
                    self.runs[connection.makefile("r").readline().strip()] += 1
                except OSError:
                    self.runs["unreadable"] += 1

    def __enter__(self) -> Self:
        """Start before the first worker."""
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        """Close the listener, which ends its thread."""
        self.server.shutdown(socket.SHUT_RDWR)
        self.server.close()
        self.thread.join(timeout=5)


@pytest.fixture
def ledger() -> Iterator[RunLedger]:
    with RunLedger() as value:
        yield value


def finish_input(
    e: WorkEnvironment, client: Any, label: str, *, after_receipt: Callable[[], None] | None = None
) -> tuple[dict[str, Any], UUID, dict[str, Any], dict[str, Any]]:
    """Request one task and give it its input; return the request, its receipts and the task."""
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=170)
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    if after_receipt is not None:
        after_receipt()
    decision = decided(e, UUID(message["payload"]["requestId"]), seconds=60)
    assert decision["decision"] == "accepted", decision
    task = client.task(UUID(decision["taskRef"]["taskId"]))
    content, content_permission = input_with_disclosure(e, task, value={"message": label})
    e.client.deliver(content, disclosure_receipt=content_permission)
    return message, permission, receipt, decision


def ended(client: Any, task_id: UUID, seconds: float = 60) -> dict[str, Any]:
    """Wait until the task has an end, or shows that MAF does not know the end."""
    until = time.monotonic() + seconds
    while True:
        task: dict[str, Any] = client.task(task_id)
        if task["lifecycle"] != "open" or task.get("progress") == "recovering":
            return task
        assert time.monotonic() < until, task
        time.sleep(0.2)


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "outstanding": 12, "requests": 12, "completion": 180}],
    indirect=True,
)
@pytest.mark.parametrize("seed", SEEDS)
def test_seeded_commit_faults_lose_no_accepted_work_and_repeat_no_run(
    work_environment: WorkEnvironment, ledger: RunLedger, seed: int
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    source = (
        "import socket\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        f"with socket.create_connection(('127.0.0.1', {ledger.port}), timeout=5) as ledger:\n"
        "    ledger.sendall(channel.input['message'].encode() + b'\\n')\n"
        "channel.result(channel.input)\n"
    )
    settings, registration = install_worker(e, "echo", source=source)
    limits(e, pendingTaskLimit=12, runningTaskLimit=8, completionSeconds=180)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    owner = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    client = persistent(owner)
    calm = replace(
        e,
        units=persistent(e.units),
        source=persistent(e.source),
        preflight=persistent(e.preflight),
        client=persistent(e.client),
    )
    sides = {
        ROOT: (e.root_settings, base.service_container),
        PROVIDER: (settings, e.container),
    }
    done: list[tuple[str, dict[str, Any], UUID, dict[str, Any], dict[str, Any]]] = []

    def lose_database() -> None:
        # The receipt is out, but the provider has not answered the request yet.
        fixture.docker("kill", fixture.containers[0])
        fixture.docker("start", fixture.containers[0])

    try:
        for number, (side, point) in enumerate(rounds(seed)):
            label = f"seed-{seed}-round-{number}"
            print(f"{label}: {side} {point}", flush=True)
            if point is None:
                values = finish_input(calm, client, label, after_receipt=lose_database)
            else:
                target, container = sides[side]

                def crash(target: Any = target, container: str = container) -> None:
                    fixture.docker("kill", container)
                    fixture.docker("start", container)
                    wait_for_service_ready(fixture, target, container)

                administrator = fixture.operator_settings().model_copy(
                    update={"name": target.database.name}
                )
                with commit_fault(administrator, point) as fault:
                    with (
                        crash_when_reached(fault, crash)
                        if point.mode == "hold"
                        else (nullcontext())
                    ):
                        values = finish_input(calm, client, label)
                        ended(client, UUID(values[3]["taskRef"]["taskId"]))
                    assert fault.reached(), f"{point} was not reached"
            task = ended(client, UUID(values[3]["taskRef"]["taskId"]))
            print(f"{label}: {task['lifecycle']} {task.get('progress')}", flush=True)
            done.append((label, *values))
        verify(calm, client, ledger, done)
    finally:
        owner.close()
        fixture.docker("stop", "--time", "1", e.container)


def verify(
    e: WorkEnvironment,
    client: Any,
    ledger: RunLedger,
    done: list[tuple[str, dict[str, Any], UUID, dict[str, Any], dict[str, Any]]],
) -> None:
    """Compare each earlier answer with the stored state and with the separate run ledger."""
    uncertain = 0
    for label, message, permission, receipt, decision in done:
        # The same message gets the same receipt and the same task, also after every crash.
        assert e.client.deliver(message, disclosure_receipt=permission) == receipt
        current = e.client.request(UUID(message["payload"]["requestId"]))
        assert current["taskRef"] == decision["taskRef"]
        task = client.task(UUID(decision["taskRef"]["taskId"]))
        assert task["acceptedTerms"] == decision["acceptedTerms"]
        assert ledger.runs[label] <= 1, "a worker ran two times"
        if task["lifecycle"] == "completed":
            assert ledger.runs[label] == 1
            assert json.loads(client.result(UUID(task["taskRef"]["taskId"]))) == {"message": label}
        elif task["executionObservation"]["state"] == "unknown":
            # MAF does not guess: it cannot know if the worker finished. The deadline can end
            # the task, but it proves no stop, so the unknown run stays visible.
            uncertain += 1
            assert (task["lifecycle"], task.get("progress")) == ("open", "recovering") or (
                task["lifecycle"] == "expired"
            )
            with pytest.raises(ServiceFault, match="not_found"):
                client.result(UUID(task["taskRef"]["taskId"]))
        else:
            # The worker never started, so nothing ran.
            assert task["lifecycle"] == "failed"
            assert task["executionObservation"]["state"] == "not_started"
            assert ledger.runs[label] == 0
    assert set(ledger.runs) <= {label for label, *_ in done}
    base, goals, owner, _, _, goal = e.disclosure.case
    budget = goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]
    assert budget["requestsUsed"] == len(done), "each request costs exactly one unit"
    with base.operator.begin() as connection:
        units = connection.execute(
            text("SELECT count(*) FROM control.request_allocations WHERE goal_id=:goal"),
            {"goal": UUID(goal["goalRef"]["goalId"])},
        ).scalar_one()
    assert units == len(done)
    with e.operator.begin() as connection:
        tasks = connection.execute(text("SELECT count(*) FROM control.work_tasks")).scalar_one()
        capacity = (
            connection.execute(text("SELECT pending,running FROM control.work_capacity"))
            .mappings()
            .one()
        )
        jobs = connection.execute(
            text("SELECT count(*),count(DISTINCT task_id) FROM control.worker_jobs")
        ).one()
    assert tasks == len(done)
    assert jobs[0] == jobs[1], "one task has at most one job"
    # An unknown run keeps its place; every other place is free again.
    assert dict(capacity) == {"pending": 0, "running": uncertain}
