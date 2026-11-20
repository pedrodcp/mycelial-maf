"""Inject source loss only around real public provider-acceptance custody calls.

The normal service, database, identities, disclosure, accounting and journal RPCs
run unchanged. These explicitly selected fixture entrypoints neither fabricate
receipts nor mount custody storage/signing keys into a service.
"""

from __future__ import annotations

import json
import time
from typing import Any, Literal

from tools.service_fixture import ServiceFixture

WorkAcceptanceFault = Literal[
    "after_intent",
    "before_terminal",
    "after_terminal",
    "pause_after_intent",
    "pause_before_terminal",
    "without_worker_poll",
]

_SERVICE = """
import json,os,sys,time
from pathlib import Path
from mycelial.services.recovery_journal import JournalClient
mode=sys.argv[1]
sys.argv=['mycelial',*sys.argv[2:]]
def boundary(point,receipt,task):
    print('WORK_ACCEPTANCE_BOUNDARY '+json.dumps({
        'point':point,'transactionId':receipt.transactionId,'taskRef':task.model_dump()
    }),flush=True)
    if point.startswith('pause_'):
        deadline=time.monotonic()+45
        while not Path('/tmp/work-acceptance-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('work_acceptance_fixture_gate_timeout')
            time.sleep(.01)
        return
    os._exit(8)
reserve=JournalClient.reserve_task_acceptance
commit=JournalClient.commit_intent
def observed_reserve(client,request):
    result=reserve(client,request)
    if mode in {'after_intent','pause_after_intent'}:
        boundary(mode,result.intentReceipt,result.acceptance.taskRef)
    return result
def observed_commit(client,receipt,capsule):
    acceptance=capsule.kind in {'task_accepted','approved_task_accepted'}
    if acceptance and mode in {'before_terminal','pause_before_terminal'}:
        boundary(mode,receipt,capsule.taskRef)
    result=commit(client,receipt,capsule)
    if acceptance and mode=='after_terminal':
        boundary(mode,receipt,capsule.taskRef)
    return result
JournalClient.reserve_task_acceptance=observed_reserve
JournalClient.commit_intent=observed_commit
if mode=='without_worker_poll':
    # Qualify WorkStore.poll independently of the optional worker scheduler.
    # This fixture installs no worker handlers and changes no authority guard.
    from mycelial.services.workers import WorkerStore
    def omit_unconfigured_worker_poll(self):
        return None
    WorkerStore.poll=omit_unconfigured_worker_poll
from mycelial.cli import main
raise SystemExit(main())
"""


def acceptance_fault_command(point: WorkAcceptanceFault) -> tuple[list[str], list[str]]:
    """Select only a fixed test entrypoint; callers cannot supply executable code."""
    if point not in {
        "after_intent",
        "before_terminal",
        "after_terminal",
        "pause_after_intent",
        "pause_before_terminal",
        "without_worker_poll",
    }:
        raise ValueError("invalid_work_acceptance_fixture_point")
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        _SERVICE,
        point,
        "serve",
        "--config",
        "/service/service.toml",
    ]


def wait_acceptance_boundary(fixture: ServiceFixture, container: str) -> dict[str, Any]:
    """Observe the actual service's bounded marker, never infer death from a timeout."""
    deadline = time.monotonic() + 20
    while True:
        output = fixture.docker("logs", container)
        markers = [
            line for line in output.splitlines() if line.startswith("WORK_ACCEPTANCE_BOUNDARY ")
        ]
        if markers:
            if len(markers) != 1 or len(markers[0].encode()) > 4096:
                raise RuntimeError("work_acceptance_fixture_marker_invalid")
            value = json.loads(markers[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("work_acceptance_fixture_marker_invalid")
            return value
        if time.monotonic() >= deadline:
            raise RuntimeError("work_acceptance_fixture_boundary_not_observed")
        time.sleep(0.05)


def release_acceptance_boundary(fixture: ServiceFixture, container: str) -> None:
    """Release only the controlled service's own fixed tmpfs gate as its source UID."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/work-acceptance-release').touch(mode=0o600)",
    )
