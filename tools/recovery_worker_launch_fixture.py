"""Interrupt real first-launch custody calls without fabricating jobs or receipts."""

from __future__ import annotations

import json
import time
from typing import Any, Literal

from tools.service_fixture import ServiceFixture

WorkerLaunchFault = Literal[
    "pause_after_intent", "pause_before_terminal", "before_terminal", "after_terminal"
]

_SERVICE = """
import json,os,sys,time
from pathlib import Path
from mycelial.services.recovery_journal import JournalClient
mode=sys.argv[1]
sys.argv=['mycelial',*sys.argv[2:]]
def boundary(receipt,plan):
    print('WORKER_LAUNCH_BOUNDARY '+json.dumps({
        'point':mode,'transactionId':receipt.transactionId,
        'taskRef':plan.taskRef.model_dump(),'jobId':plan.jobId,'sessionId':plan.sessionId
    }),flush=True)
    if mode.startswith('pause_'):
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-launch-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_launch_fixture_gate_timeout')
            time.sleep(.01)
        return
    os._exit(8)
reserve=JournalClient.reserve_worker_launch
commit=JournalClient.commit_intent
def observed_reserve(client,request):
    result=reserve(client,request)
    if mode=='pause_after_intent':
        boundary(result.intentReceipt,result.launch)
    return result
def observed_commit(client,receipt,capsule):
    launch=capsule.kind=='worker_launch_claimed'
    if launch and mode in {'pause_before_terminal','before_terminal'}:
        boundary(receipt,capsule)
    result=commit(client,receipt,capsule)
    if launch and mode=='after_terminal':
        boundary(receipt,capsule)
    return result
JournalClient.reserve_worker_launch=observed_reserve
JournalClient.commit_intent=observed_commit
from mycelial.cli import main
raise SystemExit(main())
"""


def launch_fault_command(point: WorkerLaunchFault) -> tuple[list[str], list[str]]:
    """Allow only finite test entrypoints and the source's existing protected mounts."""
    if point not in {
        "pause_after_intent",
        "pause_before_terminal",
        "before_terminal",
        "after_terminal",
    }:
        raise ValueError("invalid_worker_launch_fixture_point")
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        _SERVICE,
        point,
        "serve",
        "--config",
        "/service/service.toml",
    ]


def wait_launch_boundary(fixture: ServiceFixture, container: str) -> dict[str, Any]:
    """Observe only a real completed SDK boundary from the source's bounded marker."""
    deadline = time.monotonic() + 20
    while True:
        markers = [
            line
            for line in fixture.docker("logs", container).splitlines()
            if line.startswith("WORKER_LAUNCH_BOUNDARY ")
        ]
        if markers:
            if len(markers) != 1 or len(markers[0].encode()) > 4096:
                raise RuntimeError("worker_launch_fixture_marker_invalid")
            value = json.loads(markers[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("worker_launch_fixture_marker_invalid")
            return value
        if time.monotonic() >= deadline:
            raise RuntimeError("worker_launch_fixture_boundary_not_observed")
        time.sleep(0.05)


def release_launch_boundary(fixture: ServiceFixture, container: str) -> None:
    """Release only the source's fixed tmpfs gate as its own restricted service UID."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/worker-launch-release').touch(mode=0o600)",
    )
