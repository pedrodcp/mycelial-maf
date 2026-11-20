"""Interrupt real worker-stop custody calls without fabricating jobs or receipts."""

from __future__ import annotations

import json
import time
from typing import Any, Literal

from tools.service_fixture import ServiceFixture

WorkerStopFault = Literal[
    "pause_before_terminal", "before_terminal", "after_terminal", "pause_before_result_intent"
]

_SERVICE = """
import json,os,sys,time
from pathlib import Path
from mycelial.services.recovery_journal import JournalClient
mode=sys.argv[1]
sys.argv=['mycelial',*sys.argv[2:]]
def boundary(receipt,plan):
    print('WORKER_STOP_BOUNDARY '+json.dumps({
        'point':mode,'transactionId':receipt.transactionId,
        'taskRef':plan.taskRef.model_dump(),'jobId':plan.jobId,'sessionId':plan.sessionId,
        'taskRevision':plan.afterTaskRevision
    }),flush=True)
    if mode.startswith('pause_'):
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-stop-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_stop_fixture_gate_timeout')
            time.sleep(.01)
        return
    os._exit(8)
commit=JournalClient.commit_intent
def observed_commit(client,receipt,capsule):
    stopping=capsule.kind=='worker_stopped'
    if stopping and mode in {'pause_before_terminal','before_terminal'}:
        boundary(receipt,capsule)
    result=commit(client,receipt,capsule)
    if stopping and mode=='after_terminal':
        boundary(receipt,capsule)
    return result
JournalClient.commit_intent=observed_commit
reserve_result=JournalClient.reserve_first_bound
def observed_result(client,request):
    if (mode=='pause_before_result_intent'
            and request.boundPlan.recordRef.recordKind=='worker_result'):
        print('WORKER_STOP_BOUNDARY '+json.dumps({'point':mode,
              'taskId':request.boundPlan.recordRef.recordId}),flush=True)
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-stop-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_stop_fixture_gate_timeout')
            time.sleep(.01)
    return reserve_result(client,request)
JournalClient.reserve_first_bound=observed_result
from mycelial.cli import main
raise SystemExit(main())
"""


def stop_fault_command(point: WorkerStopFault) -> tuple[list[str], list[str]]:
    """Allow only finite test entrypoints and the source's existing protected mounts."""
    if point not in {
        "pause_before_terminal",
        "before_terminal",
        "after_terminal",
        "pause_before_result_intent",
    }:
        raise ValueError("invalid_worker_stop_fixture_point")
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        _SERVICE,
        point,
        "serve",
        "--config",
        "/service/service.toml",
    ]


def wait_stop_boundary(fixture: ServiceFixture, container: str) -> dict[str, Any]:
    """Observe only a real completed SDK boundary from the source's bounded marker."""
    deadline = time.monotonic() + 20
    while True:
        markers = [
            line
            for line in fixture.docker("logs", container).splitlines()
            if line.startswith("WORKER_STOP_BOUNDARY ")
        ]
        if markers:
            # finish() and poll() may concurrently publish the same immutable
            # stop. Each real call must carry identical evidence; conflicting or
            # unbounded markers still fail the tracer.
            if len(markers) > 8 or len(set(markers)) != 1 or len(markers[0].encode()) > 4096:
                raise RuntimeError("worker_stop_fixture_marker_invalid")
            value = json.loads(markers[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("worker_stop_fixture_marker_invalid")
            return value
        if time.monotonic() >= deadline:
            raise RuntimeError("worker_stop_fixture_boundary_not_observed")
        time.sleep(0.05)


def release_stop_boundary(fixture: ServiceFixture, container: str) -> None:
    """Release only the source's fixed tmpfs gate as its own restricted service UID."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/worker-stop-release').touch(mode=0o600)",
    )
