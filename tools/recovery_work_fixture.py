"""Inject faults at real work and allocation custody calls.

The normal service, database, identities, disclosure, accounting and journal RPCs
run unchanged. These explicitly selected fixture entrypoints neither fabricate
receipts nor mount custody storage/signing keys into a service.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any, Literal

from tools.service_fixture import ServiceFixture

WorkAcceptanceFault = Literal[
    "after_intent",
    "before_terminal",
    "after_terminal",
    "pause_after_intent",
    "pause_before_terminal",
    "block_capacity_admission_terminal",
    "block_capacity_release_terminal",
    "block_inherited_allocation_terminal",
    "observe_allocation_reconciliation",
    "without_worker_poll",
    "block_child_terminals",
    "lose_stop_replies",
]

_SERVICE = """
import json,os,sys,time
from pathlib import Path
from mycelial.services.recovery_journal import (
    JournalClient, RecoverableAllocationIssuePlan, RecoverableAllocationIssuedCapsule,
)
from mycelial.services.settings import ServiceFault
mode=sys.argv[1]
sys.argv=['mycelial',*sys.argv[2:]]
capacity_operation={
    'block_capacity_admission_terminal':'work_reservation_admitted',
    'block_capacity_release_terminal':'work_reservation_released',
}.get(mode)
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
def observed_accounting_reserve(client,request):
    result=reserve_accounting(client,request)
    if (request.plan.operation==capacity_operation
            and not Path('/tmp/work-capacity-sql-allowed').exists()):
        try:
            Path('/tmp/work-capacity-intent-observed').touch(mode=0o600,exist_ok=False)
        except FileExistsError:
            pass
        else:
            print('WORK_CAPACITY_INTENT '+json.dumps({
                'transactionId':result.transactionId, 'requestId':request.plan.before.requestId,
            }),flush=True)
        raise ServiceFault('journal_unavailable')
    return result
def observed_allocation_reserve(client,request):
    result=reserve_allocation(client,request)
    plan=result.allocationPlan
    if (isinstance(plan,RecoverableAllocationIssuePlan)
            and plan.replayFacts.parent is not None
            and not Path('/tmp/work-inherited-allocation-sql-allowed').exists()):
        raise ServiceFault('journal_unavailable')
    return result
def observed_commit(client,receipt,capsule):
    # Hold one selected child operation's terminal while its gate file exists.
    if (mode=='block_child_terminals' and capsule.kind=='child_changed'
            and Path('/tmp/child-block-'+capsule.plan.operation).exists()):
        raise ServiceFault('journal_unavailable')
    if (mode=='block_inherited_allocation_terminal'
            and isinstance(capsule,RecoverableAllocationIssuedCapsule)
            and capsule.replayFacts.parent is not None):
        raise ServiceFault('journal_unavailable')
    if (capacity_operation is not None and capsule.kind=='accounting_changed'
            and capsule.plan.operation==capacity_operation
            and not Path('/tmp/work-acceptance-release').exists()):
        try:
            Path('/tmp/work-capacity-observed').touch(mode=0o600,exist_ok=False)
        except FileExistsError:
            pass
        else:
            print('WORK_CAPACITY_BOUNDARY '+json.dumps({
                'transactionId':receipt.transactionId, 'requestId':capsule.after.requestId,
            }),flush=True)
        raise ServiceFault('journal_unavailable')
    acceptance=capsule.kind in {'task_accepted','approved_task_accepted'}
    if acceptance and mode in {'before_terminal','pause_before_terminal'}:
        boundary(mode,receipt,capsule.taskRef)
    result=commit(client,receipt,capsule)
    if acceptance and mode=='after_terminal':
        boundary(mode,receipt,capsule.taskRef)
    return result
JournalClient.reserve_task_acceptance=observed_reserve
if capacity_operation is not None:
    reserve_accounting=JournalClient.reserve_accounting_change
    JournalClient.reserve_accounting_change=observed_accounting_reserve
if mode=='block_inherited_allocation_terminal':
    reserve_allocation=JournalClient.reserve_allocation_plan
    JournalClient.reserve_allocation_plan=observed_allocation_reserve
JournalClient.commit_intent=observed_commit
if mode=='block_capacity_admission_terminal':
    from threading import Lock
    from mycelial.services.work import WorkStore
    # Hold asynchronous request acceptance. The poll still handles publication
    # and the peer API still enforces the original request and capacity guards.
    def hold_provider_acceptance(store,sender,request):
        return None
    WorkStore.process=hold_provider_acceptance
    capacity_receive=WorkStore.receive
    capacity_fault_lock=Lock()
    capacity_faults=0
    def observed_receive(store,identity,content,receipt):
        global capacity_faults
        try:
            return capacity_receive(store,identity,content,receipt)
        except ServiceFault as error:
            if Path('/tmp/work-acceptance-release').exists():
                with capacity_fault_lock:
                    if capacity_faults<8:
                        capacity_faults+=1
                        known={
                            'authority_expired','authority_stale','authority_unavailable',
                            'content_expired','coordinator_fenced','disclosure_binding_changed',
                            'journal_capacity_exceeded','journal_capacity_plan_stale',
                            'journal_capture_pending','journal_conflict','journal_identity_mismatch',
                            'journal_invalid_request','journal_profile_required','journal_unavailable',
                            'retention_unavailable','storage_pressure','storage_unavailable',
                            'temporarily_unavailable','untrustworthy_clock',
                        }
                        code=error.code if error.code in known else 'other_service_fault'
                        print('WORK_CAPACITY_REFUSAL '+code,flush=True)
            raise
    WorkStore.receive=observed_receive
if mode=='observe_allocation_reconciliation':
    from threading import Lock
    from mycelial.services.allocations import AllocationStore
    allocation_reconcile=AllocationStore.reconcile
    reconciliation_fault_lock=Lock()
    reconciliation_faults=0
    def observed_reconcile(store,identity,allocation):
        global reconciliation_faults
        try:
            return allocation_reconcile(store,identity,allocation)
        except ServiceFault as error:
            if error.status==503:
                with reconciliation_fault_lock:
                    if reconciliation_faults<8:
                        reconciliation_faults+=1
                        known={
                            'allocation_authority_unavailable','authority_unavailable',
                            'journal_capture_pending','journal_profile_required',
                            'journal_unavailable','stale_membership_authority',
                            'storage_unavailable','temporarily_unavailable','untrustworthy_clock',
                        }
                        code=error.code if error.code in known else 'other_service_fault'
                        print('WORK_ALLOCATION_RECONCILIATION_REFUSAL '+code,flush=True)
            raise
    AllocationStore.reconcile=observed_reconcile
if mode=='without_worker_poll':
    # Qualify WorkStore.poll independently of the optional worker scheduler.
    # This fixture installs no worker handlers and changes no authority guard.
    from mycelial.services.workers import WorkerStore
    def omit_unconfigured_worker_poll(self):
        return None
    WorkerStore.poll=omit_unconfigured_worker_poll
if mode=='lose_stop_replies':
    # The stop message leaves and the other agent answers, but this agent does not
    # get the answer until the gate file exists. The marker names only the message.
    from mycelial.services.work_client import WorkClient
    deliver=WorkClient.deliver
    def lossy_deliver(client,message,*,disclosure_receipt=None):
        receipt=deliver(client,message,disclosure_receipt=disclosure_receipt)
        if message['kind'] in {'work.withdraw','task.cancel'}:
            lost=not Path('/tmp/stop-replies-allowed').exists()
            print('WORK_STOP_ANSWERED '+json.dumps({'kind':message['kind'],
                'messageId':message['messageId'],'receiptId':receipt['receiptId'],
                'lost':lost}),flush=True)
            if lost:
                raise ServiceFault('temporarily_unavailable')
        return receipt
    WorkClient.deliver=lossy_deliver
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
        "block_capacity_admission_terminal",
        "block_capacity_release_terminal",
        "block_inherited_allocation_terminal",
        "observe_allocation_reconciliation",
        "without_worker_poll",
        "block_child_terminals",
        "lose_stop_replies",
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
    deadline = time.monotonic() + 40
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


def allow_capacity_sql(fixture: ServiceFixture, container: str) -> None:
    """Resume only SQL after the first independently durable accounting intent."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/work-capacity-sql-allowed').touch(mode=0o600)",
    )


def allow_inherited_allocation_sql(fixture: ServiceFixture, container: str) -> None:
    """Resume the exact inherited allocation SQL while its terminal stays blocked."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; "
        "Path('/tmp/work-inherited-allocation-sql-allowed').touch(mode=0o600)",
    )


def capacity_refusals(fixture: ServiceFixture, container: str) -> tuple[str, ...]:
    """Read only fixed safe refusal categories from the installed capacity fixture."""
    return _refusals(fixture, container, "WORK_CAPACITY_REFUSAL ")


def allocation_reconciliation_refusals(fixture: ServiceFixture, container: str) -> tuple[str, ...]:
    """Read only fixed safe refusal categories from the installed reconcile fixture."""
    return _refusals(fixture, container, "WORK_ALLOCATION_RECONCILIATION_REFUSAL ")


def _refusals(fixture: ServiceFixture, container: str, prefix: str) -> tuple[str, ...]:
    codes = tuple(
        line.removeprefix(prefix)
        for line in fixture.docker("logs", container).splitlines()
        if line.startswith(prefix)
    )
    if len(codes) > 8 or any(
        len(code) > 64 or not code.isascii() or not code.replace("_", "").isalpha()
        for code in codes
    ):
        raise RuntimeError("work_fixture_refusals_invalid")
    return codes


def wait_capacity_boundary(
    fixture: ServiceFixture, container: str, *, intent: bool = False
) -> dict[str, Any]:
    """Read the pending real capacity transition from an authenticated source fixture."""
    deadline = time.monotonic() + 20
    prefix = "WORK_CAPACITY_INTENT " if intent else "WORK_CAPACITY_BOUNDARY "
    while time.monotonic() < deadline:
        markers = [
            line
            for line in fixture.docker("logs", container).splitlines()
            if line.startswith(prefix)
        ]
        if markers:
            if len(markers) > 8 or len(set(markers)) != 1 or len(markers[0].encode()) > 4096:
                raise RuntimeError("work_capacity_fixture_marker_invalid")
            value = json.loads(markers[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("work_capacity_fixture_marker_invalid")
            return value
        time.sleep(0.05)
    raise RuntimeError("work_capacity_fixture_boundary_not_observed")


@dataclass(frozen=True)
class AnsweredStop:
    """One stop message that the other agent recorded and answered."""

    kind: str
    message_id: str
    receipt_id: str
    lost: bool


def answered_stops(fixture: ServiceFixture, container: str) -> list[AnsweredStop]:
    """List each stop message of a ``lose_stop_replies`` service, in the order of its answers."""
    prefix = "WORK_STOP_ANSWERED "
    return [
        AnsweredStop(item["kind"], item["messageId"], item["receiptId"], item["lost"])
        for item in (
            json.loads(line.removeprefix(prefix))
            for line in fixture.docker("logs", container).splitlines()
            if line.startswith(prefix)
        )
    ]


def allow_stop_replies(fixture: ServiceFixture, container: str) -> None:
    """Let the ``lose_stop_replies`` service get each later answer."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/stop-replies-allowed').touch(mode=0o600)",
    )


BLOCKABLE_CHILD_OPERATIONS = frozenset({"child_stop_intent", "child_observed"})


def set_child_block(fixture: ServiceFixture, container: str, operation: str, blocked: bool) -> None:
    """Hold or release one child operation's terminal in the ``block_child_terminals`` service.

    The gate is a fixed file in the controlled service's own tmpfs. Holding a
    terminal only keeps the change pending; the owning SQL and every guard run
    unchanged.
    """
    if operation not in BLOCKABLE_CHILD_OPERATIONS:
        raise ValueError("invalid_child_block_operation")
    action = "touch(mode=0o600,exist_ok=True)" if blocked else "unlink(missing_ok=True)"
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        f"from pathlib import Path; Path('/tmp/child-block-{operation}').{action}",
    )
