"""Drive real installed supervisor session operations with its own protected credentials."""

from __future__ import annotations

import json
import time
from typing import Any, Literal
from uuid import UUID

from tools.service_fixture import ServiceFixture

WorkerSessionMode = Literal[
    "normal", "twice", "concurrent", "pause_before_terminal", "before_terminal", "after_terminal"
]

_DRIVER = """
import json,os,ssl,sys,threading,time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import UUID
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.network_client import NetworkClient
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceFault,load_settings
from mycelial.services.store import ControlStore
from mycelial.services.work import WorkStore
from mycelial.services.work_contracts import WorkContracts
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.workers import WorkerStore
settings=load_settings(Path('/service/service.toml'))
print('WORKER_SESSION_DRIVER_READY',flush=True)
pools=DatabasePools(settings.database,'agent')
store=ControlStore(pools,settings)
peers=PeerAuthorityClients(store)
profile=load_agent_profile(Path(settings.network_agent_profile))
tls=ssl.create_default_context(cafile=settings.network_ca_file)
network_session=profile.token_client(tls)
network=NetworkClient(settings.network_origin,UUID(settings.network_id),network_session,tls=tls)
authority=LiveAuthority(AuthorityStore(store),network,
    issuer=settings.network_issuer,principal=profile.principal_id)
coordinator=DeliveryCoordinator(DeliveryStore(store),authority=authority)
work=WorkStore(store,WorkContracts(settings.instance_id,settings.work_contract_profile),
    DisclosureInbox(store,peers.clients,authority,outgoing_guard=peers.assert_current),
    peers,authority,fence=coordinator.fence)
workers=WorkerStore(work,WorkerCatalog(settings.worker_catalog))
stopped=threading.Event()
def renew():
    while not stopped.wait(2):
        coordinator.renew()
mode=sys.argv[2]
barrier=threading.Barrier(2,timeout=20)
reserve=JournalClient.reserve_worker_session_replacement
commit=JournalClient.commit_intent
def observed_reserve(client,request):
    result=reserve(client,request)
    if mode=='concurrent':
        barrier.wait()
    return result
def boundary(receipt,cap):
    try:
        workers.guard(old)
        raise RuntimeError('worker_session_fixture_old_token_authorized')
    except ServiceFault as error:
        if (error.code,error.status)!=('job_authority_unavailable',403):
            raise
    print('WORKER_SESSION_BOUNDARY '+json.dumps({
        'mode':mode,'transactionId':receipt.transactionId,'jobId':cap.jobId,
        'nextSessionId':cap.nextSessionId,'beforeGeneration':cap.beforeGeneration,
        'afterGeneration':cap.afterGeneration,'oldRejected':True,
    }),flush=True)
    if mode=='pause_before_terminal':
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-session-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_session_fixture_gate_timeout')
            time.sleep(.01)
        return
    os._exit(8)
def observed_commit(client,receipt,cap):
    replacement=cap.kind=='worker_session_replaced'
    if replacement and mode in {'pause_before_terminal','before_terminal'}:
        boundary(receipt,cap)
    result=commit(client,receipt,cap)
    if replacement and mode=='after_terminal':
        boundary(receipt,cap)
    return result
JournalClient.reserve_worker_session_replacement=observed_reserve
JournalClient.commit_intent=observed_commit
phase='acquire'
try:
    deadline=time.monotonic()+15
    while not coordinator.acquire():
        if time.monotonic()>=deadline:
            raise RuntimeError('worker_session_fixture_acquire_timeout')
        time.sleep(.1)
    heartbeat=threading.Thread(target=renew,daemon=True)
    heartbeat.start()
    phase='prepare'
    old,handler,job,value=workers.prepare(UUID(sys.argv[1]))
    phase='replace'
    rejected=0
    if mode=='concurrent':
        successes=[]
        with ThreadPoolExecutor(max_workers=2) as executor:
            attempts=[executor.submit(workers.replace_session,old) for _ in range(2)]
            for attempt in attempts:
                try:
                    successes.append(attempt.result())
                except ServiceFault as error:
                    if (error.code,error.status) not in {
                        ('job_authority_unavailable',403),('worker_session_plan_stale',409)
                    }:
                        raise
                    rejected+=1
        if len(successes)!=1 or rejected!=1:
            raise RuntimeError('worker_session_fixture_concurrent_winners')
        new=successes[0]
    else:
        new=workers.replace_session(old)
    if mode=='twice':
        intermediate=new
        new=workers.replace_session(intermediate)
        try:
            workers.guard(intermediate)
            raise RuntimeError('worker_session_fixture_intermediate_authorized')
        except ServiceFault as error:
            if (error.code,error.status)!=('job_authority_unavailable',403):
                raise
    phase='guard_old'
    try:
        workers.guard(old)
        raise RuntimeError('worker_session_fixture_old_token_authorized')
    except ServiceFault as error:
        if (error.code,error.status)!=('job_authority_unavailable',403):
            raise
    phase='guard_new'
    workers.guard(new)
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'replaced','jobId':str(new.job_id),'previousGeneration':old.generation,
        'generation':new.generation,'oldRejected':True,'newAuthorized':True,
        'rejectedAttempts':rejected
    }),flush=True)
except ServiceFault as error:
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'denied','phase':phase,'code':error.code,'httpStatus':error.status
    }),flush=True)
finally:
    stopped.set()
    workers.close()
    work.close()
    peers.close()
    network.close()
    network_session.close()
    pools.close()
"""


def session_driver_command(
    task: UUID, mode: WorkerSessionMode = "normal"
) -> tuple[list[str], list[str]]:
    """Select only the fixed installed supervisor driver and a validated UUIDv4 task."""
    if task.version != 4 or mode not in {
        "normal",
        "twice",
        "concurrent",
        "pause_before_terminal",
        "before_terminal",
        "after_terminal",
    }:
        raise ValueError("invalid_session_driver_task")
    return ["--entrypoint", "python"], ["-I", "-c", _DRIVER, str(task), mode]


def wait_session_driver(
    fixture: ServiceFixture, container: str, *, ready: bool = False, boundary: bool = False
) -> dict[str, Any]:
    """Observe actual SDK output; no session token or verifier is ever returned."""
    deadline = time.monotonic() + 45
    prefix = (
        "WORKER_SESSION_BOUNDARY "
        if boundary
        else "WORKER_SESSION_DRIVER_READY"
        if ready
        else "WORKER_SESSION_DRIVER_RESULT "
    )
    while True:
        matches = [
            line
            for line in fixture.docker("logs", container).splitlines()
            if line.startswith(prefix)
        ]
        if matches:
            if len(matches) != 1 or len(matches[0].encode()) > 4096:
                raise RuntimeError("worker_session_fixture_invalid_result")
            if ready:
                return {"ready": True}
            value = json.loads(matches[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("worker_session_fixture_invalid_result")
            return value
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", container))
        if not state["Running"] or time.monotonic() >= deadline:
            raise RuntimeError("worker_session_fixture_result_missing")
        time.sleep(0.05)


def release_session_boundary(fixture: ServiceFixture, container: str) -> None:
    """Release only the driver's own fixed tmpfs gate as its registered source UID."""
    fixture.docker(
        "exec",
        "--user",
        "10001:10001",
        container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path; Path('/tmp/worker-session-release').touch(mode=0o600)",
    )
