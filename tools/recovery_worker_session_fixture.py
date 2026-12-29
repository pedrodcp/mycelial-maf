"""Drive real installed supervisor session operations with its own protected credentials."""

from __future__ import annotations

import json
import time
from typing import Any, Literal
from uuid import UUID

from tools.service_fixture import ServiceFixture

WorkerSessionMode = Literal[
    "launch_only",
    "normal",
    "twice",
    "concurrent",
    "pause_before_terminal",
    "before_terminal",
    "after_terminal",
    "checkpoint_created",
    "checkpoint_concurrent",
    "checkpoint_lost_reply",
    "checkpoint_pause_before_terminal",
    "checkpoint_before_terminal",
    "checkpoint_after_terminal",
    "reconcile_stopped",
    "reconcile_lost_reply",
    "reconcile_gapped",
    "reconcile_after_deadline",
    "reconcile_pause_after_intent",
    "reconcile_pause_before_terminal",
    "reconcile_before_terminal",
    "reconcile_after_terminal",
    "return_pending",
    "return_after_deadline",
    "return_conflicting_use",
    "return_pause_after_intent",
    "return_pause_before_terminal",
    "return_before_terminal",
    "return_after_terminal",
    "continuation_chain",
    "continuation_again",
    "continuation_removal",
    "continuation_quarantine",
    "continuation_custody_outage",
    "continuation_before_terminal",
    "continuation_concurrent",
    "continuation_reconcile",
    "continuation_reclaim",
    "finished_job_reclaim",
    "reconciled_job_reclaim",
    "continuation_finish_outage",
    "continuation_gapped",
    "session_interrupt_own",
    "session_interrupt_settle",
    "session_fence_outage",
]

_PRELUDE = """
import json,os,ssl,sys,threading,time
from datetime import UTC,datetime
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import UUID
from pydantic import ValidationError
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.network_client import NetworkClient
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services import recovery as recovery_module
from mycelial.services.recovery import CheckpointProfile,ExecutionRecovery
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceFault,load_settings
from mycelial.services.store import ControlStore
from mycelial.services.work import WorkStore
from mycelial.services.work_contracts import WorkContracts
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import ProcessOutcome
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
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
    peers,authority,fence=coordinator.fence,fence_under_storage=coordinator.fence_under_storage)
workers=WorkerStore(work,WorkerCatalog(settings.worker_catalog))
stopped=threading.Event()
def renew():
    while not stopped.wait(2):
        coordinator.renew()
"""

# The ticket 31 session, return, reconciliation and checkpoint modes.
_SESSION_BODY = """
mode=sys.argv[2]
barrier=threading.Barrier(2,timeout=20)
reserve=JournalClient.reserve_worker_session_replacement
commit=JournalClient.commit_intent
reserve_checkpoint=recovery_module.reserve_checkpoint
checkpoint_reservations=0
checkpoint_reserved=threading.Event()
lost_checkpoint=None
recovered_checkpoint=None
def observed_checkpoint_reserve(proposal):
    global checkpoint_reservations,lost_checkpoint,recovered_checkpoint
    result=reserve_checkpoint(proposal)
    checkpoint_reservations+=1
    if mode=='checkpoint_lost_reply':
        if lost_checkpoint is None:
            lost_checkpoint=result
            # The real independent reservation succeeded; discard only its
            # reply at the installed observer boundary, after closing custody.
            raise ServiceFault('journal_unavailable',503)
        recovered_checkpoint=result
    if mode=='checkpoint_concurrent':
        checkpoint_reserved.set()
        # Close each real custody connection before waiting: the custodian
        # serves one connection at a time. Neither caller may commit SQL yet.
        barrier.wait()
    return result
recovery_module.reserve_checkpoint=observed_checkpoint_reserve
reserve_return=JournalClient.reserve_worker_return
reserve_reconcile=JournalClient.reserve_worker_reconcile_stop
lost_reconcile_receipt=None
recovered_reconcile_receipt=None
def observed_reconcile_reserve(client,request):
    global lost_reconcile_receipt,recovered_reconcile_receipt
    result=reserve_reconcile(client,request)
    receipt=getattr(result,'intentReceipt',result)
    if mode=='reconcile_pause_after_intent':
        return_boundary(receipt,getattr(result,'reconciliation',request.stopping),'intent')
    if mode=='reconcile_lost_reply':
        if lost_reconcile_receipt is None:
            lost_reconcile_receipt=receipt
            # Actual custody already succeeded; lose only this observer's reply.
            raise ServiceFault('journal_unavailable',503)
        recovered_reconcile_receipt=receipt
    return result
JournalClient.reserve_worker_reconcile_stop=observed_reconcile_reserve
return_conflicts=0
def return_boundary(receipt,plan,phase):
    print('WORKER_SESSION_BOUNDARY '+json.dumps({
        'mode':mode,'phase':phase,'transactionId':receipt.transactionId,
        'taskRef':plan.taskRef.model_dump(),'jobId':plan.jobId,
        'sessionId':plan.sessionId,'generation':plan.generation,
        'expiresAt':plan.expiresAt,'taskCompleteBy':plan.taskCompleteBy,
        'taskRevision':getattr(plan,'afterTaskRevision',plan.beforeTaskRevision),
        **({'checkpointId':plan.checkpointId,'createdAt':plan.createdAt,
            'deleteBy':plan.deleteBy,'stateSha256':plan.stateSha256}
            if getattr(plan,'kind',None)=='worker_checkpoint_created' else {}),
    }),flush=True)
    if mode.startswith(('return_pause_','reconcile_pause_','checkpoint_pause_')):
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-session-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_return_fixture_gate_timeout')
            time.sleep(.01)
        return
    os._exit(8)
def observed_return_reserve(client,request):
    global return_conflicts
    result=reserve_return(client,request)
    if mode=='return_pause_after_intent':
        return_boundary(result,request.stopping,'intent')
    if mode=='return_conflicting_use':
        # Both real supervisor calls race the independently retained return,
        # before its source SQL. Their original authority is otherwise valid.
        for competing in (lambda:workers.replace_session(old),
                          lambda:workers.finish(old,observed,'absent')):
            try:
                competing()
            except ServiceFault as error:
                if (error.code,error.status)!=('journal_conflict',409):
                    raise
                return_conflicts+=1
            else:
                raise RuntimeError('worker_return_fixture_competing_use_accepted')
    return result
JournalClient.reserve_worker_return=observed_return_reserve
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
    if cap.kind=='worker_checkpoint_created' and mode in {
        'checkpoint_pause_before_terminal','checkpoint_before_terminal'
    }:
        return_boundary(receipt,cap,'source_commit')
    reconciled=cap.kind=='worker_stop_reconciled'
    if reconciled and mode in {'reconcile_pause_before_terminal','reconcile_before_terminal'}:
        return_boundary(receipt,cap,'source_commit')
    returning=cap.kind=='worker_returned'
    if returning and mode in {'return_pause_before_terminal','return_before_terminal'}:
        return_boundary(receipt,cap,'source_commit')
    replacement=cap.kind=='worker_session_replaced'
    if replacement and mode in {'pause_before_terminal','before_terminal'}:
        boundary(receipt,cap)
    result=commit(client,receipt,cap)
    if cap.kind=='worker_checkpoint_created' and mode=='checkpoint_after_terminal':
        return_boundary(result,cap,'independent_commit')
    if reconciled and mode=='reconcile_after_terminal':
        return_boundary(result,cap,'independent_commit')
    if returning and mode=='return_after_terminal':
        return_boundary(result,cap,'independent_commit')
    if replacement and mode=='after_terminal':
        boundary(receipt,cap)
    return result
JournalClient.reserve_worker_session_replacement=observed_reserve
JournalClient.commit_intent=observed_commit
observed_exit={}
def note_exit(outcome):
    # Fixed codes and one duration only: they say which limit stopped the worker.
    observed_exit.update({'execution':outcome.execution,'reason':outcome.reason,
        'secondsToCompleteBy':round((datetime.fromisoformat(job['completeBy'])
            -datetime.now(UTC)).total_seconds(),1)})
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
    if mode=='launch_only':
        print('WORKER_SESSION_BOUNDARY '+json.dumps({
            'phase':'launch_acknowledged','job':job,
        }),flush=True)
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-session-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_launch_fixture_gate_timeout')
            time.sleep(.01)
        raise SystemExit(0)
    if mode.startswith('checkpoint_'):
        phase='observe_exit'
        observed=workers.runner.run(handler.process,job,value,guard=lambda:workers.guard(old))
        note_exit(observed)
        if observed.execution!='completed' or not observed.worker_instance:
            raise RuntimeError('worker_checkpoint_fixture_exit_not_observed')
        phase='checkpoint'
        recovery=ExecutionRecovery(workers,compatibility_only=True)
        profile=CheckpointProfile(handler.registration['handlerRef'],{
            'type':'object','properties':{'saved':handler.registration['outputSchema']},
            'required':['saved'],'additionalProperties':False,
        })
        state={'saved':observed.output}
        if mode=='checkpoint_concurrent':
            failures=[]
            acknowledged=[]
            with ThreadPoolExecutor(max_workers=2) as executor:
                pending=[executor.submit(recovery.checkpoint,old,state,profile)]
                # Respect the single bounded schema-validation helper. Start the
                # second live call only after the first has reserved custody;
                # both still overlap before either saves the checkpoint.
                if not checkpoint_reserved.wait(20):
                    raise RuntimeError('worker_checkpoint_fixture_first_reservation_missing')
                pending.append(executor.submit(recovery.checkpoint,old,state,profile))
                for attempt in pending:
                    try:
                        acknowledged.append(attempt.result())
                    except ServiceFault as error:
                        failures.append({'errorClass':'ServiceFault','code':error.code,
                            'httpStatus':error.status})
                    except SQLAlchemyError as error:
                        cause=getattr(error,'orig',None)
                        failures.append({'errorClass':type(cause).__name__
                            if cause is not None else type(error).__name__})
                    except Exception as error:
                        failures.append({'errorClass':type(error).__name__})
            if failures:
                print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
                    'status':'concurrent_failed','phase':phase,'failures':failures,
                    'checkpointReservations':checkpoint_reservations,
                }),flush=True)
                raise SystemExit(9)
            if acknowledged[0]!=acknowledged[1]:
                raise RuntimeError('worker_checkpoint_fixture_conflicting_records')
            checkpoint=acknowledged[0]
            if recovery.checkpoint(old,state,profile)!=checkpoint:
                raise RuntimeError('worker_checkpoint_fixture_retry_changed_record')
        else:
            if mode=='checkpoint_lost_reply':
                try:
                    recovery.checkpoint(old,state,profile)
                except ServiceFault as error:
                    if (error.code,error.status)!=('journal_unavailable',503):
                        raise
                else:
                    raise RuntimeError('worker_checkpoint_fixture_reply_not_lost')
            acknowledged=[recovery.checkpoint(old,state,profile)]
            checkpoint=acknowledged[0]
        print('WORKER_SESSION_BOUNDARY '+json.dumps({
            'mode':mode,'phase':'checkpoint_acknowledged','jobId':str(old.job_id),
            'generation':old.generation,'observedExecution':observed.execution,
            'checkpoint':checkpoint,'acknowledgements':len(acknowledged),
            'lostReply':lost_checkpoint is not None,
            'samePlanOnRetry':lost_checkpoint is not None and recovered_checkpoint is not None
                and lost_checkpoint.proposal.plan==recovered_checkpoint.proposal.plan
                and lost_checkpoint.intent==recovered_checkpoint.intent,
            'originalCheckpointId':lost_checkpoint.proposal.plan.checkpointId
                if lost_checkpoint is not None else None,
            'originalCreatedAt':lost_checkpoint.proposal.plan.createdAt
                if lost_checkpoint is not None else None,
            'originalDeleteBy':lost_checkpoint.proposal.plan.deleteBy
                if lost_checkpoint is not None else None,
        }),flush=True)
        deadline=time.monotonic()+45
        while not Path('/tmp/worker-session-release').exists():
            if time.monotonic()>=deadline:
                raise RuntimeError('worker_checkpoint_fixture_gate_timeout')
            time.sleep(.01)
        phase='return_pending'
        workers.return_pending(old,ProcessOutcome('stopped',worker_instance=observed.worker_instance))
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
            'status':'checkpointed','jobId':str(old.job_id),'generation':old.generation,
            'observedExecution':observed.execution,'checkpoint':checkpoint,
        }),flush=True)
        raise SystemExit(0)
    if mode.startswith('reconcile_'):
        phase='observe_exit'
        observed=workers.runner.run(handler.process,job,value,guard=lambda:workers.guard(old))
        note_exit(observed)
        if observed.execution!='completed' or not observed.worker_instance:
            raise RuntimeError('worker_reconcile_fixture_exit_not_observed')
        if mode=='reconcile_gapped':
            # Custody is lost only for the mandatory interruption.
            reserve_session=JournalClient.reserve_session_change
            def unavailable(client,intent):
                raise ServiceFault('journal_unavailable')
            JournalClient.reserve_session_change=unavailable
            workers.interrupted(old.job_id)
            JournalClient.reserve_session_change=reserve_session
            try:
                ExecutionRecovery(workers,compatibility_only=True).reconcile_stopped(
                    old.job_id,ProcessOutcome('stopped',worker_instance=observed.worker_instance))
            except ServiceFault as error:
                refusal=error.code
            else:
                raise RuntimeError('worker_reconcile_fixture_gap_accepted')
            print('WORKER_SESSION_BOUNDARY '+json.dumps({
                'mode':mode,'phase':'gapped','jobId':str(old.job_id),'refusal':refusal}),flush=True)
            deadline=time.monotonic()+45
            while not Path('/tmp/worker-session-release').exists():
                if time.monotonic()>=deadline:
                    raise RuntimeError('worker_reconcile_fixture_gate_timeout')
                time.sleep(.01)
        else:
            workers.interrupted(old.job_id)
        if mode=='reconcile_after_deadline':
            while datetime.now(UTC)<=datetime.fromisoformat(job['completeBy']):
                time.sleep(.05)
        phase='reconcile_stopped'
        recovery=ExecutionRecovery(workers,compatibility_only=True)
        stopping=ProcessOutcome('stopped',worker_instance=observed.worker_instance)
        if mode=='reconcile_lost_reply':
            try:
                recovery.reconcile_stopped(old.job_id,stopping)
            except ServiceFault as error:
                if (error.code,error.status)!=('journal_unavailable',503):
                    raise
            else:
                raise RuntimeError('worker_reconcile_fixture_reply_not_lost')
        recovery.reconcile_stopped(old.job_id,stopping)
        recovery.reconcile_stopped(old.job_id,stopping)
        old_status=None
        try:
            workers.guard(old)
        except ServiceFault as error:
            old_status=error.status
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
            'status':'reconciled','jobId':str(old.job_id),'generation':old.generation,
            'observedExecution':observed.execution,'oldChannelStatus':old_status,
            'lostReply':lost_reconcile_receipt is not None,
            'sameIntentOnRetry':lost_reconcile_receipt is not None and
                lost_reconcile_receipt==recovered_reconcile_receipt,
        }),flush=True)
        raise SystemExit(0)
    if mode.startswith('return_'):
        phase='observe_exit'
        observed=workers.runner.run(handler.process,job,value,guard=lambda:workers.guard(old))
        note_exit(observed)
        if observed.execution!='completed' or not observed.worker_instance:
            raise RuntimeError('worker_return_fixture_exit_not_observed')
        if mode=='return_after_deadline':
            # Wait against the unchanged original deadline; never synthesize a
            # clock, extend a lease, or renew task/session/content permission.
            while datetime.now(UTC)<=datetime.fromisoformat(job['completeBy']):
                time.sleep(.05)
        phase='return_pending'
        # A completed invocation really exited. The installed supervisor keeps
        # only that stopping fact here, discarding business completion/output.
        workers.return_pending(old,ProcessOutcome('stopped',worker_instance=observed.worker_instance))
        old_status=None
        try:
            workers.guard(old)
        except ServiceFault as error:
            old_status=error.status
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
            'status':'returned','jobId':str(old.job_id),'generation':old.generation,
            'observedExecution':observed.execution,'oldChannelStatus':old_status,
            'conflictingCallsRejected':return_conflicts
        }),flush=True)
        raise SystemExit(0)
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
    fencing={}
    if mode=='normal':
        phase='guard_expired_process_lease'
        stopped.set()
        heartbeat.join(timeout=5)
        if heartbeat.is_alive():
            raise RuntimeError('worker_session_fixture_heartbeat_alive')
        # Expire only the process lease. SQL and its signed terminal stay live.
        valid_until=coordinator._valid_until
        coordinator._valid_until=time.monotonic()
        with pools.ordinary.begin() as connection:
            fencing['sqlLeaseLive']=connection.execute(text(
                'SELECT expires_at>clock_timestamp() FROM control.coordinator WHERE singleton'
            )).scalar_one()
        try:
            workers.guard(new)
        except ServiceFault as error:
            fencing['processLeaseDenial']=error.code
        else:
            fencing['processLeaseDenial']=None
        # Test the other clock with the unchanged original process deadline.
        coordinator._valid_until=valid_until
        with pools.ordinary.begin() as connection:
            connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
        fencing['processLeaseLive']=time.monotonic()<valid_until
        try:
            workers.guard(new)
        except ServiceFault as error:
            fencing['sqlLeaseDenial']=error.code
        else:
            fencing['sqlLeaseDenial']=None
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'replaced','jobId':str(new.job_id),'previousGeneration':old.generation,
        'generation':new.generation,'oldRejected':True,'newAuthorized':True,
        'rejectedAttempts':rejected,**fencing
    }),flush=True)
except ServiceFault as error:
    failure={'status':'denied','phase':phase,'code':error.code,'httpStatus':error.status}
    if ((mode.startswith('return_') and phase=='return_pending') or
        (mode.startswith('reconcile_') and phase=='reconcile_stopped')):
        old_status=None
        try:
            workers.guard(old)
        except ServiceFault as denied:
            old_status=denied.status
        failure['oldChannelStatus']=old_status
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps(failure),flush=True)
except SQLAlchemyError as error:
    # Report only a bounded diagnostic category, never SQL parameters/state bytes.
    cause=getattr(error,'orig',None)
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'storage_error','phase':phase,
        'errorClass':type(cause).__name__ if cause is not None else type(error).__name__,
    }),flush=True)
except ValidationError as error:
    # Only fixed validator codes are exposed, never arbitrary messages/inputs.
    allowed={'invalid_control_value','invalid_launch_task_controls',
        'journal_invalid_launch_recovery_facts','journal_invalid_launch_controls',
        'invalid_launch_storage_controls','invalid_launch_controls',
        'journal_invalid_worker_launch_plan','journal_invalid_worker_launch_claim'}
    codes=[]
    for item in error.errors(include_input=False,include_context=False,include_url=False)[:8]:
        message=item.get('msg','').removeprefix('Value error, ')
        codes.append(message if message in allowed else item['type'])
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'driver_error','phase':phase,'errorClass':'ValidationError','validationCodes':codes,
    }),flush=True)
    raise SystemExit(9)
except Exception as error:
    # The installed test driver exposes only a programming-error category.
    # Never format the exception: it can contain private state or SQL parameters.
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'driver_error','phase':phase,'errorClass':type(error).__name__,
        'checkpointReservations':checkpoint_reservations,
        **({'workerExit':observed_exit} if observed_exit else {}),
    }),flush=True)
    raise SystemExit(9)
finally:
    stopped.set()
    workers.close()
    work.close()
    peers.close()
    network.close()
    network_session.close()
    pools.close()
"""

_DRIVER = _PRELUDE + _SESSION_BODY


def session_driver_command(
    task: UUID, mode: WorkerSessionMode = "normal"
) -> tuple[list[str], list[str]]:
    """Select only the fixed installed supervisor driver and a validated UUIDv4 task."""
    from tools.recovery_session_continuation_fixture import (
        CONTINUATION_MODES,
        continuation_driver_source,
    )

    if task.version == 4 and mode in CONTINUATION_MODES:
        # Ticket 47: captured continuations run in the same installed source.
        return ["--entrypoint", "python"], [
            "-I",
            "-c",
            continuation_driver_source(),
            str(task),
            mode,
        ]
    if task.version != 4 or mode not in {
        "launch_only",
        "normal",
        "twice",
        "concurrent",
        "pause_before_terminal",
        "before_terminal",
        "after_terminal",
        "checkpoint_created",
        "checkpoint_concurrent",
        "checkpoint_lost_reply",
        "checkpoint_pause_before_terminal",
        "checkpoint_before_terminal",
        "checkpoint_after_terminal",
        "reconcile_stopped",
        "reconcile_lost_reply",
        "reconcile_gapped",
        "reconcile_after_deadline",
        "reconcile_pause_after_intent",
        "reconcile_pause_before_terminal",
        "reconcile_before_terminal",
        "reconcile_after_terminal",
        "return_pending",
        "return_after_deadline",
        "return_conflicting_use",
        "return_pause_after_intent",
        "return_pause_before_terminal",
        "return_before_terminal",
        "return_after_terminal",
    }:
        raise ValueError("invalid_session_driver_task")
    return ["--entrypoint", "python"], ["-I", "-c", _DRIVER, str(task), mode]


def wait_session_driver(
    fixture: ServiceFixture,
    container: str,
    *,
    ready: bool = False,
    boundary: bool = False,
    seconds: int = 45,
) -> dict[str, Any]:
    """Observe actual SDK output; no session token or verifier is ever returned."""
    deadline = time.monotonic() + seconds
    exited_at: float | None = None
    prefix = (
        "WORKER_SESSION_BOUNDARY "
        if boundary
        else "WORKER_SESSION_DRIVER_READY"
        if ready
        else "WORKER_SESSION_DRIVER_RESULT "
    )
    while True:
        lines = fixture.docker("logs", container).splitlines()
        matches = [line for line in lines if line.startswith(prefix)]
        if matches:
            if len(matches) != 1 or len(matches[0].encode()) > 4096:
                raise RuntimeError("worker_session_fixture_invalid_result")
            if ready:
                return {"ready": True}
            value = json.loads(matches[0].split(" ", 1)[1])
            if not isinstance(value, dict):
                raise RuntimeError("worker_session_fixture_invalid_result")
            return value
        if boundary:
            terminal = [line for line in lines if line.startswith("WORKER_SESSION_DRIVER_RESULT ")]
            if terminal:
                if len(terminal) != 1 or len(terminal[0].encode()) > 4096:
                    raise RuntimeError("worker_session_fixture_invalid_result")
                result = json.loads(terminal[0].split(" ", 1)[1])
                if not isinstance(result, dict):
                    raise RuntimeError("worker_session_fixture_invalid_result")
                safe = {
                    key: result.get(key)
                    for key in (
                        "status",
                        "phase",
                        "code",
                        "httpStatus",
                        "errorClass",
                        "validationCodes",
                        "checkpointReservations",
                        "workerExit",
                        "failures",
                    )
                }
                raise RuntimeError(
                    "worker_session_fixture_ended:" + json.dumps(safe, sort_keys=True)
                )
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", container))
        if not state["Running"]:
            # The source can flush its marker and exit between logs() and
            # inspect(). Give Docker's log reader a bounded final drain before
            # declaring a marker absent; never restart the source here.
            now = time.monotonic()
            exited_at = now if exited_at is None else exited_at
            if now - exited_at >= 1:
                safe_exit = {"exitCode": state.get("ExitCode"), "oomKilled": state.get("OOMKilled")}
                raise RuntimeError("worker_session_fixture_result_missing:" + json.dumps(safe_exit))
        elif time.monotonic() >= deadline:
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
