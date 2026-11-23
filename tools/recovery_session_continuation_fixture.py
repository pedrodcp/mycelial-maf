"""Drive captured checkpoint continuations inside the installed source (ticket 47 K1/W1-W4).

Captured continuations need the producer custody profile and the custody
socket. Only the service container's registered source UID has them, so the
host-side ``worker_harness`` can't drive these rows. This driver reuses the
ticket 31 supervisor prelude (``recovery_worker_session_fixture._PRELUDE``) in
that container. It prints one bounded ``WORKER_SESSION_DRIVER_RESULT`` line
and at most one ``WORKER_SESSION_BOUNDARY`` line. Those lines hold typed IDs,
generations, clocks, booleans and fixed fault codes only, never tokens,
verifiers, state bytes or SQL parameters.

Modes:

- ``continuation_chain``: K1, W1, W2 and W3 on one continued job.
- ``continuation_again``: K1, W2, W4, then a second K1 from the W2 checkpoint.
- ``continuation_removal``: K4 for consumed and unconsumed W2 checkpoints. It
  gates after the checkpoints are saved, so the host can shorten retention.
- ``continuation_custody_outage``: it gates before K1. The host arms the
  custodian to exit on the first session-change reservation. The driver then
  retries the same continuation until custody returns.
- ``continuation_before_terminal``: K1 commits, then the source exits before
  the K1 terminal is published and before the channel is returned.
- ``continuation_concurrent``: two continuations of one checkpoint race.
"""

from __future__ import annotations

from typing import Literal

ContinuationMode = Literal[
    "continuation_chain",
    "continuation_again",
    "continuation_removal",
    "continuation_custody_outage",
    "continuation_before_terminal",
    "continuation_concurrent",
]

CONTINUATION_MODES: frozenset[str] = frozenset(
    {
        "continuation_chain",
        "continuation_again",
        "continuation_removal",
        "continuation_custody_outage",
        "continuation_before_terminal",
        "continuation_concurrent",
    }
)

_CONTINUATION_BODY = """
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.recovery_continued_jobs import continuation_identities
from mycelial.services.recovery_session_changes import SessionCapture
from mycelial.services.recovery_worker_checkpoint import (
    checkpoint_removals_pending,publish_checkpoint_removals,
)
mode=sys.argv[2]
task_id=UUID(sys.argv[1])
SCHEMA={'type':'object','properties':{'next':{'type':'integer','minimum':1}},
    'required':['next'],'additionalProperties':False}
result={'status':'continued','mode':mode}
phase='acquire'
def refusal(call):
    # Only the fixed fault code and status of a refused call are reported.
    try:
        call()
    except ServiceFault as error:
        return [error.code,error.status]
    return None
def gate(facts):
    print('WORKER_SESSION_BOUNDARY '+json.dumps({'mode':mode,**facts}),flush=True)
    deadline=time.monotonic()+45
    while not Path('/tmp/worker-session-release').exists():
        if time.monotonic()>=deadline:
            raise RuntimeError('continuation_fixture_gate_timeout')
        time.sleep(.01)
def owning_facts(checkpoint):
    # The owning rows a refused continuation must leave unchanged.
    with pools.ordinary.begin() as connection:
        row=connection.execute(text(
            "SELECT j.job_id::text AS job_id,j.job->>'state' AS job_state,j.session_active,"
            "(SELECT consumed FROM control.worker_checkpoints WHERE checkpoint_id=:checkpoint) "
            "AS consumed,(SELECT count(*) FROM control.worker_history WHERE task_id=:task) "
            "AS archived,(SELECT count(*) FROM control.recovery_session_changes "
            "WHERE change_id=:key) AS relays,(SELECT count(*) FROM control.recovery_session_gaps) "
            "AS gaps,(SELECT json_build_array(pending,running,return_reserved) "
            "FROM control.work_capacity) AS capacity "
            "FROM control.worker_jobs j WHERE j.task_id=:task"
        ),{'task':task_id,'checkpoint':checkpoint,
           'key':continuation_identities(checkpoint).key}).mappings().one()
        return {key:row[key] for key in row.keys()}
def run_job(session,job,value):
    # Dispatch the real installed worker and keep only its stopping fact.
    observed=workers.runner.run(handler.process,job,value,guard=lambda:workers.guard(session))
    if observed.execution!='completed' or not observed.worker_instance:
        raise RuntimeError('continuation_fixture_exit_not_observed')
    return ProcessOutcome('stopped',worker_instance=observed.worker_instance)
def identities(checkpoint):
    derived=continuation_identities(checkpoint)
    return {'key':str(derived.key),'jobId':str(derived.job),'sessionId':str(derived.session)}
try:
    deadline=time.monotonic()+15
    while not coordinator.acquire():
        if time.monotonic()>=deadline:
            raise RuntimeError('continuation_fixture_acquire_timeout')
        time.sleep(.1)
    heartbeat=threading.Thread(target=renew,daemon=True)
    heartbeat.start()
    with pools.ordinary.begin() as connection:
        owner_id=connection.execute(text(
            "SELECT principal_id FROM control.principals WHERE kind='owner_service' AND enabled"
        )).scalar_one()
    identity=AuthenticatedIdentity(owner_id,UUID(settings.instance_id),'harness','fresh')
    recovery=ExecutionRecovery(workers,compatibility_only=True)
    phase='prepare'
    old,handler,job,value=workers.prepare(task_id)
    profile=CheckpointProfile(handler.registration['handlerRef'],SCHEMA)
    phase='checkpoint'
    first=UUID(recovery.checkpoint(old,{'next':2},profile)['checkpointId'])
    # K2: no continuation before the first job's published stop.
    result['earlyContinue']=refusal(lambda:recovery.continue_checkpoint(task_id,first,profile))
    phase='observe_exit'
    stopping=run_job(old,job,value)
    phase='return_pending'
    workers.return_pending(old,stopping)
    result.update(firstCheckpointId=str(first),firstJobId=job['jobId'],
        attemptId=job['attemptId'],firstCompleteBy=job['completeBy'],
        derived=identities(first))
    if mode=='continuation_chain':
        phase='continue'
        continued,_,continued_job,continued_value=recovery.continue_checkpoint(
            task_id,first,profile)
        result.update(continuedJobId=continued_job['jobId'],
            continuedAttemptId=continued_job['attemptId'],
            continuedGeneration=continued_job['generation'],
            continuedCompleteBy=continued_job['completeBy'],
            continuedValueMatches=continued_value=={'input':value,'checkpoint':{'next':2}})
        # A consumed checkpoint is never continued twice; the old channel stays dead.
        result['consumedContinue']=refusal(
            lambda:recovery.continue_checkpoint(task_id,first,profile))
        result['oldGuard']=refusal(lambda:workers.guard(old))
        phase='replace'
        replaced=workers.replace_session(continued)
        result['replacedGeneration']=replaced.generation
        result['continuedGuard']=refusal(lambda:workers.guard(continued))
        phase='checkpoint_continued'
        saved=recovery.checkpoint(replaced,{'next':3},profile)
        result['savedCheckpointId']=saved['checkpointId']
        result['savedRetryEqual']=recovery.checkpoint(replaced,{'next':3},profile)==saved
        phase='run_prepared'
        # run_prepared stores the job it is given. After W1 the current job is
        # the replaced generation, so dispatch the stored row, never the stale
        # generation-2 dictionary that continue_checkpoint returned.
        with pools.ordinary.begin() as connection:
            current_job=connection.execute(text(
                'SELECT job FROM control.worker_jobs WHERE job_id=:id'
            ),{'id':replaced.job_id}).scalar_one()
        result['currentGeneration']=current_job['generation']
        workers.run_prepared(replaced,handler,current_job,continued_value)
        result['lifecycle']=workers.owner_read(identity,task_id)['lifecycle']
        result['recoveryMode']=recovery.read(identity,task_id)['mode']
    elif mode in {'continuation_again','continuation_removal'}:
        phase='continue'
        second_session,_,second_job,second_value=recovery.continue_checkpoint(
            task_id,first,profile)
        phase='checkpoint_continued'
        second=UUID(recovery.checkpoint(second_session,{'next':3},profile)['checkpointId'])
        # K2: a continued job's checkpoint needs that job's own published stop.
        result['earlySecondContinue']=refusal(
            lambda:recovery.continue_checkpoint(task_id,second,profile))
        phase='observe_continued_exit'
        second_stopping=run_job(second_session,second_job,second_value)
        phase='return_continued'
        workers.return_pending(second_session,second_stopping)
        phase='continue_again'
        third_session,third_handler,third_job,third_value=recovery.continue_checkpoint(
            task_id,second,profile)
        result.update(secondCheckpointId=str(second),secondJobId=second_job['jobId'],
            secondAttemptId=second_job['attemptId'],secondGeneration=second_job['generation'],
            thirdJobId=third_job['jobId'],thirdAttemptId=third_job['attemptId'],
            thirdGeneration=third_job['generation'])
        if mode=='continuation_again':
            phase='run_prepared'
            workers.run_prepared(third_session,third_handler,third_job,third_value)
            result['lifecycle']=workers.owner_read(identity,task_id)['lifecycle']
        else:
            phase='checkpoint_kept'
            kept=UUID(recovery.checkpoint(third_session,{'next':4},profile)['checkpointId'])
            # Stop the third job too, so only retention can refuse the kept state.
            phase='observe_third_exit'
            third_stopping=run_job(third_session,third_job,third_value)
            phase='return_third'
            workers.return_pending(third_session,third_stopping)
            result['keptCheckpointId']=str(kept)
            gate({'phase':'checkpoints_saved','first':str(first),'consumed':str(second),
                'kept':str(kept)})
            phase='cleanup'
            with pools.ordinary.begin() as connection:
                connection.execute(text(
                    'SELECT * FROM control.cleanup_expired_payloads(64)')).all()
            result['pendingBeforePublication']=checkpoint_removals_pending(store)
            phase='publish_removals'
            publish_checkpoint_removals(store)
            result['pendingAfterPublication']=checkpoint_removals_pending(store)
            publish_checkpoint_removals(store)
            result['removedContinue']=refusal(
                lambda:recovery.continue_checkpoint(task_id,kept,profile))
    elif mode=='continuation_custody_outage':
        gate({'phase':'first_returned','firstCheckpointId':str(first)})
        phase='continue_outage'
        before=owning_facts(first)
        refusals=[]
        changed=[]
        deadline=time.monotonic()+60
        while True:
            try:
                continued,_,continued_job,_=recovery.continue_checkpoint(task_id,first,profile)
                break
            except (ServiceFault,OSError) as error:
                code=getattr(error,'code',None) or type(error).__name__
                if code not in refusals and len(refusals)<4:
                    refusals.append(code)
                after=owning_facts(first)
                if after!=before and len(changed)<2:
                    changed.append(sorted(key for key in after if after[key]!=before[key]))
                if time.monotonic()>=deadline:
                    raise RuntimeError('continuation_fixture_custody_not_restored')
                time.sleep(.5)
        result.update(refusals=refusals,changedWhileRefused=changed,
            continuedJobId=continued_job['jobId'],sessionJobId=str(continued.job_id),
            continuedGeneration=continued_job['generation'],
            refusedFacts={key:before[key] for key in ('job_id','job_state','consumed',
                'archived','relays','gaps','capacity')})
    elif mode=='continuation_before_terminal':
        publish=SessionCapture.publish
        key=continuation_identities(first).key
        def exit_before_terminal(capture,change_key,**kwargs):
            if change_key==key:
                facts=owning_facts(first)
                print('WORKER_SESSION_BOUNDARY '+json.dumps({'mode':mode,
                    'phase':'k1_committed','firstCheckpointId':str(first),
                    'firstJobId':job['jobId'],'facts':facts}),flush=True)
                # The source dies after the owning commit and before the K1
                # terminal; no channel is ever returned.
                os._exit(8)
            return publish(capture,change_key,**kwargs)
        SessionCapture.publish=exit_before_terminal
        phase='continue'
        recovery.continue_checkpoint(task_id,first,profile)
        raise RuntimeError('continuation_fixture_returned_unpublished_channel')
    elif mode=='continuation_concurrent':
        prepare=SessionCapture.prepare
        def slow_prepare(capture,connection,operation,*args,**kwargs):
            prepared=prepare(capture,connection,operation,*args,**kwargs)
            if operation=='job_continued':
                # Hold the owner locks after the reservation so the other
                # call is surely waiting on them before this one commits.
                time.sleep(1)
            return prepared
        SessionCapture.prepare=slow_prepare
        phase='concurrent_continue'
        started=threading.Barrier(2,timeout=20)
        def attempt():
            started.wait()
            begun=time.monotonic()
            try:
                value=recovery.continue_checkpoint(task_id,first,profile)
                return {'won':True,'jobId':value[2]['jobId'],'began':begun,
                    'ended':time.monotonic()}
            except ServiceFault as error:
                return {'won':False,'code':error.code,'status':error.status,'began':begun,
                    'ended':time.monotonic()}
        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes=[future.result() for future in
                [executor.submit(attempt) for _ in range(2)]]
        winners=[item for item in outcomes if item['won']]
        losers=[item for item in outcomes if not item['won']]
        result.update(winners=len(winners),losers=[[item['code'],item['status']]
            for item in losers],
            overlapped=len(winners)==1 and len(losers)==1
                and losers[0]['began']<winners[0]['ended'],
            continuedJobId=winners[0]['jobId'] if winners else None,
            afterRace=owning_facts(first))
        result['retryContinue']=refusal(lambda:recovery.continue_checkpoint(task_id,first,profile))
    else:
        raise RuntimeError('continuation_fixture_mode_invalid')
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps(result,default=str),flush=True)
except ServiceFault as error:
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'denied','phase':phase,'code':error.code,'httpStatus':error.status,
    }),flush=True)
except SQLAlchemyError as error:
    # Report only a bounded diagnostic category, never SQL parameters/state bytes.
    cause=getattr(error,'orig',None)
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'storage_error','phase':phase,
        'errorClass':type(cause).__name__ if cause is not None else type(error).__name__,
    }),flush=True)
except Exception as error:
    # Never format the exception: it can contain private state or SQL parameters.
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'driver_error','phase':phase,'errorClass':type(error).__name__,
        'code':str(error) if str(error).startswith('continuation_fixture_') else None,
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


def continuation_driver_source() -> str:
    """Return the fixed installed driver: the ticket 31 prelude plus this body."""
    from tools.recovery_worker_session_fixture import _PRELUDE

    return _PRELUDE + _CONTINUATION_BODY
