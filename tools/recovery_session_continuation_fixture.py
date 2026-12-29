"""Drive captured session rows inside the installed source (ticket 47 K1, W1-W5, I1, I4-I6).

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
- ``continuation_quarantine``: the same checkpoints. The host damages the source
  evidence at the gate, and the driver captures the quarantines (ticket 61).
- ``continuation_custody_outage``: it gates before K1. The host arms the
  custodian to exit on the first session-change reservation. The driver then
  retries the same continuation until custody returns.
- ``continuation_before_terminal``: K1 commits, then the source exits before
  the K1 terminal is published and before the channel is returned.
- ``continuation_concurrent``: two continuations of one checkpoint start
  together. The storage lock and the source's bounded pool and lock waits
  (one second each) serialize them.
- ``continuation_reconcile``: a continued job's worker really exits, I1
  interrupts the job, then the job gates. The host arms a custody loss at the
  next session-change reservation, and W5 (``reconcile_stopped``) is retried
  until custody returns.
- ``continuation_reclaim``: the first job changes its channel, and a relay
  reclaim deletes its old generations before its checkpoint and return. Then K1,
  W1 twice, I1 and W5, with a reclaim after each step that leaves a relay between
  the root and the head (ticket 62).
- ``finished_job_reclaim``: the first job changes its channel, saves a
  checkpoint and completes. It gates while the host shortens the retention, then
  the removal is published and a reclaim leaves one marker (ticket 62).
- ``reconciled_job_reclaim``: the first job is interrupted, cancelled by its
  owner and reconciled, then a reclaim leaves one marker (ticket 62).
- ``continuation_gapped``: a continued job's worker really exits, custody is
  lost only for the interruption, and it gates with the open gap. After the
  release it reconciles the stop two times.
- ``continuation_finish_outage``: it gates after K1. The host arms a custody
  loss, so W3 (the continued job's finish) is refused after a real dispatch
  and falls back to a mandatory I1 gap.
- ``session_interrupt_own``: I1 on the caller's own first job after a real
  dispatch whose outcome the supervisor lost (an ``OSError``), then an exact
  retry.
- ``session_interrupt_settle``: like ``session_interrupt_own``, but the I1
  terminal publication fails once. An owner cancellation is then settled by
  ``WorkStore.poll`` (I5): first while the proof is pending, then after
  ``publish_due``.
- ``session_fence_outage``: it gates after the launch. With custody down the
  host-side lease clocks deny the live channel (I6).
"""

from __future__ import annotations

from typing import Literal

ContinuationMode = Literal[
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

CONTINUATION_MODES: frozenset[str] = frozenset(
    {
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
    }
)

_CONTINUATION_BODY = """
import rfc8785
from uuid import uuid4
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.recovery_worker_interruption import interrupt_key
from mycelial.services.recovery_continued_jobs import continuation_identities
from mycelial.services.recovery_session_changes import SessionCapture
from mycelial.services.recovery_worker_checkpoint import (
    checkpoint_removals_pending,publish_checkpoint_removals,
)
from mycelial.services.recovery_checkpoint_quarantine import (
    capture_checkpoint_quarantines,checkpoint_limits_pending,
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
def job_facts(job_id):
    # The job, task and capacity facts a session row must or must not change.
    with pools.ordinary.begin() as connection:
        row=connection.execute(text(
            "SELECT j.job->>'state' AS job_state,j.session->>'state' AS session_state,"
            "j.session_active,(j.job->>'generation')::int AS generation,"
            "j.session->>'sessionId' AS session_id,"
            "(SELECT count(*) FROM control.recovery_session_changes c "
            "WHERE c.subject=j.job_id) AS relays,"
            "(SELECT count(*) FROM control.recovery_session_changes c "
            "WHERE c.subject=j.job_id AND c.terminal_receipt IS NOT NULL) AS published,"
            "(SELECT count(*) FROM control.recovery_session_gaps g "
            "WHERE g.subject=j.job_id) AS gaps,"
            "(SELECT json_build_array(pending,running,return_reserved) "
            "FROM control.work_capacity) AS capacity,"
            "t.record->'cancellation'->>'state' AS cancellation,"
            "t.record->>'lifecycle' AS lifecycle,"
            "t.record->'executionObservation'->>'state' AS observation "
            "FROM control.worker_jobs j JOIN control.work_tasks t ON t.task_id=j.task_id "
            "WHERE j.job_id=:job"
        ),{'job':job_id}).mappings().one()
        return {key:row[key] for key in row.keys()}
def retry_through_outage(call,job_id):
    # Retry one ordinary transition while custody is down; nothing may change.
    before=job_facts(job_id)
    refusals=[]
    changed=[]
    deadline=time.monotonic()+60
    while True:
        try:
            value=call()
            return value,{'refusals':refusals,'changedWhileRefused':changed,
                'refusedFacts':before}
        except (ServiceFault,OSError) as error:
            code=getattr(error,'code',None) or type(error).__name__
            if code not in refusals and len(refusals)<4:
                refusals.append(code)
            after=job_facts(job_id)
            if after!=before and len(changed)<2:
                changed.append(sorted(key for key in after if after[key]!=before[key]))
            if time.monotonic()>=deadline:
                raise RuntimeError('continuation_fixture_custody_not_restored')
            time.sleep(.5)
def lose_outcome_after_dispatch():
    # The real worker runs, then the supervisor loses its outcome (an OSError
    # after dispatch), which is I1's post-dispatch failure path.
    real_run=workers.runner.run
    def lose(*args,**kwargs):
        real_run(*args,**kwargs)
        raise OSError('supervisor_outcome_lost')
    workers.runner.run=lose
    return real_run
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
    if mode.startswith('session_'):
        first_facts=job_facts(old.job_id)
        key=interrupt_key(old.job_id,old.generation,first_facts['session_id'])
        result.update(jobId=str(old.job_id),interruptKey=str(key),launched=first_facts)
        if mode=='session_fence_outage':
            gate({'phase':'launched','jobId':str(old.job_id)})
            # Custody is down now. I6: lease clocks deny the channel lazily,
            # with no SQL, no record and no release.
            stopped.set()
            heartbeat.join(timeout=5)
            phase='process_lease'
            valid_until=coordinator._valid_until
            coordinator._valid_until=time.monotonic()
            result['processLeaseDenial']=refusal(lambda:workers.guard(old))
            coordinator._valid_until=valid_until
            phase='sql_lease'
            with pools.ordinary.begin() as connection:
                connection.execute(text(
                    "UPDATE control.coordinator SET expires_at='-infinity'"))
            result['sqlLeaseDenial']=refusal(lambda:workers.guard(old))
            result['afterDenials']=job_facts(old.job_id)
        else:
            lost_terminal=[]
            if mode=='session_interrupt_settle':
                publish=SessionCapture.publish
                def lose_terminal(capture,change_key,**kwargs):
                    # Lose only the first terminal publication of this I1.
                    if change_key==key and not lost_terminal:
                        lost_terminal.append(True)
                        raise ServiceFault('journal_unavailable')
                    return publish(capture,change_key,**kwargs)
                SessionCapture.publish=lose_terminal
            phase='run_prepared'
            real_run=lose_outcome_after_dispatch()
            workers.run_prepared(old,handler,job,value)
            workers.runner.run=real_run
            result['afterInterrupt']=job_facts(old.job_id)
            result['lostTerminal']=bool(lost_terminal)
            result['oldGuard']=refusal(lambda:workers.guard(old))
            result['relaunch']=refusal(lambda:workers.prepare(task_id))
            phase='retry_interrupt'
            workers.interrupted(old.job_id)
            result['afterRetry']=job_facts(old.job_id)
            if mode=='session_interrupt_settle':
                phase='owner_cancel'
                with pools.ordinary.begin() as connection:
                    revision=connection.execute(text(
                        "SELECT (record->>'revision')::int FROM control.work_tasks "
                        "WHERE task_id=:task"),{'task':task_id}).scalar_one()
                work.cancellation.command(identity,task_id,rfc8785.dumps({
                    'commandId':str(uuid4()),'taskId':str(task_id),
                    'expectedRevision':revision,'command':'cancel',
                    'reasonCode':'owner_cancelled'}))
                result['afterCancel']=job_facts(old.job_id)
                phase='settle_while_pending'
                work.poll()
                result['settleWhilePending']=job_facts(old.job_id)
                phase='publish_due'
                store.session.publish_due()
                phase='settle_after_publication'
                work.poll()
                result['settleAfterPublication']=job_facts(old.job_id)
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps(result,default=str),flush=True)
        raise SystemExit(0)
    if mode=='continuation_reclaim':
        from mycelial.services import recovery_worker_session as worker_session
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        worker_session.MIN_RECLAIM_RELAYS=1
        def generations():
            with pools.ordinary.begin() as connection:
                return list(connection.execute(text(
                    'SELECT before_generation FROM control.recovery_worker_sessions '
                    'WHERE job_id=:job ORDER BY before_generation'
                ),{'job':old.job_id}).scalars())
        phase='replace_first'
        for _ in range(3):
            old=workers.replace_session(old)
        result['firstReplaced']=generations()
        RelayReclaimer(store,[worker_session.WorkerSessionRelays(store)]).reclaim_due()
        result['firstRetained']=generations()
        phase='replace_after_reclaim'
        workers.guard(old)
        old=workers.replace_session(old)
        result['firstLater']=generations()
        with pools.ordinary.begin() as connection:
            job=connection.execute(text(
                'SELECT job FROM control.worker_jobs WHERE job_id=:id'
            ),{'id':old.job_id}).scalar_one()
    if mode in {'finished_job_reclaim','reconciled_job_reclaim'}:
        from mycelial.services import (
            recovery_worker_checkpoint as saved_relays,recovery_worker_launch as launch_relays,
            recovery_worker_session as channel_relays,recovery_worker_stop as stop_relays)
        from mycelial.services.recovery_continued_jobs import continued_chain
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        for module in (saved_relays,channel_relays,stop_relays):
            module.MIN_RECLAIM_RELAYS=1
        launch_relays.MIN_RECLAIM_LAUNCHES=1
        reclaimers=[RelayReclaimer(store,[family(store)]) for family in (
            stop_relays.WorkerStopRelays,launch_relays.WorkerLaunchRelays,
            channel_relays.WorkerSessionRelays,saved_relays.WorkerCheckpointRelays)]
        def retained():
            # The four relay tables, the markers and the control bytes of the job.
            with pools.ordinary.begin() as connection:
                return list(connection.execute(text(
                    "SELECT (SELECT count(*) FROM control.recovery_worker_stops),"
                    "(SELECT count(*) FROM control.recovery_worker_launches),"
                    "(SELECT count(*) FROM control.recovery_worker_sessions),"
                    "(SELECT count(*) FROM control.recovery_worker_checkpoints),"
                    "(SELECT count(*) FROM control.recovery_relay_tombstones "
                    "WHERE relay_kind='worker_stop'),"
                    "(SELECT control_bytes FROM control.storage_usage)"
                )).one())
        def reclaim_each():
            steps=[retained()]
            for reclaimer in reclaimers:
                reclaimer.reclaim_due()
                steps.append(retained())
            return steps
        def checks():
            # Every live guard still accepts the job from its marker alone.
            with pools.ordinary.begin() as connection:
                launch_relays.require_launch_publication(store,connection,task_id)
                stop_relays.require_stop_publication(store,connection,old.job_id)
                stop_relays.require_capacity_publication(store,connection)
                return [stop_relays.stop_record_hash(store,connection,old.job_id),
                    continued_chain(store,connection,old.job_id) is None]
        phase='replace'
        for _ in range(2):
            old=workers.replace_session(old)
        with pools.ordinary.begin() as connection:
            job=connection.execute(text(
                'SELECT job FROM control.worker_jobs WHERE job_id=:id'
            ),{'id':old.job_id}).scalar_one()
        result.update(jobId=str(old.job_id))
        if mode=='finished_job_reclaim':
            phase='checkpoint'
            recovery.checkpoint(old,{'next':2},profile)
            phase='run_prepared'
            result['beforeStop']=reclaim_each()
            workers.run_prepared(old,handler,job,value)
            result['lifecycle']=workers.owner_read(identity,task_id)['lifecycle']
            phase='reclaim_saved'
            result['whileSaved']=reclaim_each()
            gate({'phase':'finished','jobId':str(old.job_id)})
            phase='cleanup'
            with pools.ordinary.begin() as connection:
                connection.execute(text(
                    'SELECT * FROM control.cleanup_expired_payloads(64)')).all()
            publish_checkpoint_removals(store)
        else:
            phase='observe_exit'
            stopping=run_job(old,job,value)
            phase='interrupt'
            workers.interrupted(old.job_id)
            phase='owner_cancel'
            with pools.ordinary.begin() as connection:
                revision=connection.execute(text(
                    "SELECT (record->>'revision')::int FROM control.work_tasks "
                    "WHERE task_id=:task"),{'task':task_id}).scalar_one()
            work.cancellation.command(identity,task_id,rfc8785.dumps({
                'commandId':str(uuid4()),'taskId':str(task_id),
                'expectedRevision':revision,'command':'cancel',
                'reasonCode':'owner_cancelled'}))
            phase='reconcile'
            result['beforeStop']=reclaim_each()
            recovery.reconcile_stopped(old.job_id,stopping)
            work.poll()
        settled=job_facts(old.job_id)
        phase='checks_before'
        result.update(settled=settled,checksBefore=checks())
        phase='reclaim'
        result['reclaimed']=reclaim_each()
        phase='checks_after'
        result['checksAfter']=checks()
        launch_relays.publish_launch(store,task_id)
        channel_relays.publish_replacements(store,old.job_id)
        stop_relays.publish_stop(store,old.job_id)
        checkpoint_removals_pending(store)
        publish_checkpoint_removals(store)
        capture_checkpoint_quarantines(store)
        phase='read_after'
        result['lifecycle']=workers.owner_read(identity,task_id)['lifecycle']
        workers.interrupted(old.job_id)
        if mode=='reconciled_job_reclaim':
            phase='reconcile_retry'
            recovery.reconcile_stopped(old.job_id,stopping)
            result['otherWorker']=refusal(lambda:recovery.reconcile_stopped(old.job_id,
                ProcessOutcome('stopped',worker_instance='other')))
        with pools.ordinary.begin() as connection:
            result['jobRoot']=refusal(
                lambda:launch_relays.job_root(store,connection,old.job_id))
        result['guard']=refusal(lambda:workers.guard(old))
        result['unchanged']=job_facts(old.job_id)==settled
        phase='reclaim_acceptance'
        from mycelial.services import recovery_work
        recovery_work.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,[recovery_work.WorkAcceptanceRelays(store)]).reclaim_due()
        with pools.ordinary.begin() as connection:
            result['acceptances']=connection.execute(text(
                'SELECT count(*) FROM control.recovery_work_acceptances')).scalar_one()
        result['readAfterAcceptance']=workers.owner_read(identity,task_id)['lifecycle']
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps(result,default=str),flush=True)
        raise SystemExit(0)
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
    elif mode in {'continuation_again','continuation_removal','continuation_quarantine'}:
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
            if mode=='continuation_quarantine':
                phase='quarantine'
                result['pendingBeforePublication']=checkpoint_limits_pending(store)
                capture_checkpoint_quarantines(store)
                result['pendingAfterPublication']=checkpoint_limits_pending(store)
                capture_checkpoint_quarantines(store)
            else:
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
    elif mode=='continuation_reconcile':
        phase='continue'
        second_session,_,second_job,second_value=recovery.continue_checkpoint(
            task_id,first,profile)
        phase='observe_continued_exit'
        second_stopping=run_job(second_session,second_job,second_value)
        phase='interrupt_continued'
        workers.interrupted(second_session.job_id)
        interrupted_facts=job_facts(second_session.job_id)
        result.update(secondJobId=second_job['jobId'],afterInterrupt=interrupted_facts,
            interruptKey=str(interrupt_key(second_session.job_id,second_session.generation,
                interrupted_facts['session_id'])))
        gate({'phase':'continued_interrupted','jobId':second_job['jobId']})
        phase='reconcile_outage'
        _,outage=retry_through_outage(
            lambda:recovery.reconcile_stopped(second_session.job_id,second_stopping),
            second_session.job_id)
        result.update(outage=outage,afterReconcile=job_facts(second_session.job_id))
        phase='reconcile_retry'
        recovery.reconcile_stopped(second_session.job_id,second_stopping)
        result['afterRetry']=job_facts(second_session.job_id)
        result['continuedGuard']=refusal(lambda:workers.guard(second_session))
    elif mode=='continuation_reclaim':
        from mycelial.services import recovery_session_changes as session_changes
        session_changes.MIN_RECLAIM_RELAYS=1
        reclaimer=RelayReclaimer(store,[session_changes.SessionRelays(store.session)])
        def reclaimed(job_id):
            # The relay operations of one job before and after a reclaim.
            def operations():
                with pools.ordinary.begin() as connection:
                    return [relay.capsule.plan.operation for relay in
                        store.session.relays(connection,'worker_jobs',job_id)]
            before=operations()
            reclaimer.reclaim_due()
            return [before,operations()]
        phase='continue'
        current,_,_,continued_value=recovery.continue_checkpoint(task_id,first,profile)
        phase='replace'
        current=workers.replace_session(workers.replace_session(current))
        result['replaced']=reclaimed(current.job_id)
        phase='checkpoint_continued'
        workers.guard(current)
        recovery.checkpoint(current,{'next':3},profile)
        phase='observe_continued_exit'
        with pools.ordinary.begin() as connection:
            current_job=connection.execute(text(
                'SELECT job FROM control.worker_jobs WHERE job_id=:id'
            ),{'id':current.job_id}).scalar_one()
        stopping=run_job(current,current_job,continued_value)
        phase='interrupt_continued'
        workers.interrupted(current.job_id)
        result['interrupted']=reclaimed(current.job_id)
        phase='reconcile'
        recovery.reconcile_stopped(current.job_id,stopping)
        result['reconciled']=reclaimed(current.job_id)
        settled=job_facts(current.job_id)
        phase='reconcile_retry'
        recovery.reconcile_stopped(current.job_id,stopping)
        result.update(jobId=str(current.job_id),settled=settled,
            retryUnchanged=job_facts(current.job_id)==settled,
            continuedGuard=refusal(lambda:workers.guard(current)))
    elif mode=='continuation_gapped':
        phase='continue'
        current,_,current_job,continued_value=recovery.continue_checkpoint(task_id,first,profile)
        stopping=run_job(current,current_job,continued_value)
        phase='interrupt_continued'
        reserve_session=JournalClient.reserve_session_change
        def unavailable(client,intent):
            raise ServiceFault('journal_unavailable')
        JournalClient.reserve_session_change=unavailable
        workers.interrupted(current.job_id)
        JournalClient.reserve_session_change=reserve_session
        result.update(continuedJobId=str(current.job_id),gapped=job_facts(current.job_id),
            refusedReconcile=refusal(
                lambda:recovery.reconcile_stopped(current.job_id,stopping)))
        gate({'phase':'gapped','jobId':str(current.job_id)})
        phase='reconcile'
        recovery.reconcile_stopped(current.job_id,stopping)
        result['afterReconcile']=job_facts(current.job_id)
        phase='reconcile_retry'
        recovery.reconcile_stopped(current.job_id,stopping)
        result.update(afterRetry=job_facts(current.job_id),
            continuedGuard=refusal(lambda:workers.guard(current)))
    elif mode=='continuation_finish_outage':
        phase='continue'
        continued,continued_handler,continued_job,continued_value=(
            recovery.continue_checkpoint(task_id,first,profile))
        continued_facts=job_facts(continued.job_id)
        result.update(continuedJobId=continued_job['jobId'],afterContinue=continued_facts,
            interruptKey=str(interrupt_key(continued.job_id,continued.generation,
                continued_facts['session_id'])))
        gate({'phase':'continued','jobId':continued_job['jobId']})
        phase='run_prepared'
        # Custody is lost at W3's own reservation, after a real dispatch.
        workers.run_prepared(continued,continued_handler,continued_job,continued_value)
        result['afterFinishOutage']=job_facts(continued.job_id)
        result['continuedGuard']=refusal(lambda:workers.guard(continued))
        with pools.ordinary.begin() as connection:
            gap=connection.execute(text(
                "SELECT first_change_id FROM control.recovery_session_gaps WHERE subject=:job"
            ),{'job':continued.job_id}).scalar_one_or_none()
        result['gapKey']=str(gap) if gap is not None else None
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
