"""Pause real checkpoint reservations while the original HTTPS supervisor stays live."""

from __future__ import annotations

from typing import Literal

WorkerCheckpointFault = Literal["pause_after_intent"]

_SERVICE = """
import json,sys,threading,time
from pathlib import Path
from mycelial.services import recovery as recovery_module
from mycelial.services.recovery import CheckpointProfile,ExecutionRecovery
from mycelial.services.settings import ServiceFault
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import TrustedProcess
mode=sys.argv[1]
sys.argv=['mycelial',*sys.argv[2:]]
active=threading.local()
run_prepared=WorkerStore.run_prepared
run_process=TrustedProcess.run
reserve_checkpoint=recovery_module.reserve_checkpoint
def observed_reserve(proposal):
    # Delegate the complete real reservation, including receipt validation and
    # connection close, before pausing. Owner HTTPS commands remain independent.
    prepared=reserve_checkpoint(proposal)
    plan=prepared.proposal.plan
    print('WORKER_SESSION_BOUNDARY '+json.dumps({
        'mode':mode,'phase':'intent','transactionId':prepared.intent.transactionId,
        'taskRef':plan.taskRef.model_dump(),'jobId':plan.jobId,
        'generation':plan.generation,'taskRevision':plan.beforeTaskRevision,
        'coordinatorGeneration':plan.coordinatorGeneration,
        'checkpointId':plan.checkpointId,'createdAt':plan.createdAt,
        'deleteBy':plan.deleteBy,'taskCompleteBy':plan.taskCompleteBy,
        'expiresAt':plan.expiresAt,
    }),flush=True)
    deadline=time.monotonic()+90
    while not Path('/tmp/worker-session-release').exists():
        if time.monotonic()>=deadline:
            raise RuntimeError('worker_checkpoint_fixture_gate_timeout')
        time.sleep(.01)
    return prepared
def observed_run_prepared(workers,session,handler,job,value):
    # Keep the real supervisor's running-state writes and ordinary failure path.
    # Thread-local context binds the real process observation to its own channel.
    active.context=(workers,session,handler)
    try:
        return run_prepared(workers,session,handler,job,value)
    finally:
        del active.context
def observed_process(runner,*args,**kwargs):
    outcome=run_process(runner,*args,**kwargs)
    context=getattr(active,'context',None)
    if context is None:
        return outcome
    workers,session,handler=context
    if outcome.execution!='completed' or not outcome.worker_instance:
        raise RuntimeError('worker_checkpoint_fixture_exit_not_observed')
    profile=CheckpointProfile(handler.registration['handlerRef'],{
        'type':'object','properties':{'saved':handler.registration['outputSchema']},
        'required':['saved'],'additionalProperties':False,
    })
    try:
        checkpoint=ExecutionRecovery(workers,compatibility_only=True).checkpoint(
            session,{'saved':outcome.output},profile)
    except ServiceFault as error:
        print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
            'status':'denied','phase':'checkpoint','code':error.code,
            'httpStatus':error.status,'jobId':str(session.job_id),
        }),flush=True)
        # The real supervisor handles this post-dispatch failure by revoking
        # the channel and retaining unknown execution, without inventing a stop.
        raise
    print('WORKER_SESSION_DRIVER_RESULT '+json.dumps({
        'status':'acknowledged','phase':'checkpoint','checkpoint':checkpoint,
    }),flush=True)
    return outcome
recovery_module.reserve_checkpoint=observed_reserve
WorkerStore.run_prepared=observed_run_prepared
TrustedProcess.run=observed_process
from mycelial.cli import main
raise SystemExit(main())
"""


def checkpoint_fault_command(point: WorkerCheckpointFault) -> tuple[list[str], list[str]]:
    """Select a fixed observer using only the source's existing protected mounts."""
    if point != "pause_after_intent":
        raise ValueError("invalid_worker_checkpoint_fixture_point")
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        _SERVICE,
        point,
        "serve",
        "--config",
        "/service/service.toml",
    ]
