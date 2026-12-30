"""Exercise real owner collection SDK processes with independently owned lifetimes."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SOURCE = """
import json,os,sys
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid4,uuid5
import rfc8785
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import DatabasePools
from mycelial.services.origins import OriginStore
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={'recovery_journal_profile':
    None if value.get('omitProfile') or value.get('accountingOnly') or value.get('actionOnly')
    else '/producer/profile.json'})
if value.get('captureAction') and not value.get('omitProfile'):
    settings=settings.model_copy(update={'recovery_action_journal_profile':
        '/producer/profile.json'})
if value.get('capturePolicyAuthority') and not value.get('omitProfile'):
    settings=settings.model_copy(update={'recovery_authority_journal_profile':
        '/producer/profile.json'})
if value.get('captureAccounting') and not value.get('omitProfile'):
    settings=settings.model_copy(update={'recovery_accounting_journal_profile':
        '/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),'harness','fresh')
if value.get('interruptBeforeTerminal') or value.get('interruptAfterRemovalTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    actual_commit=JournalClient.commit_intent
    def interrupted_commit(client,receipt,capsule):
        selected=value.get('interruptKind')
        kind=(capsule.boundPlan.recordRef.recordKind if capsule.kind=='first_retention_bound'
              else capsule.kind)
        operation=value.get('interruptAccountingOperation')
        target=(operation is None or
                (kind=='accounting_changed' and operation==capsule.plan.operation))
        if value.get('interruptActivationQuota') and target:
            from sqlalchemy import text
            with pools.ordinary.connect() as connection:
                active=connection.execute(text("SELECT attempt_id FROM control.plan_runs "
                    "WHERE goal_id=:goal AND state='active'"),
                    {'goal':UUID(value['goalId'])}).scalar_one_or_none()
            target=(active is not None and kind=='accounting_changed'
                    and capsule.plan.operation=='storage_adjustment'
                    and capsule.plan.ownerOperationId==str(uuid5(active,'plan_activate')))
        if value.get('interruptBeforeTerminal') and (selected is None or selected==kind) and target:
            print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
            os._exit(8)
        terminal=actual_commit(client,receipt,capsule)
        if value.get('interruptAfterRemovalTerminal') and capsule.kind=='record_local_removed':
            print(json.dumps({'interruptedAfterRemovalTerminal':True}),flush=True)
            os._exit(8)
        return terminal
    JournalClient.commit_intent=interrupted_commit
if value.get('interruptAfterActionIntent'):
    from mycelial.services.recovery_journal import JournalClient
    actual_reserve_action=JournalClient.reserve_action_change
    def interrupted_reserve_action(client,request):
        result=actual_reserve_action(client,request)
        if request.plan.operation==value['interruptAfterActionIntent']:
            print(json.dumps({'interruptedAfterActionIntent':True}),flush=True)
            os._exit(8)
        return result
    JournalClient.reserve_action_change=interrupted_reserve_action
if value.get('interruptAfterAccountingIntent'):
    from mycelial.services.recovery_journal import JournalClient
    actual_reserve=JournalClient.reserve_accounting_change
    def interrupted_reserve(client,request):
        result=actual_reserve(client,request)
        if request.plan.operation==value['interruptAfterAccountingIntent']:
            print(json.dumps({'interruptedAfterAccountingIntent':True}),flush=True)
            os._exit(8)
        return result
    JournalClient.reserve_accounting_change=interrupted_reserve
planning_fault={}
try:
    if value['operation']=='setup':
        policies=PolicyStore(store)
        body=value['policy']
        policies.register(identity,rfc8785.dumps({'commandId':str(uuid4()),'kind':'policy','body':body}))
        if not value.get('registerOnly'):
            policies.change(identity,rfc8785.dumps({'commandId':str(uuid4()),'expectedRevision':0,
                'kind':'policy','definitionRef':definition_reference(body),'command':'activate'}))
        result={'policyRef':definition_reference(body)}
    elif value['operation']=='activate_policy':
        result=PolicyStore(store).change(identity,rfc8785.dumps(value['activation']))
    elif value['operation']=='current_policy':
        with pools.control.begin() as connection:
            result=PolicyStore(store).current(connection,'policy')[0]
    elif value['operation']=='command_result':
        from sqlalchemy import text
        from mycelial.services.commands import CommandLedger,CommandTarget
        target=CommandTarget('POST','/record-capture-fixture','owner:policy:manage',
                             identity.receiver_id,{})
        def mutate(connection):
            connection.execute(text('UPDATE control.retention_health SET cleaned=cleaned+1 '
                                    'WHERE singleton'))
            return {'value':value['privateValue']}
        def revision(connection):
            if value.get('independentCommandRevision'):
                return int(connection.execute(text('SELECT count(*) FROM control.commands '
                    'WHERE principal_id=:principal AND command_id=:command'),
                    {'principal':identity.principal_id,
                     'command':UUID(value['command']['commandId'])}).scalar_one())
            return int(connection.execute(text(
                'SELECT cleaned FROM control.retention_health WHERE singleton')).scalar_one())
        result=CommandLedger(store,safety=value.get('safety',False)).execute(
            identity,target,rfc8785.dumps(value['command']),
            lock_revision=revision,mutate=mutate)
    elif value['operation']=='receive_event':
        from mycelial.services.delivery import DeliveryStore
        deliveries=DeliveryStore(store)
        if 'startAt' in value:
            # A shared clock time: separate processes race with the same operation.
            import time
            pause=value['startAt']-time.time()
            if not 0<pause<=30:
                raise SystemExit(10)
            time.sleep(pause)
        result=deliveries.receive_event(identity,rfc8785.dumps(value['event']))
    elif value['operation']=='receive_events':
        from mycelial.services.delivery import DeliveryStore
        deliveries=DeliveryStore(store)
        result={'receiptIds':[deliveries.receive_event(identity,rfc8785.dumps(event))['receiptId']
                              for event in value['events']]}
    elif value['operation']=='membership_event':
        from mycelial.services.authority import AuthorityStore
        result=AuthorityStore(store).receive_event(identity,rfc8785.dumps(value['event']))
    elif value['operation']=='publish_membership_changes':
        from mycelial.services.recovery_authority import AuthorityCapture
        AuthorityCapture(store).publish_pending()
        result={'completed':True}
    elif value['operation']=='ingest_event':
        from mycelial.services.goals import GoalStore
        from mycelial.services.planning import PlanningStore
        from mycelial.services.reassessment import GoalController
        result={'processed':GoalController(PlanningStore(GoalStore(store)),identity).ingest()}
    elif value['operation'] in {'goal_watch','goal_wake','goal_tick'}:
        from mycelial.services.goals import GoalStore
        from mycelial.services.planning import PlanningStore
        from mycelial.services.reassessment import GoalController
        controller=GoalController(PlanningStore(GoalStore(store)),identity,
            needs_revision=lambda *_:False)
        goal=UUID(value['goalId'])
        if value['operation']=='goal_watch':
            controller.watch(goal,interval_seconds=value['intervalSeconds'])
            result={'watched':True}
        elif value['operation']=='goal_wake':
            result={'evaluationId':str(controller.wake(goal))}
        else:
            result={'evaluated':controller.tick(goal)}
    elif value['operation'] in {'record_observation','read_observation'}:
        from mycelial.services.knowledge import FactType,KnowledgeStore
        facts=KnowledgeStore(store)
        if value['operation']=='read_observation':
            result=facts.read(identity,UUID(value['recordId']))
        else:
            fact=FactType('payload-fact','1',rfc8785.dumps({'type':'integer'}),('fixture-check',))
            result=facts.record(identity,UUID(value['recordId']),UUID(value['contentId']),fact,
                subject=value['privateLabel'],context='finite-context',source='fixture-check',
                checked=True,observed_at=datetime.fromisoformat(value['observedAt']))
    elif value['operation'] in {'pin_validation','read_validation'}:
        from mycelial.services.validation import ValidationStore
        checks=ValidationStore(store)
        if value['operation']=='read_validation':
            result=checks.read(identity,UUID(value['recordId']))
        else:
            result=checks.pin(identity,UUID(value['recordId']),context=value['context'],
                task_ref=value['taskRef'],contract_ref=value['contractRef'],
                output_schema={'type':'integer'},
                criteria={'name':value['privateLabel'],'version':'1','expected':42},
                validator_ref=None,result=UUID(value['contentId']),
                authority_ends_at=datetime.fromisoformat(value['deleteBy']),
                execution_completed=True,settled=True)
    elif value['operation']=='record_performance':
        from mycelial.services.performance import PerformanceStore
        from mycelial.services.recovery_records import publish_records,require_record
        performance=PerformanceStore(store)
        def authorize(connection):
            store.authorize(connection,identity.principal_id,'owner:policy:manage',identity.receiver_id)
            store.assert_identity_current(connection,identity)
        args=dict(contract=value['contractRef'],request=UUID(value['recordId']),
            provider_state='declined',attribution=value.get('attribution','unknown'),
            requested_at=datetime.fromisoformat(value['observedAt']),
            delete_by=datetime.fromisoformat(value['deleteBy']))
        admission=performance.prepare(guard=authorize,**args)
        with pools.ordinary.begin() as connection:
            authorize(connection)
            result=performance.observe(connection,**args)
        publish_records(store,(admission,))
        with pools.ordinary.begin() as connection:
            authorize(connection)
            require_record(store,connection,'performance',result['sampleId'])
    elif value['operation'] in {'process_event','dispatch_outbox'}:
        import hashlib
        from datetime import UTC,datetime
        from sqlalchemy import text
        from mycelial.services.coordinator import DeliveryCoordinator,OutgoingDelivery
        from mycelial.services.delivery import DeliveryStore
        coordinator=DeliveryCoordinator(DeliveryStore(store),compatibility_only=True)
        if not coordinator.acquire():
            raise ServiceFault('fixture_lease_busy')
        if value['operation']=='process_event':
            intent=OutgoingDelivery(UUID(value['intentId']),identity.principal_id,value['message'])
            def process(body,connection):
                connection.execute(text('UPDATE control.retention_health SET cleaned=cleaned+1 '
                                        'WHERE singleton'))
                return [intent]
            result={'processed':coordinator.process_one(process,
                outgoing=() if value.get('unplanned') else (intent,))}
        else:
            def transport(body):
                return {'receiptId':str(uuid4()),'commandId':body['messageId'],
                    'bodySha256':hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
                    'recordedAt':datetime.now(UTC).isoformat().replace('+00:00','Z'),'state':'recorded',
                    'statusPath':f"/v1/agents/{body['recipientAgentId']}/receipts/{body['messageId']}"}
            result={'dispatched':coordinator.dispatch_one(transport)}
    elif value['operation']=='export_configuration':
        from mycelial.services.control_exports import StreamingSnapshot
        with StreamingSnapshot(settings.database,
            configuration_seconds=settings.configuration_retention_seconds,
            lock_file=Path('/source/uv.lock'),
            recovery_journal_profile=(None if value.get('omitProfile')
                                      else Path('/producer/profile.json'))) as snapshot:
            exported=b''.join(snapshot.iter_chunks())
            records=[json.loads(line) for line in exported.splitlines()]
            result={'names':[record['row']['name'] for record in records
                             if record['table']=='configuration_bodies']}
            snapshot.assert_publishable_now()
    elif value['operation']=='corruptFirstBoundPublicationMarker':
        from sqlalchemy import text
        with pools.ordinary.begin() as connection:
            connection.execute(text(
                "UPDATE control.recovery_retention_records SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE record_id=CAST(:id AS uuid) AND terminal_receipt IS NULL"),
                {'id':value['recordId']})
        result={'corrupted':True}
    elif value['operation']=='register_configuration':
        result=PolicyStore(store).register(identity,rfc8785.dumps(value['registration']))
    elif value['operation']=='activate_definition':
        result=PolicyStore(store).change(identity,rfc8785.dumps(value['command']))
    elif value['operation']=='publish_approval':
        from mycelial.services.approvals import ApprovalStore
        identifier=UUID(value['approvalId'])
        with pools.control.begin() as connection:
            store.authorize(connection,identity.principal_id,'owner:records:read',identity.receiver_id)
            store.assert_identity_current(connection,identity)
        ApprovalStore(store).publish(identifier)
        result={'published':True}
    elif value['operation']=='list_approvals':
        from mycelial.services.approvals import ApprovalStore
        from mycelial.services.pagination import PageQuery
        result=ApprovalStore(store).approvals(identity,PageQuery())
    elif value['operation'] in {'grant_approval','propose_approval','change_approval',
                                'read_approval','approval_ready'}:
        from mycelial.services.approvals import ApprovalStore
        approvals=ApprovalStore(store)
        operation=value['operation']
        identifier=UUID(value['approvalId'])
        if operation in {'grant_approval','propose_approval'}:
            policy=PolicyStore(store)
            binding=value['binding']
            with pools.control.begin() as connection:
                current,_=policy.current(connection,'policy')
                binding['policyRef']=current['definitionRef']
                snapshot=policy.decide(connection,'share.input',
                    {'/data/classification':'internal'})
                approvals.propose(connection,identifier,binding,snapshot)
            result={'approvalId':str(identifier)}
            if operation=='grant_approval':
                result=approvals.change(identity,identifier,rfc8785.dumps({
                    'commandId':str(uuid4()),'approvalId':str(identifier),
                    'expectedRevision':1,'command':'grant'}))
        elif operation=='change_approval':
            result=approvals.change(identity,identifier,rfc8785.dumps(value['command']))
        elif operation=='read_approval':
            result=approvals.read(identity,identifier)
        else:
            with pools.control.begin() as connection:
                result={'ready':approvals.ready(connection,identifier,value['binding'])}
    elif value['operation'] in {'goal_submit','goal_read','goal_change','goal_evaluate',
                                'renew_goal'}:
        from mycelial.services.goals import GoalStore
        goals=GoalStore(store)
        if value['operation']=='goal_submit':
            result=goals.submit(identity,rfc8785.dumps(value['body']))
        elif value['operation']=='goal_read':
            result=goals.read(identity,UUID(value['goalId']))
        elif value['operation']=='goal_change':
            result=goals.change(identity,UUID(value['goalId']),rfc8785.dumps(value['body']))
        elif value['operation']=='goal_evaluate':
            from mycelial.services.goal_outcomes import GoalOutcomeStore
            from mycelial.services.planning import PlanningStore
            result=GoalOutcomeStore(PlanningStore(goals)).evaluate(identity,UUID(value['goalId']))
        else:
            from mycelial.services.renewal import RenewalStore
            result={'renewal':RenewalStore(goals).process(identity,UUID(value['goalId']))}
    elif value['operation']=='retry_planning_condition':
        from sqlalchemy import text
        from uuid import uuid5
        from mycelial.services.goals import GoalStore
        from mycelial.services.planning import PlanningStore
        from mycelial.services.reassessment import GoalController
        from mycelial.services.recovery_journal import JournalClient
        from mycelial.services.worker_catalog import WorkerCatalog,WorkerHandler
        from mycelial.trusted_process import InstalledProcess
        # An installed agent enrolls its decision jobs before it accepts work.
        store.session.enroll()
        catalog=WorkerCatalog(None)
        for handler in value['handlers']:
            reference=handler['handlerRef']
            catalog.decisions[reference['sha256']]=WorkerHandler(handler,
                InstalledProcess(Path('/source/planning-condition.py'),
                    handler['imageDigest'].removeprefix('sha256:')),())
        decisions=[]
        selections=[]
        def choose(methods):
            selections.append(True)
            return methods
        planner=PlanningStore(GoalStore(store),catalog=catalog,strategy=choose)
        prepare=planner.decisions.prepare
        reserve=JournalClient.reserve_accounting_change
        commit=JournalClient.commit_intent
        begin_proposal={}
        activation_intents=[]
        interrupted_terminals=[]
        interrupted=[]
        def reserve_begin(client,intent):
            receipt=reserve(client,intent)
            if intent.plan.operation=='plan_begin' and not begin_proposal:
                begin_proposal.update(intent.plan.proposal.model_dump())
                raise ServiceFault('journal_unavailable')
            if intent.plan.operation=='plan_activate' and not activation_intents:
                activation_intents.append(intent.transactionId)
                raise ServiceFault('journal_unavailable')
            return receipt
        def interrupt_terminal(client,receipt,capsule):
            if getattr(capsule,'kind',None)=='accounting_changed' and capsule.plan.operation in {
                'plan_begin','plan_activate'
            } and capsule.plan.operation not in interrupted_terminals:
                interrupted_terminals.append(capsule.plan.operation)
                raise ServiceFault('journal_unavailable')
            return commit(client,receipt,capsule)
        JournalClient.reserve_accounting_change=reserve_begin
        JournalClient.commit_intent=interrupt_terminal
        def interrupt(invocation,reference,context,supplied,complete_by,**kwargs):
            decisions.append(str(invocation))
            if interrupted or reference!=value['handlers'][1]['handlerRef']:
                return prepare(invocation,reference,context,supplied,complete_by,**kwargs)
            owner=str(uuid5(invocation,'decision-launch'))
            def fail_after_reserve(client,intent):
                receipt=reserve_begin(client,intent)
                if intent.plan.ownerOperationId==owner:
                    interrupted.append(owner)
                    raise ServiceFault('journal_unavailable')
                return receipt
            JournalClient.reserve_accounting_change=fail_after_reserve
            try:
                return prepare(invocation,reference,context,supplied,complete_by,**kwargs)
            finally:
                JournalClient.reserve_accounting_change=reserve_begin
        planner.decisions.prepare=interrupt
        goal=UUID(value['goalId'])
        controller=GoalController(planner,identity)
        evaluation=controller.wake(goal)
        def retained():
            with pools.ordinary.connect() as connection:
                original=connection.execute(text(
                    "SELECT attempt_id::text,plan_id::text,holder::text,state,"
                    "complete_by::text FROM control.plan_runs WHERE goal_id=:goal"
                ),{'goal':goal}).mappings().one_or_none()
                run=dict(original) if original is not None else {}
                run['evaluation']=dict(connection.execute(text(
                    "SELECT holder::text,claim_until::text,state,outcome "
                    "FROM control.goal_evaluations WHERE evaluation_id=:id"
                ),{'id':evaluation}).mappings().one())
                run['jobs']=[dict(row) for row in connection.execute(text(
                    "SELECT job_id::text,occupied,outcome "
                    "FROM control.decision_jobs ORDER BY job->>'createdAt',job_id"
                )).mappings()]
            return run
        first_tick=controller.tick(goal)
        rolled_back_begin=retained()
        replacement=PlanningStore(planner.goals,catalog=catalog)
        replacement_tick=GoalController(replacement,identity).tick(goal)
        assert controller.tick(goal)
        pending_begin=retained()
        try:
            replacement.plan(identity,goal)
            raise AssertionError('replacement_holder_admitted')
        except ServiceFault as error:
            replaced=error.code
        assert controller.tick(goal)
        before=retained()
        assert controller.tick(goal)
        rolled_back_activation=retained()
        assert controller.tick(goal)
        pending_activation=retained()
        retried=controller.tick(goal)
        resumed=planner.read(identity,goal)
        result={'firstTick':first_tick,'retried':retried,
                'replacement':replaced,'replacementTick':replacement_tick,
                'beginProposal':begin_proposal,'rolledBackBegin':rolled_back_begin,
                'pendingBegin':pending_begin,'pendingActivation':pending_activation,
                'rolledBackActivation':rolled_back_activation,
                'interruptedTerminals':interrupted_terminals,
                'before':before,'after':retained(),'planId':resumed['planId'],
                'selected':len(selections),'jobsPrepared':decisions,
                'interruptedOwner':interrupted[0]}
    elif value['operation'] in {'plan','activate_plan','begin_plan','plan_ready','prepare_step',
                              'abandon_step','abandon_plan','check_subgoal'}:
        from mycelial.services.goals import GoalStore
        from mycelial.services.planning import PlanStepSession,PlanningStore
        planner=PlanningStore(GoalStore(store))
        if value['operation']=='plan':
            if value.get('diagnosePlanningFault'):
                abandon=planner.abandon
                def observe_abandon(*args,**kwargs):
                    error=sys.exception()
                    if isinstance(error,ServiceFault):
                        frame=error.__traceback__
                        while frame is not None and frame.tb_next is not None:
                            frame=frame.tb_next
                        code=error.code
                        if len(code)>64 or not code.isascii() or not code.isidentifier():
                            code='other_service_fault'
                        planning_fault.update(code=code,status=error.status)
                        if frame is not None:
                            planning_fault.update(
                                file=Path(frame.tb_frame.f_code.co_filename).name,
                                line=frame.tb_lineno)
                    return abandon(*args,**kwargs)
                planner.abandon=observe_abandon
            result=planner.plan(identity,UUID(value['goalId']))
        elif value['operation']=='begin_plan':
            run=planner.begin(identity,UUID(value['goalId']))
            result={'attemptId':str(run['attempt_id']),'planId':str(run['plan_id']),
                    'revision':run['revision']}
        elif value['operation']=='check_subgoal':
            from mycelial.services.worker_catalog import WorkerCatalog,WorkerHandler
            from mycelial.trusted_process import InstalledProcess
            store.session.enroll()
            handler=value['handler']
            catalog=WorkerCatalog(None)
            catalog.decisions[handler['handlerRef']['sha256']]=WorkerHandler(handler,
                InstalledProcess(Path('/source/planning-condition.py'),
                    handler['imageDigest'].removeprefix('sha256:')),())
            planner=PlanningStore(GoalStore(store),catalog=catalog)
            # Fixed requester evidence stands in for the accepted child tasks. The spent
            # check, its worker, its SQL and its custody calls stay the installed ones.
            steps=value['evidence']
            real_outcomes=planner._outcomes
            def outcomes(connection,run,graph,**options):
                checked,outputs,occupied=real_outcomes(connection,run,graph,**options)
                return ({**dict.fromkeys(steps,'application'),**checked},
                        {**{name:{} for name in steps},**outputs},occupied)
            planner._outcomes=outcomes
            result={'state':planner.check_subgoal(identity,UUID(value['goalId']),
                                                 value['stepId'])}
        elif value['operation']=='abandon_plan':
            planner.abandon(identity,UUID(value['attemptId']))
            result={'abandoned':True}
        elif value['operation']=='plan_ready':
            result={'steps':planner.ready(identity,UUID(value['goalId']))}
        elif value['operation']=='prepare_step':
            session=planner.prepare_step(identity,UUID(value['goalId']),value['stepId'],
                UUID(value['artifactId']))
            result={'attemptId':str(session.attempt_id),'stepId':session.step_id}
        elif value['operation']=='abandon_step':
            planner.abandon_step(identity,PlanStepSession(UUID(value['attemptId']),value['stepId']))
            result={'released':True}
        else:
            from mycelial.planning import ExpandedPlan
            graph=value['graph']
            result=planner.activate(identity,UUID(value['attemptId']),
                ExpandedPlan(graph['steps'],graph['parents'],graph['methodRefs']))
    elif value['operation']=='register_event_configuration':
        from mycelial.services.operator import register_event_source
        register_event_source(pools.ordinary,UUID(value['principalId']),value['sourceId'],
            value['typeName'],value['typeVersion'],value['payloadSchema'],
            journal_profile=None if value.get('omitProfile') else Path('/producer/profile.json'))
        result={'registered':True}
    elif value['operation']=='read_event_configuration':
        from sqlalchemy import text
        from mycelial.services.event_configuration_retention import EventSourceRetention
        with pools.ordinary.begin() as connection:
            store.authorize(connection,identity.principal_id,'owner:event:publish',identity.receiver_id)
            store.assert_identity_current(connection,identity)
            schema=EventSourceRetention(store).schema(connection,{
                'principal':identity.principal_id,'source':value['sourceId'],
                'name':value['typeName'],'version':value['typeVersion']})
        result={'usable':True}
    elif value['operation']=='commit_first_bound':
        from mycelial.services.recovery_journal import (
            JournalClient,AppendReceipt,FirstRetentionBoundCapsule)
        with JournalClient(Path('/producer/profile.json')) as client:
            result=client.commit_intent(AppendReceipt.model_validate(value['receipt']),
                FirstRetentionBoundCapsule.model_validate(value['completion'])).model_dump()
    elif value['operation']=='read_configuration':
        result=PolicyStore(store).read(identity,value['definitionRef'])
    elif value['operation']=='publish_first_bounds':
        from mycelial.services.recovery_first_bound import publish_first_bounds,first_bounds_pending
        publish_first_bounds(store)
        result={'pending':first_bounds_pending(store)}
    elif value['operation'] in {'poll_record_retention','publish_record_removals'}:
        from mycelial.services.retention import RetentionStore
        retention=RetentionStore(store)
        result=(retention.poll() if value['operation']=='poll_record_retention'
                else retention.publish_recovery())
    elif value['operation']=='publish_retention_quota_refund':
        from mycelial.services.recovery_retention_quota import publish_retention_quota_refund
        publish_retention_quota_refund(store)
        result={'completed':True}
    elif value['operation']=='measure_capacity_lock':
        # Time the real locked recheck, and the wait of a safety change behind it. The
        # rows are synthetic, so take their digest here and not from signed proofs.
        import hashlib,threading,time
        from sqlalchemy import text
        from mycelial.services import goals as goal_module,planning,recovery_accounting_changes
        from mycelial.services.goals import GoalStore
        capture=store.accounting
        goals=GoalStore(store)
        selection={'goals':goal_module._RELEASED_GOAL_SELECTION,
                   'steps':planning._RELEASED_STEP_SELECTION}[value['selection']]
        with pools.ordinary.begin() as connection:
            digest,rows,size=hashlib.sha256(),0,0
            for row in connection.execute(text(
                    'SELECT '+recovery_accounting_changes._RELAY_FINGERPRINT+' AS sha,'
                    'octet_length(to_jsonb(retained)::text) AS size FROM ('+selection+
                    ') AS retained ORDER BY retained.ordinal'),
                    {'limit':recovery_accounting_changes.MAX_RELAYS+1}):
                digest.update(row.sha.encode('ascii'))
                rows,size=rows+1,max(size,row.size)
            proof=recovery_accounting_changes.AggregateProof(
                capture._profile(connection).digest,digest.hexdigest())
        held,waited=[],[]
        def wait(ready):
            with pools.control.begin() as connection:
                ready.wait()
                started=time.monotonic()
                connection.execute(text(
                    'SELECT singleton FROM control.storage_usage FOR UPDATE'))
                waited.append(time.monotonic()-started)
        for _ in range(value['repeats']):
            ready=threading.Event()
            waiter=threading.Thread(target=wait,args=(ready,))
            waiter.start()
            with pools.ordinary.begin() as connection:
                goals.lock(connection)
                ready.set()
                started=time.monotonic()
                if value['selection']=='goals':
                    goals._pursued_count(connection,proof)
                else:
                    capture.require_aggregate(connection,selection,proof)
                held.append(time.monotonic()-started)
            waiter.join()
        result={'rows':rows,'largestRowBytes':size,'held':held,'waited':waited}
    elif value['operation']=='reclaim_accounting':
        from mycelial.services import recovery_accounting_changes as accounting
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        accounting.MIN_RECLAIM_RELAYS=2
        RelayReclaimer(store,[accounting.AccountingRelays(store.accounting)]).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='reclaim_actions':
        from mycelial.services import recovery_action_changes as actions
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        actions.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,[actions.ActionRelays(store.actions)]).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='reclaim_authority':
        from mycelial.services import recovery_authority as authority
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        authority.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,[authority.AuthorityRelays(store)]).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='publish_accounting_changes':
        store.accounting.publish_due()
        result={'completed':True}
    elif value['operation']=='record_removal_privileges':
        from sqlalchemy import text
        with pools.ordinary.begin() as connection:
            result=dict(connection.execute(text(
                "SELECT has_column_privilege(current_user,'control.recovery_retention_records',"
                "'removal_progress','UPDATE') AS progress,"
                "has_column_privilege(current_user,'control.recovery_retention_records',"
                "'removal_admission_xid','UPDATE') AS admission,"
                "has_function_privilege(current_user,'control.prove_retention_removal"
                "(text,text,timestamp with time zone,bigint)','EXECUTE') AS proof,"
                "has_table_privilege(current_user,'payload.command_results','DELETE') AS body"
            )).mappings().one())
    elif value['operation']=='read':
        data=OriginStore(store).read(identity,UUID(value['contentId'])).data
        result={'readable':data==value['privateValue'].encode()}
    elif value['operation'] in {'corruptPublicationMarker','corruptDerivedPublicationMarker',
                                'corruptTaskDerivationPublicationMarker'}:
        from sqlalchemy import text
        # Corrupt disposable source-local progress through its actual runtime
        # role. Independently signed custody and its keys remain untouched.
        table={'corruptDerivedPublicationMarker':'recovery_derived_collection_outbox',
               'corruptTaskDerivationPublicationMarker':'recovery_task_derivation_outbox'}.get(
               value['operation'],'recovery_collection_outbox')
        with pools.ordinary.begin() as connection:
            connection.execute(text(
                "UPDATE control."+table+" SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE content_id=CAST(:id AS uuid) AND terminal_receipt IS NULL"),
                {'id':value['contentId']})
        result={'corrupted':True}
    elif value['operation']=='set_consent':
        result=OriginStore(store).set_consent(identity,UUID(value['contentId']),
            expected_revision=value['expectedRevision'],allowed=value['allowed'])
    elif value['operation']=='publish_consent':
        from mycelial.services.recovery_consent import ConsentCapture
        capture=ConsentCapture(OriginStore(store))
        capture.publish()
        result={'pending':capture.pending()}
    elif value['operation']=='reclaim_consent':
        from mycelial.services import recovery_consent as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,(reclaim.ConsentRelays(store),)).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='reclaim_content':
        from mycelial.services import recovery_content_reclaim as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,reclaim.content_relays(store)).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='read_consent':
        stored=OriginStore(store).read(identity,UUID(value['contentId']))
        result={'revision':stored.revision,'allowed':stored.control_retention_allowed}
    elif value['operation']=='corruptConsentPublicationMarker':
        from sqlalchemy import text
        with pools.control.begin() as connection:
            connection.execute(text(
                "UPDATE control.recovery_consent_outbox SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE content_id=CAST(:id AS uuid) AND terminal_receipt IS NULL"),
                {'id':value['contentId']})
        result={'corrupted':True}
    elif value['operation']=='uncaptured_consent':
        from sqlalchemy import text
        from sqlalchemy.exc import SQLAlchemyError
        try:
            with pools.control.begin() as connection:
                OriginStore(store)._owner(connection,identity)
                connection.execute(text(
                    "UPDATE control.origin_contents SET control_retention_allowed=:allowed,"
                    "revision=revision+1 WHERE artifact_id=CAST(:id AS uuid)"),
                    {'id':value['contentId'],'allowed':value['allowed']})
        except SQLAlchemyError:
            result={'refused':True}
        else:
            result={'refused':False}
    elif value['operation']=='received_result':
        from mycelial.services.disclosure_broker import DisclosureOffer,InlineDisclosureStream
        from mycelial.services.received_results import ReceivedResults
        class Claims:
            def claim(self,offer):
                return datetime.fromisoformat(offer.binding['deleteBy'])
            verify=claim
        offer=DisclosureOffer(rfc8785.dumps(value['binding']),rfc8785.dumps(value['decisions']))
        data=value['privateValue'].encode()
        stream=InlineDisclosureStream(data,value['retention'],lambda:None)
        result=ReceivedResults(store,Claims()).receive(offer,stream,max_bytes=len(data))
    elif value['operation']=='register_task_derivation':
        if value.get('gated'):
            with pools.ordinary.connect() as connection:
                connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
                connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
                connection.commit()
        origins=OriginStore(store)
        stored=origins.register_task_derivation(identity,UUID(value['taskId']),
            UUID(value['contentId']),value['privateValue'].encode(),
            sources=tuple(UUID(item) for item in value['sources']),
            classification=value['classification'],content_class=value['contentClass'],
            delete_by=datetime.fromisoformat(value['deleteBy']),
            allow_minimal_control=value['allowControl'])
        readable=origins.read(identity,UUID(value['contentId'])).data==value['privateValue'].encode()
        result={'retention':stored.retention,'originRef':stored.origin_ref,'readable':readable}
    elif value['operation'] in {'register','register_derived'}:
        if value.get('gated'):
            # Fixture-only real SQL fault gate; no transport or SDK substitution.
            with pools.ordinary.connect() as connection:
                connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
                connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
                connection.commit()
        origins=OriginStore(store)
        method=(origins.register_derived if value['operation']=='register_derived'
                else origins.register_original)
        ancestry=({'sources':tuple(UUID(item) for item in value['sources'])}
                  if value['operation']=='register_derived' else {})
        stored=method(identity,UUID(value['contentId']),value['privateValue'].encode(),
            classification=value['classification'],content_class=value['contentClass'],
            delete_by=datetime.fromisoformat(value['deleteBy']),
            allow_minimal_control=value['allowControl'],**ancestry)
        readable=origins.read(identity,UUID(value['contentId'])).data==value['privateValue'].encode()
        result={'retention':stored.retention,'originRef':stored.origin_ref,'readable':readable}
        if value.get('describeControl'):
            result['control']={'revision':stored.revision,
                'allowed':stored.control_retention_allowed}
    else:
        raise ValueError('collection_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    response={'error':error.code,'status':error.status}
    if planning_fault:
        response['planFault']=planning_fault
    print(json.dumps(response))
    raise SystemExit(7)
finally:
    pools.close()
"""


# These operations start one trusted decision worker inside the source sandbox.
_DECISION_OPERATIONS = frozenset({"retry_planning_condition", "check_subgoal"})


def _arguments(
    journal: RecoveryJournalFixture, volume: str, *, condition_worker: bool = False
) -> list[str]:
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
    return [
        "run",
        "--rm",
        "--interactive",
        "--pull",
        "never",
        "--network",
        "host",
        "--read-only",
        *(
            [
                "--tmpfs",
                "/tmp:rw,nosuid,nodev,noexec,size=8m,mode=1777",  # noqa: S108 -- Isolated fixture mount.
            ]
            if condition_worker
            else []
        ),
        "--user",
        f"{PRODUCER_UID}:{PRODUCER_UID}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--memory",
        "256m",
        "--cpus",
        "1",
        "--pids-limit",
        "64",
        "--volume",
        f"{volume}:/source:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
    ]


def collection_call(
    journal: RecoveryJournalFixture, volume: str, request: dict[str, Any]
) -> dict[str, Any]:
    """Call public policy/collection APIs as the genuinely registered source identity."""
    if (
        request.get("operation") == "plan"
        and os.environ.get("MYCELIAL_PLAN_FAULT_DIAGNOSTIC") == "1"
    ):
        request = {**request, "diagnosePlanningFault": True}
    result = journal._run(
        *_arguments(
            journal, volume, condition_worker=request.get("operation") in _DECISION_OPERATIONS
        ),
        content=json.dumps(request),
        check=False,
    )
    interrupted = any(
        request.get(key)
        for key in (
            "interruptBeforeTerminal",
            "interruptAfterRemovalTerminal",
            "interruptAfterAccountingIntent",
            "interruptAfterActionIntent",
        )
    )
    allowed = {0, 7, 8} if interrupted else {0, 7}
    if result.returncode not in allowed:
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 1048576:
        raise RuntimeError("collection_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("collection_fixture_invalid_response")
    return value


@dataclass
class CollectionActor:
    """Name exactly one disposable source process/container, never custody or PostgreSQL."""

    journal: RecoveryJournalFixture
    name: str
    process: subprocess.Popen[str]

    def kill(self) -> None:
        """Kill this actor before releasing its SQL gate; its client cannot send COMMIT."""
        self.journal._run("rm", "--force", self.name, check=False)
        try:
            self.process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate(timeout=5)


@contextmanager
def collection_actor(
    journal: RecoveryJournalFixture, volume: str, request: dict[str, Any]
) -> Iterator[CollectionActor]:
    """Start an interruptible genuine source SDK call without acknowledging its outcome."""
    name = "mycelial-collection-actor-" + uuid4().hex
    arguments = _arguments(journal, volume)
    arguments[1:1] = ["--name", name]
    process = subprocess.Popen(
        [journal.engine, *arguments],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    actor = CollectionActor(journal, name, process)
    try:
        if process.stdin is None:
            raise RuntimeError("collection_fixture_missing_pipe")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()
