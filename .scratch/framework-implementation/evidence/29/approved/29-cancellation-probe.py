"""Emit only timing, fixed decisions/reasons and numeric original-clock relationships."""
import sys
import time
import runpy
from pathlib import Path
from datetime import UTC,datetime
from uuid import UUID
sys.path.insert(0,str(Path.cwd()))
from sqlalchemy import text
from mycelial.services.work_client import WorkClient
import tests.integration.test_cancellation_postgres as module

request_original=module.request_with_disclosure
deliver_original=WorkClient.deliver
decided_original=module.decided
context={}

def remaining(message):
    now=datetime.now(UTC)
    return {key:round((datetime.fromisoformat(message['payload'][key])-now).total_seconds(),3) for key in ('acceptBy','inputDueBy','completeBy')}

def snapshot(e,request,phase):
    with e.operator.connect() as connection:
        row=connection.execute(text("SELECT decision->>'decision' AS decision,decision->'decline'->>'code' AS decline_code,task_id IS NOT NULL AS has_task,EXTRACT(EPOCH FROM clock_timestamp()-received_at)::float AS received_age_seconds,EXTRACT(EPOCH FROM accept_ends_at-clock_timestamp())::float AS accept_remaining_seconds,EXTRACT(EPOCH FROM (terms->>'inputDueBy')::timestamptz-clock_timestamp())::float AS input_remaining_seconds,EXTRACT(EPOCH FROM (terms->>'completeBy')::timestamptz-clock_timestamp())::float AS complete_remaining_seconds,EXTRACT(EPOCH FROM accept_ends_at-CAST(:original AS timestamptz))::float AS stored_accept_minus_original_seconds FROM control.work_requests WHERE request_id=:request"),{'request':request,'original':context['message']['payload']['acceptBy']}).mappings().one_or_none()
        print('DEBUG-29-CANCEL stored_clock',phase,dict(row) if row else None,flush=True)

def request_with_disclosure(e,*args,**kwargs):
    started=time.monotonic()
    result=request_original(e,*args,**kwargs)
    context.update(e=e,message=result[0])
    print('DEBUG-29-CANCEL request_with_disclosure',round(time.monotonic()-started,3),'remaining',remaining(result[0]),flush=True)
    return result
module.request_with_disclosure=request_with_disclosure

def deliver(self,*args,**kwargs):
    if self is not getattr(context.get('e'), 'client',None): return deliver_original(self,*args,**kwargs)
    print('DEBUG-29-CANCEL before_deliver','remaining',remaining(context['message']),flush=True)
    started=time.monotonic()
    result=deliver_original(self,*args,**kwargs)
    print('DEBUG-29-CANCEL deliver',round(time.monotonic()-started,3),'state',result.get('state'),flush=True)
    snapshot(context['e'],UUID(context['message']['payload']['requestId']),'after_deliver')
    return result
WorkClient.deliver=deliver

def decided(e,request):
    started=time.monotonic()
    result=decided_original(e,request)
    print('DEBUG-29-CANCEL decided',round(time.monotonic()-started,3),'decision',result.get('decision'),'decline_code',result.get('decline',{}).get('code'),'has_task','taskRef' in result,flush=True)
    snapshot(e,request,'after_decided')
    if 'taskRef' not in result:
        for _ in range(3):
            time.sleep(0.5)
            fresh=e.client.request(request)
            print('DEBUG-29-CANCEL same_request_poll','decision',fresh.get('decision'),'decline_code',fresh.get('decline',{}).get('code'),'has_task','taskRef' in fresh,flush=True)
        snapshot(e,request,'after_warm_polls')
    return result
module.decided=decided
runpy.run_path('.scratch/framework-implementation/evidence/29/sql-diagnostic.py',run_name='__main__')
