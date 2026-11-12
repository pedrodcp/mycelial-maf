"""Temporary metadata-only probes around the exact synthetic pagination seam."""
import sys
import time
import threading
import runpy
from pathlib import Path
from contextlib import asynccontextmanager
sys.path.insert(0,str(Path.cwd()))
import httpx2
from sqlalchemy import text
from mycelial.identity._http import IdentityHttp
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.retention_client import RetentionClient
from mycelial.services.retention import RetentionStore, PREVIEW_SQL
from mycelial.services.pagination import PageQuery
from mycelial.services.wire import PageRequest
from mycelial.services.settings import ServiceFault
import tests.integration.test_retention_cleanup_postgres as module

original_test=module.test_maintenance_progress_and_owner_pagination_reach_later_candidates
original_preview=RetentionClient.preview
original_request=IdentityHttp.request
original_stream=httpx2.AsyncClient.stream
context={}

def diagnostic_test(retained_owner):
    context['e']=retained_owner
    try:
        return original_test(retained_owner)
    finally:
        context.clear()
module.test_maintenance_progress_and_owner_pagination_reach_later_candidates=diagnostic_test

@asynccontextmanager
async def stream(self,*args,**kwargs):
    try:
        async with original_stream(self,*args,**kwargs) as response:
            yield response
    except Exception as exc:
        print('DEBUG-29-PAGE http_exception_type',type(exc).__name__,flush=True)
        raise
httpx2.AsyncClient.stream=stream

def request(self,*args,**kwargs):
    started=time.monotonic()
    try:
        return original_request(self,*args,**kwargs)
    except IdentityUnavailable as exc:
        code=str(exc)
        safe=code if code in {'identity_deadline_elapsed','identity_connection_capacity','identity_transport_closed','identity_endpoint_unavailable','identity_response_invalid','identity_response_limit','identity_resolution_failed'} else 'other'
        print('DEBUG-29-PAGE identity_failure',round(time.monotonic()-started,3),safe,flush=True)
        raise
IdentityHttp.request=request

def preview(self,page=None):
    e=context['e']
    stopped=threading.Event()
    snapshots=[]
    def sample():
        while not stopped.wait(0.1):
            with e.operator.connect() as connection:
                rows=connection.execute(text("SELECT state,wait_event_type,wait_event,round(EXTRACT(EPOCH FROM clock_timestamp()-query_start)::numeric,3) AS age_seconds,cardinality(pg_blocking_pids(pid)) AS blocker_count,CASE WHEN query ILIKE '%storage_usage%' THEN 'storage_usage' WHEN query ILIKE '%cleanup_expired_payloads%' THEN 'retention_cleanup' WHEN query ILIKE '%retention_candidates%' THEN 'retention_candidates' ELSE 'other' END AS query_class FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND state<>'idle' ORDER BY query_start")).mappings().all()
                snapshots.append([dict(row) for row in rows])
    thread=threading.Thread(target=sample,daemon=True)
    thread.start()
    started=time.monotonic()
    try:
        result=original_preview(self,page)
        print('DEBUG-29-PAGE public_preview',round(time.monotonic()-started,3),'ok','has_cursor',bool((page or PageRequest()).cursor),flush=True)
        return result
    except ServiceFault as fault:
        print('DEBUG-29-PAGE public_preview',round(time.monotonic()-started,3),fault.code,flush=True)
        if fault.code!='temporarily_unavailable':
            raise
        print('DEBUG-29-PAGE wait_samples',snapshots,flush=True)
        query=PageQuery(page or PageRequest())
        slow=False
        for _ in range(3):
            started=time.monotonic()
            try:
                result=RetentionStore(e.store.store).preview(e.identity,query)
            except Exception as exc:
                print('DEBUG-29-PAGE direct_preview',round(time.monotonic()-started,3),type(exc).__name__,getattr(exc,'code',None),flush=True)
                slow=True
            else:
                elapsed=time.monotonic()-started
                slow=slow or elapsed>0.5
                print('DEBUG-29-PAGE direct_preview',round(elapsed,3),'ok','count',len(result['items']),flush=True)
        if slow:
            store=RetentionStore(e.store.store)
            with e.pools.ordinary.begin() as connection:
                after=store._preview_after(e.identity,query)
                started=time.monotonic()
                try:
                    plan=connection.execute(text('EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF, SUMMARY ON) '+PREVIEW_SQL),{'after_kind':after[0],'after_key':after[1],'limit':query.page.limit+1}).scalar_one()[0]
                    print('DEBUG-29-PAGE explain_summary',{'elapsed':round(time.monotonic()-started,3),'planning_ms':plan.get('Planning Time'),'execution_ms':plan.get('Execution Time'),'jit':plan.get('JIT'),'total_cost':plan.get('Plan',{}).get('Total Cost')},flush=True)
                except Exception as exc:
                    print('DEBUG-29-PAGE explain_failure',type(exc).__name__,getattr(getattr(exc,'orig',None),'sqlstate',None),flush=True)
        raise
    finally:
        stopped.set()
        thread.join(timeout=2)
RetentionClient.preview=preview
runpy.run_path('.scratch/framework-implementation/evidence/29/sql-diagnostic.py',run_name='__main__')
