"""Measure trusted candidate-plan metadata and scoped JIT-off diagnostic behavior."""
import sys
import time
import threading
import runpy
from pathlib import Path
sys.path.insert(0,str(Path.cwd()))
from sqlalchemy import text
from mycelial.services.retention_client import RetentionClient
from mycelial.services.retention import RetentionStore
from mycelial.services.pagination import PageQuery
from mycelial.services.wire import PageRequest
import tests.integration.test_retention_cleanup_postgres as module

original_test=module.test_maintenance_progress_and_owner_pagination_reach_later_candidates
original_preview=RetentionClient.preview
context={}

def diagnostic_test(retained_owner):
    e=retained_owner
    context['e']=e
    pg=next(name for name in e.fixture.containers if name.startswith('mycelial-identity-pg-'))
    identifier=e.fixture.docker('inspect','--format','{{.Id}}',pg).strip()
    root=Path('/sys/fs/cgroup/system.slice')/('docker-'+identifier+'.scope')
    stopped=threading.Event()
    samples=[]
    def sample():
        while not stopped.wait(0.1):
            try:
                current=int((root/'memory.current').read_text())
                peak=int((root/'memory.peak').read_text())
                samples.append((current,peak))
            except (OSError,ValueError):
                pass
    thread=threading.Thread(target=sample,daemon=True)
    with e.operator.begin() as connection:
        sql=connection.execute(text("SELECT prosrc FROM pg_proc WHERE oid='control.retention_candidates()'::regprocedure")).scalar_one()
        plan=connection.execute(text('EXPLAIN (FORMAT JSON) '+sql)).scalar_one()[0]
        nodes=[]
        def walk(node):
            nodes.append(node.get('Node Type'))
            for child in node.get('Plans',[]): walk(child)
        walk(plan['Plan'])
        print('DEBUG-29-JIT original_plan',{'total_cost':plan['Plan'].get('Total Cost'),'jit':plan.get('JIT'),'node_count':len(nodes),'hash_nodes':sum('Hash' in (n or '') for n in nodes),'sort_nodes':nodes.count('Sort'),'jit_setting':connection.execute(text('SHOW jit')).scalar_one()},flush=True)
        connection.execute(text('ALTER FUNCTION control.retention_candidates() SET jit=off'))
        print('DEBUG-29-JIT scoped_function_setting_applied',flush=True)
    thread.start()
    started=time.monotonic()
    try:
        original_test(e)
        print('DEBUG-29-JIT public_scenario',round(time.monotonic()-started,3),'ok',flush=True)
    finally:
        stopped.set();thread.join(timeout=2)
        print('DEBUG-29-JIT memory_summary',{'samples':len(samples),'min_current':min((s[0] for s in samples),default=None),'max_current':max((s[0] for s in samples),default=None),'max_peak':max((s[1] for s in samples),default=None)},flush=True)
        context.clear()
module.test_maintenance_progress_and_owner_pagination_reach_later_candidates=diagnostic_test

def preview(self,page=None):
    e=context['e']
    started=time.monotonic()
    result=original_preview(self,page)
    print('DEBUG-29-JIT public_preview',round(time.monotonic()-started,3),'count',len(result['items']),'has_cursor',bool((page or PageRequest()).cursor),flush=True)
    started=time.monotonic()
    direct=RetentionStore(e.store.store).preview(e.identity,PageQuery(page or PageRequest()))
    print('DEBUG-29-JIT exact_direct_preview',round(time.monotonic()-started,3),'count',len(direct['items']),flush=True)
    return result
RetentionClient.preview=preview
runpy.run_path('.scratch/framework-implementation/evidence/29/sql-diagnostic.py',run_name='__main__')
