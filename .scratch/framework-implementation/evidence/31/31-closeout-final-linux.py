"""Run every selected restore/recovery module locally with two bounded workers."""
import concurrent.futures
import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

config=json.loads(Path('/tmp/31-closeout-final-linux-config.json').read_text())
env=os.environ.copy()
env.update(config['environment'])
root=Path.cwd()
lock=threading.Lock()
results=[]
def run_module(module):
    name=Path(module).stem.removeprefix('test_')
    log=Path('/tmp/31-closeout-final-linux-'+name+'.log')
    junit=Path('/tmp/31-closeout-final-linux-'+name+'.xml')
    argv=['.venv/bin/python','-m','pytest',module,'-vv','--tb=short','--no-showlocals','--junitxml='+str(junit)]
    if module.endswith('test_restore_disk_loss.py'):
        argv.append('-s')
    start=time.monotonic()
    at=datetime.datetime.now(datetime.UTC).isoformat()
    with log.open('wb') as output:
        result=subprocess.run(argv,env=env,stdout=output,stderr=subprocess.STDOUT)
    item={'module':module,'argv':argv,'startedAt':at,'seconds':round(time.monotonic()-start,3),'exitCode':result.returncode,'log':str(log),'junit':str(junit)}
    with lock:
        results.append(item)
        with Path('/tmp/31-closeout-final-linux-progress.jsonl').open('a') as output:
            output.write(json.dumps(item)+'\n')
        print(json.dumps(item),flush=True)
    return item
# Run the explicit disk-loss gate first, then all remaining modules. Independent
# fixture resources are UUID-owned; two processes fit the existing4CPU/5.8GiB VM.
first='tests/integration/test_restore_disk_loss.py'
run_module(first)
modules=[m for m in config['modules'] if m!=first]
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
    list(executor.map(run_module,modules))
Path('/tmp/31-closeout-final-linux-results.json').write_text(json.dumps({'configuration':config,'results':results},indent=2)+'\n')
sys.exit(0 if all(r['exitCode']==0 for r in results) else 1)
