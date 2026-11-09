"""Capture exact independent cohort exit codes rather than infer them from summaries."""
import json
import subprocess
from pathlib import Path

root = Path.home() / 'mycelial-qualification/src/scheduling'
results = {}
for cohort in ('workers', 'work', 'goals', 'restricted'):
    with (root / 'build' / (cohort + '-run.txt')).open('w') as output:
        result = subprocess.run(
            ['bash', '/tmp/mycelial-scheduling-run-linux.sh', cohort],
            cwd=root, stdout=output, stderr=subprocess.STDOUT, timeout=600, check=False,
        )
    results[cohort] = result.returncode
    (root / 'build/regression-exit-codes.json').write_text(json.dumps(results, indent=2) + '\n')
    print(cohort, 'exit', result.returncode, flush=True)
raise SystemExit(int(any(results.values())))
