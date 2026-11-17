"""Record exact local static-check commands and elapsed times for the PR."""
from datetime import UTC, datetime
from pathlib import Path
import json
import os
import subprocess
import time

checks = {
    'lint': ['.venv/bin/ruff', 'check', 'src', 'tests', 'tools'],
    'format': ['.venv/bin/ruff', 'format', '--check', 'src', 'tests', 'tools'],
    'mypy': ['.venv/bin/mypy'],
    'imports': ['.venv/bin/python', 'tools/check_imports.py'],
    'lock': ['.venv/bin/uv', 'lock', '--check', '--offline'],
    'contracts': ['.venv/bin/python', 'docs/contracts/v1/verify_spec.py'],
}
env = os.environ.copy()
env['UV_CACHE_DIR'] = '.runtime/uv-cache'
rows = []
for name, argv in checks.items():
    log = Path('/tmp/31-closeout-timed-' + name + '.log')
    assert not log.exists(), 'do_not_overwrite_evidence'
    at = datetime.now(UTC).isoformat()
    start = time.monotonic()
    with log.open('wb') as output:
        process = subprocess.run(argv, env=env, stdout=output, stderr=subprocess.STDOUT)
    row = {'check': name, 'argv': argv, 'cwd': str(Path.cwd()),
           'environment': {'UV_CACHE_DIR': '.runtime/uv-cache'}, 'startedAt': at,
           'seconds': round(time.monotonic() - start, 3), 'exitCode': process.returncode, 'log': str(log)}
    rows.append(row)
    print(json.dumps(row), flush=True)
Path('/tmp/31-closeout-timed-static-results.json').write_text(json.dumps({'reason': 'Explicit final PR command/duration recording; no application changes since 091cf44.', 'results': rows}, indent=2) + '\n')
raise SystemExit(0 if all(row['exitCode'] == 0 for row in rows) else 1)
