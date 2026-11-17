"""Rerun only failed case identities serially after the complete pinned cohort.

Initial failures remain authoritative evidence. A rerun does not turn the
original run green or establish why a case failed.
"""
from pathlib import Path
from datetime import UTC, datetime
import json
import os
import subprocess
import time
import xml.etree.ElementTree as ET

result_file = Path('/tmp/31-closeout-final-linux-results.json')
wait_started = time.monotonic()
while not result_file.exists():
    if time.monotonic() - wait_started > 10800:
        raise SystemExit('full_cohort_not_terminal_within_diagnostic_wait')
    time.sleep(5)
report = json.loads(result_file.read_text())
env = os.environ.copy()
env.update(report['configuration']['environment'])
selected = []
for row in report['results']:
    cases = [case for case in ET.parse(row['junit']).iter('testcase')
             if case.find('failure') is not None or case.find('error') is not None]
    if cases:
        selected.append((row['module'], list(dict.fromkeys(row['module'] + '::' + case.attrib['name'] for case in cases))))
assert sum(len(cases) for _, cases in selected) <= 15, 'too_many_failures_for_focused_diagnostics'
results = []
for module, cases in selected:
    stem = Path(module).stem.removeprefix('test_')
    log = Path('/tmp/31-closeout-serial-' + stem + '.log')
    junit = Path('/tmp/31-closeout-serial-' + stem + '.xml')
    assert not log.exists() and not junit.exists(), 'do_not_overwrite_diagnostic_evidence'
    argv = ['.venv/bin/python', '-m', 'pytest', *cases, '-vv', '--tb=short', '--no-showlocals', '--junitxml=' + str(junit)]
    start = time.monotonic()
    at = datetime.now(UTC).isoformat()
    with log.open('wb') as output:
        process = subprocess.run(argv, env=env, stdout=output, stderr=subprocess.STDOUT)
    result = {'module': module, 'cases': cases, 'argv': argv, 'startedAt': at,
              'seconds': round(time.monotonic() - start, 3), 'exitCode': process.returncode,
              'log': str(log), 'junit': str(junit)}
    results.append(result)
    print(json.dumps(result), flush=True)
Path('/tmp/31-closeout-serial-results.json').write_text(json.dumps({
    'purpose': 'Serial diagnostics only; preserve the complete initial run and every failure. No code/image/test changes.',
    'workers': 1, 'environment': report['configuration']['environment'], 'results': results,
    'rootCauseEstablished': False,
}, indent=2) + '\n')
raise SystemExit(0 if all(row['exitCode'] == 0 for row in results) else 1)
