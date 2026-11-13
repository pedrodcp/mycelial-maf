"""Prune explicit old, reclaimable compatibility pip-layer cache IDs only."""
import json
import re
import subprocess

result = subprocess.run(['docker','buildx','du','--format','json'], capture_output=True, text=True, check=True, timeout=30)
selected = []
for line in result.stdout.splitlines():
    row = json.loads(line)
    if (row['CreatedAt'].startswith('2026-11-12 ') and row['Reclaimable'] is True
        and row['Shared'] is False and row['Type'] == 'regular'
        and row['Description'].startswith('mount / from exec /bin/sh -c python -m pip install --no-index --find-links=/wheels --require-hashes --no-cache-dir -r /requirements.txt')
        and re.fullmatch('[a-z0-9]{25}', row['ID'])):
        selected.append(row)
selected.sort(key=lambda row: row['CreatedAt'])
for row in selected[:24]:
    subprocess.run(['docker','buildx','prune','--force','--filter','id='+row['ID']], capture_output=True, text=True, check=True, timeout=60)
    print(json.dumps({'prunedBuildCacheId':row['ID'],'createdAt':row['CreatedAt'],'size':row['Size']}), flush=True)
subprocess.run(['df','-h','/'], check=True)
