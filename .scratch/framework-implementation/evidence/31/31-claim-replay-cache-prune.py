"""Remove five pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'dc63iz3moxzwzlsucikkd9ydg', 'mlxltduursxhiwql6j36onvbe', 'tjsgwyta0a2zwteesh6be1zp7', 'kzwoa0e7mb51rtj4c9v9ug6wu', '50qwfn34em4qnck1pbo8icedh'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 5
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=19)
    assert r['LastUsedAt'] in {'20 hours ago','21 hours ago','22 hours ago'}
    assert r['Description'].startswith('mount / from exec /bin/sh -c python -m pip install --no-index --find-links=/wheels --require-hashes --no-cache-dir -r /requirements.txt')

def inventory():
    return tuple(set(run(*args).splitlines()) for args in [
        ('docker','image','ls','--all','--quiet'),
        ('docker','ps','--all','--quiet'),
        ('docker','volume','ls','--quiet'),
    ])
before = inventory()
print(run('df','-h','/'), flush=True)
for r in selected:
    run('docker','buildx','prune','--force','--filter','id='+r['ID'])
    print(json.dumps({k:r[k] for k in ['ID','CreatedAt','LastUsedAt','Size']}),flush=True)
assert inventory() == before
print('Images, containers and volumes unchanged',flush=True)
print(run('df','-h','/'),flush=True)
