"""Remove six pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'v0txdci6u8s09nsfa110zanip','8ikbg3zpk5lbqxwbgva1iw8ct','w599edv2gfkfh9po7lhz80kto','z7m9ma9i4xhfbvpweycau3rng','pprw5nhdch36nasxb4jsmnw88','8v80xjustlonwv4j7r87hzk1v'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 6
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=5)
    assert r['LastUsedAt'].endswith(' hours ago') and int(r['LastUsedAt'].split()[0]) >= 5
    assert r['Description'].startswith('mount / from exec /bin/sh -c python -m pip install --no-index --find-links=/wheels --require-hashes --no-cache-dir -r /requirements.txt')

def inventory():
    return tuple(set(run(*args).splitlines()) for args in [
        ('docker','image','ls','--all','--quiet'),
    ])
before = inventory()
print(run('df','-h','/'), flush=True)
for r in selected:
    run('docker','buildx','prune','--force','--filter','id='+r['ID'])
    print(json.dumps({k:r[k] for k in ['ID','CreatedAt','LastUsedAt','Size']}),flush=True)
assert inventory() == before
print('Image IDs unchanged; only six exact unused/unshared/immutable build-cache IDs pruned. No container or volume removal commands used.',flush=True)
print(run('df','-h','/'),flush=True)
