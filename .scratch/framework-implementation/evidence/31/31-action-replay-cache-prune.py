"""Remove six pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'zbhjpmn195a10ejqgtcfwuy0q', '0ys2gcsu7rcw8rsukyyu1qa2j', 'zbpjkrd8ivi9fref9ej8ca2ua', 'xqzjk0lcat6qsr6zvgot1p44d', 'wecvmfy8js8vq11845fdyi43h', '74nko70rrhnzl7zp2c64ek3oo'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 6
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=17)
    assert r['LastUsedAt'].endswith(' hours ago') and int(r['LastUsedAt'].split()[0]) >= 17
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
print('Image IDs unchanged; only exact build-cache IDs pruned. Test containers/volumes may naturally change during the concurrent tracer.',flush=True)
print(run('df','-h','/'),flush=True)
