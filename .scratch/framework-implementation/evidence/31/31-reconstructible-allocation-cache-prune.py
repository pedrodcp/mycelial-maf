"""Remove six pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'uji0uuob1zi5kxr3dpgr33nii', 'ovdgn403dq6ttqt5k7qcnu4nd', 'qprmjukhw3fvk7eyy7xfknc07', 'n1zlgt5374u8eu1amqup28v7e', 'issrm7ebczfg4xf9gilq7zyab', 'ipk329p3v5ftbgpi2prj9b6lq'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 6
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=20)
    assert r['LastUsedAt'] in {'21 hours ago','22 hours ago','23 hours ago','24 hours ago'}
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
