"""Remove twelve pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'s1mfdmwlzhuq0lz6omf2lpcsw','cotr0o5gt85n3q9z6cskvwbxf','y9rjjmms3b5bzzxo4dyiayyv3','6pjrxmm8nyv2f4xyh3iut4yf1','7aonm2u3s9gontiwugwiw4dcj','w3hgi6qe894qx2yvieh2knteo','k377no1jumekuf6v5hjryxuxw','pappk764jrp9gl8j930hz9lsx','w21tnbsk2xahi84aa40g5ovfz','ndpqxky7co2bsk08bm4urfozi','sd49qq0sxjqo46ifh9whdyqn2','sokwo5ywe8g28yy77o9eslh6b'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 12
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=1)
    assert r['LastUsedAt'].endswith(' hours ago') and int(r['LastUsedAt'].split()[0]) >= 1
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
print('Image IDs unchanged; only twelve exact unused/unshared/immutable build-cache IDs pruned. No container or volume removal commands used.',flush=True)
print(run('df','-h','/'),flush=True)
