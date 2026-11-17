"""Remove eight pinned old unused pip cache entries; preserve all images and data."""
import json
import subprocess
from datetime import UTC, datetime, timedelta

selected_ids = {'0nx6nk9l6pplwq3sa49ybx724', 'lltgnmbmzcv2xgzkiirhzsvuo', 'cdin1j5psxxlzq9dzngcpoqpt', 'brgns6vl6bb0o1918dcyevg31', 'x0hllfhwky7u59inieoaswqdn', 'q57pqdgev2rw41v6x76jce5pk', 'szcvs3qtpzvy0aluegx5a6mps', 'o7nxxykwqx8wdykpd4yq4p0zy'}
def run(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=60).stdout
rows = [json.loads(line) for line in run('docker','buildx','du','--format','json').splitlines()]
selected = [r for r in rows if r['ID'] in selected_ids]
assert len(selected) == 8
for r in selected:
    assert r['Reclaimable'] is True and r['Shared'] is False and r['Mutable'] is False
    assert r['Type'] == 'regular'
    created = datetime.fromisoformat(r['CreatedAt'].split(' +')[0]).replace(tzinfo=UTC)
    assert datetime.now(UTC) - created > timedelta(hours=20)
    assert r['LastUsedAt'] in {'22 hours ago','23 hours ago','24 hours ago','25 hours ago'}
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
