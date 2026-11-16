"""Remove eight verified old, unused framework pip build layers; preserve images/data."""

import json
import subprocess

SELECTED = {
    'srpwajcine9a8lnzm929irqrj', '4mj9h5otpfn6v9rv9te26g22u',
    '5mi4ph49jgefrwdf4r4rvsiw3', 'fephiyaawhaqp4g3q4ar1snv2',
    '46piemo1zeg0dvuvn94ykxfut', 'gc4p76i8q8jpeopvopebc3a9e',
    'rfs67zekrid4k3keev9nvte16', 'iyacxtpxpewrr7s9r9noz83e2',
}
result = subprocess.run(
    ['docker', 'buildx', 'du', '--format', 'json'], capture_output=True,
    text=True, check=True, timeout=30,
)
rows = [json.loads(line) for line in result.stdout.splitlines()]
selected = [row for row in rows if row['ID'] in SELECTED]
assert len(selected) == len(SELECTED)
for row in selected:
    assert row['Reclaimable'] is True and row['Shared'] is False
    assert row['Type'] == 'regular' and 'days ago' in row['LastUsedAt']
    assert row['CreatedAt'].startswith('2026-11-13 ')
    assert row['Description'].startswith(
        'mount / from exec /bin/sh -c python -m pip install --no-index '
        '--find-links=/wheels --require-hashes --no-cache-dir -r /requirements.txt'
    )
for row in selected:
    subprocess.run(
        ['docker', 'buildx', 'prune', '--force', '--filter', 'id=' + row['ID']],
        capture_output=True, text=True, check=True, timeout=60,
    )
    print(json.dumps({
        key: row[key] for key in ('ID', 'CreatedAt', 'LastUsedAt', 'Size')
    }), flush=True)
subprocess.run(['df', '-h', '/'], check=True)
