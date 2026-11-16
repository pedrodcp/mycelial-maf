"""Remove eight explicit old unused pip cache layers; preserve images and test data."""

import json
import subprocess

SELECTED = {
    "gui7qehhldhq2h5wr8st0umga", "nnhr4hini5yr58dhxuxlrkbe9",
    "olzuyceh0k9g3q3q3d3abj382", "70khcji06joyy3smmdqjwchon",
    "y01lsm0ge4mtsh60ihm8ckvfx", "uj0bspyimlpyfbdvbmb0glaek",
    "oih0a2ygtgzsro7azurbvrowx", "jhrg3rdeo92dr3vvyovlcgrep",
}
# Verify the complete pinned inventory before deleting even one build-cache item.
result = subprocess.run(
    ["docker", "buildx", "du", "--format", "json"],
    capture_output=True, text=True, check=True, timeout=30,
)
rows = [json.loads(line) for line in result.stdout.splitlines()]
selected = [row for row in rows if row["ID"] in SELECTED]
assert len(selected) == len(SELECTED)
for row in selected:
    assert row["Reclaimable"] is True and row["Shared"] is False
    assert row["Mutable"] is False and row["Type"] == "regular"
    assert row["CreatedAt"].startswith(("2026-11-16 08:", "2026-11-16 09:"))
    assert row["LastUsedAt"] in {"9 hours ago", "10 hours ago", "11 hours ago"}
    assert row["Description"].startswith(
        "mount / from exec /bin/sh -c python -m pip install --no-index "
        "--find-links=/wheels --require-hashes --no-cache-dir -r /requirements.txt"
    )
subprocess.run(["df", "-h", "/"], check=True)
for row in selected:
    subprocess.run(
        ["docker", "buildx", "prune", "--force", "--filter", "id=" + row["ID"]],
        capture_output=True, text=True, check=True, timeout=60,
    )
    print(json.dumps({key: row[key] for key in ("ID", "CreatedAt", "LastUsedAt", "Size")}), flush=True)
subprocess.run(["df", "-h", "/"], check=True)
