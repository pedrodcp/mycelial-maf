"""Bind exported execution sources to the installed wheel used by qualification."""

import hashlib
import json
from pathlib import Path

import mycelial

package = Path(mycelial.__file__).parent
paths = [
    "services/recovery.py", "services/requester.py", "services/workers.py",
    "services/cancellation.py", "services/database.py", "services/operator.py",
    "services/http.py", "services/worker_client.py", "services/worker_cli.py",
    "services/migrations/versions/v0013.py", "worker_channel.py", "trusted_process.py",
    "launcher_jobs.py", "cli.py",
]
records = []
for name in paths:
    source = hashlib.sha256((Path("src/mycelial") / name).read_bytes()).hexdigest()
    installed = hashlib.sha256((package / name).read_bytes()).hexdigest()
    records.append({"path": name, "sourceSha256": source, "installedSha256": installed})
assert all(row["sourceSha256"] == row["installedSha256"] for row in records)
print(json.dumps(records, indent=2))
