"""Bind public exported source and contract resources to the installed qualification wheel."""

import hashlib
import json
import platform
import ssl
import sys
from pathlib import Path

import mycelial

root = Path("src/mycelial")
package = Path(mycelial.__file__).parent
entries = []
for source in sorted(root.rglob("*.py")):
    relative = source.relative_to(root)
    entries.append({"path": str(relative), "sourceSha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                    "installedSha256": hashlib.sha256((package / relative).read_bytes()).hexdigest()})
for name in ("protocol.schema.json", "reference-limits.json"):
    entries.append({"path": name,
                    "sourceSha256": hashlib.sha256((Path("docs/contracts/v1") / name).read_bytes()).hexdigest(),
                    "installedSha256": hashlib.sha256((package / name).read_bytes()).hexdigest()})
assert all(entry["sourceSha256"] == entry["installedSha256"] for entry in entries)
print(json.dumps({"python": sys.version, "platform": platform.platform(), "openssl": ssl.OPENSSL_VERSION,
                  "sourceMatchesInstalled": True, "files": entries}, indent=2))
