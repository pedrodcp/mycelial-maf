"""Export only selected public qualification reports, never fixture runtime/credentials."""

import hashlib
import json
import tarfile
from pathlib import Path

names = [
    "20-service-build.log", "20-restricted-build.log", "20-decisions.log", "20-decisions.xml",
    "20-restricted.log", "20-restricted.xml", "20-policy.log", "20-policy.xml",
    "20-workers.log", "20-workers.xml", "20-linux-quality.log", "20-linux-quality.xml",
    "20-linux-build.log", "20-linux-runtime-manifest.log", "20-final-exit-codes.json",
    "service-image-manifest.json", "restricted-image-manifest.json",
    "20-decisions-initial.log", "20-decisions-initial.xml",
    "20-decisions-four-cases.log", "20-decisions-four-cases.xml",
    "20-decisions-before-delayed-assertion.log", "20-decisions-before-delayed-assertion.xml",
    "20-restricted-initial.log", "20-restricted-initial.xml",
]
artifacts = {
    path.name: hashlib.sha256(path.read_bytes()).hexdigest()
    for path in sorted(Path("dist").iterdir()) if path.suffix in {".whl", ".gz"}
}
Path("build/20-linux-build-artifacts.json").write_text(json.dumps(artifacts, indent=2) + "\n")
names.append("20-linux-build-artifacts.json")
with tarfile.open("/tmp/mycelial20-evidence.tar.gz", "w:gz") as archive:
    for name in names:
        path = Path("build") / name
        if path.is_file():
            archive.add(path, arcname=name)
print(json.dumps({"reportsSelected": len(names), "artifacts": artifacts}, indent=2))
