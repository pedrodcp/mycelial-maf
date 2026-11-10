"""Collect only public validation outputs, never VM credentials or runtime state."""

import hashlib
import json
import os
import tarfile
from pathlib import Path

build = Path("build")
selected = set(build.glob("*results.xml"))
selected.update(build.glob("19-*.log"))
selected.update(build.glob("19-*.json"))
selected.update(build.glob("19-*.xml"))
selected.update(build.glob("*image-manifest.json"))
selected.update(Path("dist").glob("mycelial*"))
archive_path = Path("/tmp/mycelial19-linux-evidence.tar.gz")
with tarfile.open(archive_path, "w:gz") as archive:
    for source in sorted(selected):
        if source.is_file():
            archive.add(source, arcname=source.as_posix())
print(
    json.dumps(
        {
            "archive": str(archive_path),
            "files": len(selected),
            "sha256": hashlib.sha256(archive_path.read_bytes()).hexdigest(),
            "cpus": os.cpu_count(),
        }
    )
)
