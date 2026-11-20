"""Export tracked source and contract inputs without untracked runtime files."""

import subprocess
import tarfile
from pathlib import PurePosixPath

TRACKED_FILES = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")


def public_source(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
    """Select code, contracts, and synthetic fixtures without caches or metadata sidecars."""
    parts = PurePosixPath(member.name).parts
    if (
        "__pycache__" in parts
        or member.name.endswith(".pyc")
        or any(part.startswith("._") for part in parts)
    ):
        return None
    return member


with tarfile.open("/tmp/mycelial-ticket41-current.tar.gz", "w:gz") as archive:
    for filename in TRACKED_FILES:
        if filename:
            archive.add(filename, filter=public_source, recursive=False)
