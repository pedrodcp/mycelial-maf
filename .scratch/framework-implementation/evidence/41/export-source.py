"""Export public source without runtime files or macOS metadata sidecar files."""

from pathlib import PurePosixPath
import tarfile

ROOTS = (
    "src", "tests", "tools", "docs", "deploy", "integrations", "examples", "pyproject.toml",
    "uv.lock", "README.md", "CONTRIBUTING.md", "GLOSSARY.md", "AGENTS.md",
)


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
    for root in ROOTS:
        archive.add(root, filter=public_source)
