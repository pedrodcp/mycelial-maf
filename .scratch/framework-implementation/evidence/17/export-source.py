"""Export public source, linked handoff documents and synthetic fixtures for the VM."""

import tarfile

SOURCE_PATHS = (
    "src", "tests", "tools", "docs", "deploy", "integrations", ".github",
    ".scratch/framework", ".scratch/framework-implementation", "pyproject.toml",
    "uv.lock", "README.md", "CONTRIBUTING.md", "GLOSSARY.md", "AGENTS.md",
)


def source_entry(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
    """Keep interpreter caches out; runtime state and credentials are never selected."""
    if "__pycache__" in member.name or member.name.endswith(".pyc"):
        return None
    return member


with tarfile.open("/tmp/mycelial-current.tar.gz", "w:gz") as archive:
    for path in SOURCE_PATHS:
        archive.add(path, filter=source_entry)
