"""Install both reference capability handlers and write their worker catalog.

An operator runs this once per providing agent. The module files are copied
unchanged into a private install directory, and each catalog entry binds the
exact pinned contract reference, the contract's own input/output schemas and the
SHA-256 of the installed script. Peers then select only the immutable contract;
they never choose a script, command or profile.

    python -m examples.reference_apps.catalog /protected/reference-handlers

prints the catalog path. Register each printed ``handlerRef`` body with
``mycelial definition register --kind custom_handler`` and activate it before use.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any

from examples.reference_apps.contracts import load_reference_contracts
from mycelial.policy import definition_reference

MODULES = {"profile.csv": "csv_profile.py", "checksum.bytes": "byte_checksum.py"}
SOURCE = Path(__file__).resolve().parent
# The operator-selected development launch profile (see docs/toolchain/workers.md).
TRUSTED_LAUNCH_PROFILE = {"name": "trusted-python", "version": "1", "sha256": "a" * 64}


def _install(script: Path, content: bytes) -> None:
    """Write one operator-owned, private, non-symlink handler file."""
    descriptor = os.open(script, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "wb") as target:
        target.write(content)
    script.chmod(0o600)


def reference_catalog(
    directory: Path, *, launch_profile: dict[str, str] | None = None
) -> dict[str, Any]:
    """Install both handlers under ``directory`` and return the catalog document."""
    if not directory.is_absolute():
        raise ValueError("install_directory_must_be_absolute")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    publications = load_reference_contracts()
    handlers = []
    for name, module in MODULES.items():
        publication = publications[name]
        content = (SOURCE / module).read_bytes()
        script = directory / module
        _install(script, content)
        registration: dict[str, Any] = {
            "handlerRef": {"name": "reference-" + name, "version": "1", "sha256": "0" * 64},
            "role": "capability",
            "imageDigest": "sha256:" + hashlib.sha256(content).hexdigest(),
            "launchProfileRef": dict(launch_profile or TRUSTED_LAUNCH_PROFILE),
            "entrypointAlias": "main",
            "inputSchema": publication["body"]["inputSchema"],
            "outputSchema": publication["body"]["outputSchema"],
            "capabilityRef": publication["contractRef"],
        }
        registration["handlerRef"] = definition_reference(registration)
        handlers.append({"registration": registration, "script": str(script), "adapters": []})
    return {"version": 1, "handlers": handlers}


def write_catalog(directory: Path) -> Path:
    """Install the handlers and write ``workers.json`` beside them (mode 0600)."""
    catalog = reference_catalog(directory)
    path = directory / "workers.json"
    _install(path, json.dumps(catalog, indent=2).encode() + b"\n")
    return path


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python -m examples.reference_apps.catalog INSTALL_DIRECTORY")
    print(write_catalog(Path(sys.argv[1])))
