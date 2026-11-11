"""Explicit local owner file adapter for installed artifact compatibility commands.

A management client must supply its authenticated owner identity. This adapter
never exports service keys/tokens or forwards agent credentials to a human.
Remote native-login artifact transport remains unavailable until installed.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import stat
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifacts import ArtifactStore
from mycelial.services.settings import ServiceFault


def execute(
    args: argparse.Namespace, artifacts: ArtifactStore, identity: AuthenticatedIdentity
) -> dict[str, Any]:
    """Execute only an explicit put/get with a local user-selected regular file."""
    if args.operation == "put":
        try:
            descriptor = os.open(args.file, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, "rb") as source:
                info = os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > artifacts.limits.object_bytes:
                    raise ServiceFault("invalid_artifact_file", 400)
                digest = hashlib.sha256()
                started, received = time.monotonic(), 0
                while chunk := source.read(
                    min(artifacts.limits.chunk_bytes, info.st_size - received + 1)
                ):
                    received += len(chunk)
                    if (
                        received > info.st_size
                        or time.monotonic() - started >= artifacts.limits.total_seconds
                    ):
                        raise ServiceFault("invalid_artifact_file", 400)
                    digest.update(chunk)
                if received != info.st_size:
                    raise ServiceFault("invalid_artifact_file", 400)
                source.seek(0)
                return artifacts.put(
                    identity,
                    UUID(str(args.artifact_id)),
                    source,
                    size=info.st_size,
                    sha256=digest.hexdigest(),
                    media_type=args.media_type,
                    classification=args.classification,
                    context=args.context,
                    delete_by=datetime.fromisoformat(args.delete_by),
                    allow_minimal_control=args.allow_minimal_control,
                )
        except OSError:
            raise ServiceFault("artifact_file_unavailable") from None
    if args.operation != "get":
        raise ServiceFault("invalid_request", 400)
    target = Path(args.file)
    # Owner-selected directory is local CLI authority, never a peer's ArtifactRef.
    temporary = target.parent / (".mycelial-" + uuid4().hex)
    try:
        manifest = artifacts.manifest(identity, UUID(str(args.artifact_id)))
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "wb") as destination:
            with artifacts.open(identity, UUID(str(args.artifact_id))) as source:
                while chunk := source.read():
                    destination.write(chunk)
            destination.flush()
            os.fsync(destination.fileno())
        # Exclusive publication: do not overwrite even a dangling destination symlink.
        os.link(temporary, target, follow_symlinks=False)
        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return manifest
    except OSError:
        raise ServiceFault("artifact_file_unavailable") from None
    finally:
        temporary.unlink(missing_ok=True)
