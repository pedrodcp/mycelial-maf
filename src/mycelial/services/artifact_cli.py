"""Move an owner's own files between a local path and one agent's private store.

``execute`` uses an installed ``ArtifactStore`` in the same process. ``execute_remote``
uses the owner's sign-in and the owner artifact routes (``mycelial artifact put`` and
``get``). Neither exports service keys or tokens, or gives agent credentials to a person.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import stat
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO
from uuid import UUID, uuid4

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifact_client import ArtifactClient
from mycelial.services.artifacts import ArtifactLimits, ArtifactStore
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import PageRequest


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Use explicit local paths; ``get`` never replaces a file."""
    artifact = commands.add_parser("artifact", help="Send or get one of the owner's own files")
    operations = artifact.add_subparsers(dest="operation", required=True)
    for name in ("put", "get"):
        command = operations.add_parser(name)
        command.add_argument("--profile", type=Path, required=True)
        command.add_argument("--url", required=True)
        command.add_argument("--agent-id", type=UUID, required=True)
        command.add_argument("--artifact-id", type=UUID, required=True)
        command.add_argument("--file", type=Path, required=True)
        command.add_argument("--ca-file", type=Path)
        command.add_argument("--json", action="store_true")
        command.add_argument("--ephemeral", action="store_true")
        if name == "put":
            command.add_argument("--goal-id", type=UUID, required=True)
            command.add_argument("--media-type", default="application/octet-stream")
            command.add_argument("--classification", required=True)
            command.add_argument("--delete-by", required=True, help="Time with an explicit zone")


@contextmanager
def _local_source(path: Path, limits: ArtifactLimits) -> Iterator[tuple[BinaryIO, int, str]]:
    """Open one regular file, and give its size and digest."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > limits.object_bytes:
                raise ServiceFault("invalid_artifact_file", 400)
            digest = hashlib.sha256()
            started, received = time.monotonic(), 0
            while chunk := source.read(min(limits.chunk_bytes, info.st_size - received + 1)):
                received += len(chunk)
                if received > info.st_size or time.monotonic() - started >= limits.total_seconds:
                    raise ServiceFault("invalid_artifact_file", 400)
                digest.update(chunk)
            if received != info.st_size:
                raise ServiceFault("invalid_artifact_file", 400)
            source.seek(0)
            yield source, info.st_size, digest.hexdigest()
    except OSError:
        raise ServiceFault("artifact_file_unavailable") from None


def _new_file(
    target: Path, fill: Callable[[Callable[[bytes], object]], dict[str, Any]]
) -> dict[str, Any]:
    """Publish a complete private file; never replace an existing name."""
    # Owner-selected directory is local CLI authority, never a peer's ArtifactRef.
    temporary = target.parent / (".mycelial-" + uuid4().hex)
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "wb") as destination:
            manifest = fill(destination.write)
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


def execute(
    args: argparse.Namespace, artifacts: ArtifactStore, identity: AuthenticatedIdentity
) -> dict[str, Any]:
    """Execute only an explicit put/get with a local user-selected regular file."""
    artifact = UUID(str(args.artifact_id))
    if args.operation == "put":
        with _local_source(args.file, artifacts.limits) as (source, size, sha256):
            return artifacts.put(
                identity,
                artifact,
                source,
                size=size,
                sha256=sha256,
                media_type=args.media_type,
                classification=args.classification,
                context=args.context,
                delete_by=datetime.fromisoformat(args.delete_by),
                allow_minimal_control=args.allow_minimal_control,
            )
    if args.operation != "get":
        raise ServiceFault("invalid_request", 400)

    def fill(write: Callable[[bytes], object]) -> dict[str, Any]:
        manifest = artifacts.manifest(identity, artifact)
        with artifacts.open(identity, artifact) as source:
            while chunk := source.read():
                write(chunk)
        return manifest

    return _new_file(Path(args.file), fill)


def _active_policy(policies: PolicyClient) -> dict[str, Any]:
    """Find the policy that will keep the file, so the owner's declaration can name it."""
    page = PageRequest(100)
    for _ in range(100):
        result = policies.activations(page)
        for item in result["items"]:
            if item["kind"] == "policy" and item["state"] == "active":
                return dict(item)
        if "nextCursor" not in result:
            break
        page = PageRequest(100, result["nextCursor"])
    raise ServiceFault("policy_unavailable", 403)


def execute_remote(
    args: argparse.Namespace, artifacts: ArtifactClient, policies: PolicyClient
) -> dict[str, Any]:
    """Execute one put/get through the owner artifact routes."""
    if args.operation == "get":
        return _new_file(args.file, lambda write: artifacts.download(args.artifact_id, write))
    limits = ArtifactLimits()
    try:
        delete_by = datetime.fromisoformat(args.delete_by)
    except ValueError:
        raise ServiceFault("invalid_request", 400) from None
    if delete_by.tzinfo is None:
        raise ServiceFault("invalid_request", 400)
    with _local_source(args.file, limits) as (source, size, sha256):
        policy = _active_policy(policies)
        declaration = artifacts.declaration(
            args.artifact_id,
            command_id=uuid4(),
            owner=UUID(policy["ownerId"]),
            size=size,
            sha256=sha256,
            media_type=args.media_type,
            classification=args.classification,
            context={
                "kind": "goal",
                "goalRef": {"agentId": str(args.agent_id), "goalId": str(args.goal_id)},
            },
            collected_at=datetime.now(UTC),
            delete_by=delete_by.astimezone(UTC),
            policy_ref=policy["definitionRef"],
        )
        artifacts.declare(declaration)
        return artifacts.upload(declaration, lambda: source.read(limits.chunk_bytes))
