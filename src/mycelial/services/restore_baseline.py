"""Fetch a challenged, independently registered baseline without enabling restored work."""

from __future__ import annotations

import hashlib
import os
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from mycelial.services.recovery_baseline import MAX_BYTES, FencedBaseline, read_fenced_baseline
from mycelial.services.recovery_journal import JournalCheckpoint, JournalClient, secure_directory
from mycelial.services.settings import ServiceFault


@dataclass(frozen=True)
class BaselineEvidence:
    """Join one current challenged checkpoint to fully validated independent snapshot bytes."""

    checkpoint: JournalCheckpoint
    baseline: FencedBaseline


def fetch_current_baseline(
    profile: Path, directory: Path, *, chunk_bytes: int = 262144
) -> BaselineEvidence:
    """Authenticate current custody, fetch bounded ranges and verify the entire artifact.

    Responses are signed to each exact range request. No partial download is
    published or interpreted as state. Empty coverage and a missing latest state
    root remain explicit: a valid baseline alone grants no fresh work authority.
    """
    if type(chunk_bytes) is not int or not 1 <= chunk_bytes <= 262144:
        raise ServiceFault("invalid_restore_baseline", 400)
    target = secure_directory(directory)
    temporary = "." + uuid4().hex + ".baseline.part"
    try:
        with JournalClient(profile) as client:
            checkpoint = client.read_checkpoint(secrets.token_hex(32))
            if checkpoint.baselineHash is None:
                raise ServiceFault("restore_baseline_unavailable")
            first = client.read_baseline_chunk(checkpoint.baselineHash, limit=chunk_bytes)
            pinned = first.baseline
            origin = pinned.manifest
            if (
                origin.authorityRef != checkpoint.authorityRef
                or origin.streamId != checkpoint.streamId
                # The client already required the exact epoch of its own profile.
                or not checkpoint.epoch - 1 <= origin.epoch <= checkpoint.epoch
                or origin.headSequence > checkpoint.headSequence
                or (
                    origin.headSequence == checkpoint.headSequence
                    and origin.headHash != checkpoint.headHash
                )
            ):
                raise ServiceFault("restore_baseline_mismatch", 400)
            path = directory / (pinned.fileSha256 + ".baseline.jsonl")
            if path.exists():
                prior = read_fenced_baseline(path)
                if prior.file_sha256 != pinned.fileSha256 or prior.manifest != pinned.manifest:
                    raise ServiceFault("restore_baseline_mismatch", 400)
                return BaselineEvidence(checkpoint, prior)
            descriptor = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=target,
            )
            try:
                with os.fdopen(descriptor, "wb", closefd=False) as output:
                    offset, digest = 0, hashlib.sha256()
                    deadline = time.monotonic() + 120
                    chunk = first
                    while True:
                        if (
                            chunk.baseline != pinned
                            or chunk.offset != offset
                            or time.monotonic() > deadline
                        ):
                            raise ServiceFault("restore_baseline_mismatch", 400)
                        content = chunk.content()
                        offset += len(content)
                        if offset > MAX_BYTES:
                            raise ServiceFault("restore_baseline_limit")
                        output.write(content)
                        digest.update(content)
                        if chunk.eof:
                            break
                        chunk = client.read_baseline_chunk(
                            pinned.fileSha256, offset=offset, limit=chunk_bytes
                        )
                    if offset != pinned.fileBytes or digest.hexdigest() != checkpoint.baselineHash:
                        raise ServiceFault("restore_baseline_mismatch", 400)
                    output.flush()
                    os.fsync(output.fileno())
                # Validate all canonical DTOs, identities, counts and roots
                # before atomically making this download visible to callers.
                checked = read_fenced_baseline(directory / temporary)
                if checked.manifest != pinned.manifest:
                    raise ServiceFault("restore_baseline_mismatch", 400)
                os.link(
                    temporary,
                    path.name,
                    src_dir_fd=target,
                    dst_dir_fd=target,
                    follow_symlinks=False,
                )
                os.unlink(temporary, dir_fd=target)
                os.fsync(target)
                return BaselineEvidence(checkpoint, read_fenced_baseline(path))
            finally:
                os.close(descriptor)
    except OSError:
        raise ServiceFault("restore_baseline_unavailable") from None
    finally:
        try:
            os.unlink(temporary, dir_fd=target)
        except FileNotFoundError:
            pass
        os.close(target)
