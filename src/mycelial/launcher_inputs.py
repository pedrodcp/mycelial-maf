"""Stage received artifacts for one restricted job, before its container exists.

The runtime sends verified bytes over the same mTLS identity as every other
launcher call. It never sends a path, a URL or a file name.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import rfc8785

from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import remove_artifacts, remove_job_root
from mycelial.worker_channel import ARTIFACT_FOLDER, ARTIFACT_MANIFEST, ARTIFACT_MANIFEST_BYTES
from mycelial.worker_limits import ARTIFACT_INPUT_BYTES

UPLOAD_PREFIX = "upload-"
UPLOAD_CHUNK_BYTES = 65536
UPLOAD_IDLE_SECONDS = 10
# A staged job that is not launched within this time is abandoned.
UPLOAD_SECONDS = 180
MAX_JOB_ARTIFACTS = 64
MAX_AGENT_UPLOADS = 16
MAX_ACTIVE_UPLOADS = 32


@dataclass
class StagedJob:
    """Hold the exact job, its declared artifacts and their budget until removal."""

    agent: str
    job: bytes
    generation: int
    entries: list[dict[str, Any]]
    root: Path
    size: int
    deadline: float
    received: int = 0
    writing: bool = False
    closed: bool = False
    launched: bool = False
    timer: threading.Timer | None = field(default=None, repr=False)


class LauncherInputs:
    """Bound staged bytes per job and per agent, and remove them on every exit path.

    A reservation counts from ``open`` until its bytes are gone from the disk.
    An upload that failed, expired or was closed cannot be continued: the job is
    never launched, and the runtime does not send it again.
    """

    def __init__(self, directory: Path, transfers: int) -> None:
        """Remove uploads that a lost launcher left; no container ever used them."""
        if type(transfers) is not int or not 1 <= transfers <= 16:
            raise ServiceFault("invalid_launcher_configuration")
        self.directory, self.transfers = directory, transfers
        self.lock = threading.RLock()
        self.staged: dict[str, StagedJob] = {}
        for entry in list(directory.iterdir()):
            if entry.name.startswith(UPLOAD_PREFIX):
                removed = remove_job_root(entry)
            elif (entry / ".stopped").is_file():
                removed = remove_artifacts(entry)
            else:
                # An unfinished launch: its container can still read the bytes.
                # The operator reconciles it first; the next start removes them.
                continue
            if not removed:
                raise ServiceFault("unsafe_launcher_state")

    @property
    def reserved(self) -> int:
        """Return all bytes that are staged or that a current upload may still write."""
        with self.lock:
            return sum(item.size for item in self.staged.values())

    def holds(self, key: str) -> bool:
        """Report whether this job has staged bytes."""
        with self.lock:
            return key in self.staged

    def open(
        self, agent: str, key: str, job: dict[str, Any], entries: list[dict[str, Any]], size: int
    ) -> None:
        """Reserve the declared total for one exact job; the caller checks the disk."""
        seconds = min(
            float(UPLOAD_SECONDS),
            (datetime.fromisoformat(job["completeBy"]) - datetime.now(UTC)).total_seconds(),
        )
        with self.lock:
            if key in self.staged:
                raise ServiceFault("job_already_dispatched", 409)
            own = [item for item in self.staged.values() if item.agent == agent]
            if (
                sum(item.size for item in own) + size > self.transfers * ARTIFACT_INPUT_BYTES
                or sum(not item.launched for item in own) >= MAX_AGENT_UPLOADS
            ):
                raise ServiceFault("busy", 429)
            root = self.directory / (UPLOAD_PREFIX + key)
            root.mkdir(mode=0o700)
            (root / ARTIFACT_FOLDER).mkdir(mode=0o700)
            item = StagedJob(
                agent,
                rfc8785.dumps(job),
                job["generation"],
                entries,
                root,
                size,
                time.monotonic() + seconds,
            )
            self.staged[key] = item
            item.timer = threading.Timer(max(0, seconds), self.discard, args=(key,))
            item.timer.daemon = True
            item.timer.start()

    def receive(
        self,
        key: str,
        generation: int,
        index: int,
        length: int,
        read: Callable[[int], bytes],
    ) -> None:
        """Write the next declared artifact; any difference discards the whole upload."""
        with self.lock:
            item = self.staged.get(key)
            if (
                item is None
                or item.closed
                or item.launched
                or item.generation != generation
                or index != item.received
                or index >= len(item.entries)
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            writers = [other for other in self.staged.values() if other.writing]
            if (
                item.writing
                or len(writers) >= MAX_ACTIVE_UPLOADS
                or sum(other.agent == item.agent for other in writers) >= self.transfers
            ):
                raise ServiceFault("busy", 429)
            item.writing = True
        complete = False
        try:
            entry = item.entries[index]
            if length != entry["sizeBytes"]:
                raise ServiceFault("artifact_length_mismatch", 409)
            self._write(item, entry, read)
            if index + 1 == len(item.entries):
                _seal(item)
            complete = True
        except OSError:
            raise ServiceFault("artifact_staging_failed", 503) from None
        finally:
            with self.lock:
                item.writing = False
                item.received += 1
                abandoned = item.closed or not complete
            if abandoned:
                self.discard(key)
        if abandoned:
            raise ServiceFault("job_authority_unavailable", 403)

    def _write(self, item: StagedJob, entry: dict[str, Any], read: Callable[[int], bytes]) -> None:
        path = item.root / ARTIFACT_FOLDER / entry["file"]
        descriptor = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600
        )
        with os.fdopen(descriptor, "wb") as output:
            digest, remaining = hashlib.sha256(), entry["sizeBytes"]
            while remaining:
                if item.closed or time.monotonic() >= item.deadline:
                    raise ServiceFault("job_authority_unavailable", 403)
                data = read(min(UPLOAD_CHUNK_BYTES, remaining))
                if not data:
                    raise ServiceFault("artifact_length_mismatch", 409)
                digest.update(data)
                output.write(data)
                remaining -= len(data)
            if digest.hexdigest() != entry["artifactRef"]["sha256"]:
                raise ServiceFault("artifact_digest_mismatch", 409)
        # The worker has another user ID. The private state directory above this
        # file keeps other host users out.
        path.chmod(0o444)

    def launch(self, key: str, job: dict[str, Any], count: int, directory: Path) -> None:
        """Turn a complete upload into the job's directory in one step.

        The caller holds the admission lock and checked that ``directory`` is
        absent, so this rename is the exclusive launch intent.
        """
        with self.lock:
            item = self.staged.get(key)
            if (
                item is None
                or item.closed
                or item.launched
                or item.writing
                or item.received != len(item.entries)
                or count != len(item.entries)
                or item.job != rfc8785.dumps(job)
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            item.root.rename(directory)
            item.root, item.launched = directory, True
            if item.timer is not None:
                item.timer.cancel()

    def discard(self, key: str) -> None:
        """End an upload that was not launched; a current writer removes it itself."""
        with self.lock:
            item = self.staged.get(key)
            if item is None or item.launched:
                return
            item.closed = True
            if item.timer is not None:
                item.timer.cancel()
            # Bytes that cannot be removed stay in the budget.
            if not item.writing and remove_job_root(item.root):
                del self.staged[key]

    def stopped(self, directory: Path) -> None:
        """Remove a launched job's artifacts after the engine reported it stopped."""
        with self.lock:
            if remove_artifacts(directory):
                self.staged.pop(directory.name, None)


def _manifest(entries: list[dict[str, Any]]) -> bytes:
    return rfc8785.dumps({"version": 1, "artifacts": entries})


def _seal(item: StagedJob) -> None:
    folder = item.root / ARTIFACT_FOLDER
    manifest = folder / ARTIFACT_MANIFEST
    with manifest.open("xb") as output:
        output.write(_manifest(item.entries))
    manifest.chmod(0o444)
    folder.chmod(0o555)


def declared_artifacts(job: dict[str, Any], artifacts: Any) -> tuple[list[dict[str, Any]], int]:
    """Accept only references that the job itself lists, each one time."""
    if not isinstance(artifacts, list) or not 1 <= len(artifacts) <= MAX_JOB_ARTIFACTS:
        raise ServiceFault("invalid_request", 400)
    listed = {rfc8785.dumps(reference) for reference in job["inputRefs"]}
    entries: list[dict[str, Any]] = []
    size = 0
    for artifact in artifacts:
        if (
            not isinstance(artifact, dict)
            or set(artifact) != {"artifactRef", "sourceRef", "sizeBytes"}
            or type(artifact["sizeBytes"]) is not int
            or artifact["sizeBytes"] < 0
        ):
            raise ServiceFault("invalid_request", 400)
        for name in ("artifactRef", "sourceRef"):
            validate_record("ArtifactRef", artifact[name])
        identity = rfc8785.dumps(artifact["artifactRef"])
        if identity not in listed or "sha256" not in artifact["artifactRef"]:
            raise ServiceFault("job_authority_unavailable", 403)
        listed.remove(identity)
        size += artifact["sizeBytes"]
        if size > ARTIFACT_INPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        entries.append({**artifact, "file": str(uuid4())})
    if len(_manifest(entries)) > ARTIFACT_MANIFEST_BYTES:
        raise ServiceFault("payload_too_large", 413)
    return entries, size
