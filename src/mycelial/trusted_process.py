"""Run operator-installed Python scripts outside the credential-bearing runtime.

This is trusted development, not host isolation. Same-user code can access the
host independently of its deliberately minimal environment and job channel.
"""

from __future__ import annotations

import hashlib
import os
import selectors
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

import rfc8785

from mycelial.services.settings import ServiceFault, _read_file
from mycelial.worker_channel import (
    ARTIFACT_FOLDER,
    ARTIFACT_MANIFEST,
    FRAME_BYTES,
    OUTPUT_BYTES,
    FrameStream,
    initial_frame,
    stage,
    unstage,
)


@dataclass(frozen=True)
class InstalledProcess:
    """Pin an operator-owned regular script; no peer content chooses a host path."""

    path: Path
    sha256: str

    def content(self) -> bytes:
        """Verify the installed bytes before copying them into a private job directory."""
        content = _read_file(self.path, FRAME_BYTES, private=False, integrity=True)
        if hashlib.sha256(content).hexdigest() != self.sha256:
            raise ServiceFault("installed_handler_changed", 403)
        return content


@dataclass(frozen=True)
class ProcessOutcome:
    """Report observed process completion separately from its unvalidated output."""

    execution: str
    output: Any = None
    reason: str | None = None
    worker_instance: str | None = None


class WorkerNotStarted(ServiceFault):
    """Attest that this invocation failed before issuing any process/launcher command."""


class ArtifactSource(Protocol):
    """A guarded, bounded byte stream for one received artifact (``ArtifactReader``)."""

    def read(self, size: int | None = None) -> bytes:
        """Return the next chunk after fresh authority checks; empty at the end."""
        ...

    def close(self) -> None:
        """Release the stream and its transfer slot."""
        ...


@dataclass(frozen=True)
class StagedInput:
    """One verified received artifact the runtime copies into a job before launch.

    ``reference`` is the local content-bearing reference listed on the job;
    ``source`` is the same artifact as the task input names it. The handler may
    ask for either through ``JobChannel.artifact``. ``open`` returns a guarded
    reader; the copy is checked against ``size`` and ``reference["sha256"]``.
    """

    reference: dict[str, Any]
    source: dict[str, Any]
    size: int
    open: Callable[[], ArtifactSource]


def remove_job_root(root: Path) -> bool:
    """Delete one job root, including sealed staged input, without following links.

    Never raises, so a cleanup failure cannot replace a job's real outcome.
    Returns ``False`` when something is left behind; ``WorkerStore``'s
    reconciliation sweep retries later. The worker runs as the same user and
    may have replaced paths inside the root, so only the runtime-created
    ``artifacts`` directory is reopened (``O_NOFOLLOW``) and made writable by
    descriptor. ``shutil.rmtree`` itself does not follow symlinks.
    """
    try:
        if root.is_symlink():
            root.unlink()
            return True
        if not root.exists():
            return True
        _unseal(root)
        shutil.rmtree(root)
        return True
    except OSError:
        return False


def _unseal(root: Path) -> bool:
    """Make ``root/artifacts`` writable again; False when it is absent or replaced."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    parent = os.open(root, flags)
    try:
        try:
            sealed = os.open(ARTIFACT_FOLDER, flags, dir_fd=parent)
        except OSError:
            # Absent, or replaced by a symlink/file: nothing of ours to unseal.
            return False
        try:
            os.fchmod(sealed, 0o700)
        finally:
            os.close(sealed)
        return True
    finally:
        os.close(parent)


def remove_artifacts(root: Path) -> bool:
    """Delete only the staged input of one job root; False when something is left."""
    try:
        if _unseal(root):
            shutil.rmtree(root / ARTIFACT_FOLDER)
        return not os.path.lexists(root / ARTIFACT_FOLDER)
    except OSError:
        return False


def _write_all(descriptor: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(descriptor, view)
        if written <= 0:
            raise OSError("short_write")
        view = view[written:]


def stage_inputs(
    root: Path, inputs: Sequence[StagedInput], guard: Callable[[], None] | None
) -> None:
    """Copy verified bytes into ``root/artifacts`` and seal it read-only with a manifest.

    The directory is a sibling of the job's working directory, so it never
    counts against the 16 MiB JSON staging allowance. File names are generated
    here; nothing in task input or peer content chooses a path.
    """
    folder = root / ARTIFACT_FOLDER
    folder.mkdir(mode=0o700)
    entries: list[Any] = []
    for item in inputs:
        if guard is not None:
            guard()
        name = str(uuid4())
        descriptor = os.open(
            folder / name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
        )
        try:
            digest = hashlib.sha256()
            written = 0
            reader = item.open()
            try:
                while data := reader.read():
                    written += len(data)
                    if written > item.size:
                        raise ServiceFault("artifact_length_mismatch", 409)
                    digest.update(data)
                    _write_all(descriptor, data)
            finally:
                reader.close()
            if written != item.size or digest.hexdigest() != item.reference["sha256"]:
                raise ServiceFault("artifact_digest_mismatch", 409)
        finally:
            os.close(descriptor)
        (folder / name).chmod(0o400)
        entries.append(
            {
                "artifactRef": item.reference,
                "sourceRef": item.source,
                "file": name,
                "sizeBytes": written,
            }
        )
    manifest = folder / ARTIFACT_MANIFEST
    descriptor = os.open(
        manifest, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600
    )
    try:
        _write_all(descriptor, rfc8785.dumps({"version": 1, "artifacts": entries}))
    finally:
        os.close(descriptor)
    manifest.chmod(0o400)
    folder.chmod(0o500)


STAGING_MARGIN_BYTES = 4194304


class StagingBudget:
    """Bound staged artifact bytes per agent and require free space on the staging volume.

    One instance serves one runtime incarnation (one coordinator per agent).
    Reservations are held for a job's whole run and released on every exit.
    The free-space check subtracts bytes already reserved even though some may
    already be on disk; this deliberately errs toward refusing.
    """

    def __init__(self, root: Path, limit: int, *, margin: int = STAGING_MARGIN_BYTES) -> None:
        """``limit`` is the per-agent total; ``margin`` is free space kept beyond it."""
        if limit < 0 or margin < 0:
            raise ValueError("invalid_staging_budget")
        self.root, self.limit, self.margin = root, limit, margin
        self.reserved = 0
        self._lock = threading.Lock()

    @contextmanager
    def reserve(self, size: int) -> Iterator[None]:
        """Hold ``size`` bytes, or raise ``WorkerNotStarted`` (busy / storage pressure)."""
        if size == 0:
            yield
            return
        with self._lock:
            if size < 0 or self.reserved + size > self.limit:
                raise WorkerNotStarted("busy", 429)
            try:
                disk = os.statvfs(self.root)
            except OSError:
                raise WorkerNotStarted("artifact_staging_unavailable", 409) from None
            if disk.f_bavail * disk.f_frsize < self.reserved + size + self.margin:
                raise WorkerNotStarted("storage_pressure", 503)
            self.reserved += size
        try:
            yield
        finally:
            with self._lock:
                self.reserved -= size


class TrustedProcess:
    """Execute one bound job with bounded streams and an independent deadline watchdog."""

    def __init__(self, staging_root: Path | None = None) -> None:
        """Use an operator-provisioned private staging root when jobs carry artifact input.

        Each job root is ``staging_root/<jobId>``, so reconciliation can find
        and remove the roots of jobs a lost runtime left behind. Without a root,
        jobs use a system temporary directory and cannot receive artifacts.
        """
        self.staging_root = staging_root

    @contextmanager
    def _job_root(self, job: dict[str, Any]) -> Iterator[Path]:
        if self.staging_root is None:
            with tempfile.TemporaryDirectory(prefix="mycelial-job-") as directory:
                yield Path(directory)
            return
        root = self.staging_root / job["jobId"]
        try:
            root.mkdir(mode=0o700)
        except FileExistsError:
            raise WorkerNotStarted("job_already_dispatched", 409) from None
        try:
            yield root
        finally:
            remove_job_root(root)

    def run(
        self,
        handler: InstalledProcess,
        job: dict[str, Any],
        value: Any,
        *,
        guard: Callable[[], None] | None = None,
        action: Callable[[dict[str, Any]], Any] | None = None,
        inputs: Sequence[StagedInput] = (),
        constraints: dict[str, Any] | None = None,
    ) -> ProcessOutcome:
        """Run trusted code, rechecking installed runtime authority before every action.

        ``constraints`` are the accepted request's validated constraints, delivered
        to the handler beside its input (``JobChannel.constraints``).

        ``inputs`` are copied and verified before any process is created; a
        refused or mismatched copy is ``WorkerNotStarted``. A storage fault
        during the copy propagates, and callers record it conservatively as
        lost. Every exit path attempts to remove the job root.
        """
        try:
            if inputs and self.staging_root is None:
                raise ServiceFault("artifact_staging_unavailable", 409)
            content = handler.content()
            stream = FrameStream(job["jobId"], job["generation"])
            remaining = (
                datetime.fromisoformat(job["completeBy"]) - datetime.now(UTC)
            ).total_seconds()
            if remaining <= 0:
                raise ServiceFault("authority_expired", 403)
            deadline = time.monotonic() + remaining
            complete_deadline = deadline
            if "decisionSeconds" in job:
                deadline = min(deadline, time.monotonic() + 5)
            if guard is not None:
                guard()
        except ServiceFault as error:
            raise WorkerNotStarted(error.code, error.status) from None
        with self._job_root(job) as root:
            directory = root / "job"
            directory.mkdir(mode=0o700)
            try:
                if inputs:
                    stage_inputs(root, inputs, guard)
            except ServiceFault as error:
                raise WorkerNotStarted(error.code, error.status) from None
            except OSError:
                raise WorkerNotStarted("artifact_staging_failed", 503) from None
            kind, payload = initial_frame(job, value, constraints)
            initial = stream.encode(kind, stage(payload, Path(directory)))
            script = Path(directory) / "handler.py"
            script.write_bytes(content)
            script.chmod(0o400)
            # Copying and channel setup may outlive the last guard or deadline.
            # Refuse before process creation and retain the never-started outcome.
            try:
                if guard is not None:
                    guard()
                if time.monotonic() >= complete_deadline:
                    raise ServiceFault("authority_expired", 403)
            except ServiceFault as error:
                raise WorkerNotStarted(error.code, error.status) from None
            process = subprocess.Popen(  # noqa: S603 - fixed interpreter, verified operator-installed script
                [
                    sys.executable,
                    "-I",
                    "-B",
                    "-m",
                    "mycelial._worker_supervisor",
                    str(script),
                    job["completeBy"],
                    *(
                        [str(job["decisionSeconds"]), job["jobId"], str(job["generation"])]
                        if "decisionSeconds" in job
                        else []
                    ),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env={"PYTHONMALLOC": "malloc"},
                cwd=directory,
                close_fds=True,
            )
            if process.stdin is None or process.stdout is None:
                raise RuntimeError("worker_pipes_unavailable")
            watching = threading.Event()
            authority_error: ServiceFault | None = None

            def watch_authority() -> None:
                # This must remain independent of pipe writes and broker calls:
                # a worker refusing input cannot postpone known cancellation.
                nonlocal authority_error
                while not watching.wait(0.2):
                    try:
                        if guard is not None:
                            guard()
                    except Exception as error:
                        # An unavailable guard denies authority just as an explicit
                        # revocation does; do not print backend exceptions.
                        authority_error = (
                            error
                            if isinstance(error, ServiceFault)
                            else ServiceFault("job_authority_unavailable")
                        )
                        try:
                            process.terminate()
                        except ProcessLookupError:
                            pass
                        return

            watcher = threading.Thread(target=watch_authority, daemon=True)
            watcher.start()
            try:
                process.stdin.write(initial)
                process.stdin.flush()
                buffer = bytearray()
                output: Any = None
                has_result = False
                ready = "decisionSeconds" not in job
                action_tokens, action_updated = 40.0, time.monotonic()
                with selectors.DefaultSelector() as selector:
                    selector.register(process.stdout, selectors.EVENT_READ)
                    while time.monotonic() < deadline:
                        if not selector.select(min(0.2, max(0, deadline - time.monotonic()))):
                            continue
                        chunk = os.read(process.stdout.fileno(), 65536)
                        if not chunk:
                            code = process.wait(timeout=2)
                            if authority_error is not None:
                                return ProcessOutcome(
                                    "stopped"
                                    if authority_error.code == "task_stop_requested"
                                    else "failed",
                                    reason=authority_error.code,
                                    worker_instance=f"trusted-supervisor:{process.pid}",
                                )
                            if code == 0 and has_result and not buffer:
                                return ProcessOutcome(
                                    "completed",
                                    output,
                                    worker_instance=f"trusted-supervisor:{process.pid}",
                                )
                            # The supervisor has the same deadline and can stop the worker first.
                            return ProcessOutcome(
                                "failed",
                                reason="deadline_elapsed"
                                if time.monotonic() >= deadline
                                else "worker_failed",
                                worker_instance=f"trusted-supervisor:{process.pid}",
                            )
                        buffer.extend(chunk)
                        while len(buffer) >= 4:
                            length = struct.unpack("!I", buffer[:4])[0]
                            if not 1 <= length <= FRAME_BYTES:
                                raise ServiceFault("invalid_worker_frame", 400)
                            if len(buffer) < length + 4:
                                break
                            frame = stream.decode(bytes(buffer[4 : 4 + length]))
                            del buffer[: 4 + length]
                            if has_result:
                                raise ServiceFault("invalid_worker_frame", 400)
                            if frame["kind"] == "ready" and not ready:
                                ready = True
                                deadline = min(
                                    complete_deadline, time.monotonic() + job["decisionSeconds"]
                                )
                            elif frame["kind"] == "result" and ready:
                                has_result, output = (
                                    True,
                                    unstage(frame["payload"], Path(directory)),
                                )
                                if frame["payload"]["mode"] == "staged":
                                    stream.output_bytes += len(rfc8785.dumps(output))
                                    if stream.output_bytes > OUTPUT_BYTES:
                                        raise ServiceFault("payload_too_large", 413)
                            elif (
                                frame["kind"] == "action_request"
                                and job.get("role", "capability") == "capability"
                                and action is not None
                            ):
                                current = time.monotonic()
                                action_tokens = min(
                                    40.0, action_tokens + 20 * (current - action_updated)
                                )
                                action_updated = current
                                if action_tokens < 1 or not isinstance(frame["payload"], dict):
                                    raise ServiceFault("rate_limited", 429)
                                action_tokens -= 1
                                if guard is not None:
                                    guard()
                                reply = action(frame["payload"])
                                process.stdin.write(
                                    stream.encode("action_response", stage(reply, Path(directory)))
                                )
                                process.stdin.flush()
                            else:
                                raise ServiceFault("invalid_worker_frame", 400)
                return ProcessOutcome(
                    "failed",
                    reason="deadline_elapsed",
                    worker_instance=f"trusted-supervisor:{process.pid}",
                )
            except ServiceFault as error:
                return ProcessOutcome(
                    "stopped" if error.code == "task_stop_requested" else "failed",
                    reason=error.code,
                    worker_instance=f"trusted-supervisor:{process.pid}",
                )
            except OSError, ValueError, TypeError, subprocess.TimeoutExpired:
                return ProcessOutcome(
                    "stopped"
                    if authority_error is not None and authority_error.code == "task_stop_requested"
                    else "failed",
                    reason=authority_error.code
                    if authority_error is not None
                    else "worker_channel_failed",
                    worker_instance=f"trusted-supervisor:{process.pid}",
                )
            finally:
                watching.set()
                # EOF tells the separate supervisor to stop its process group even
                # when this runtime disappears before it can observe completion.
                try:
                    process.stdin.close()
                except BrokenPipeError:
                    # A deadline-killed supervisor may close its input before
                    # buffered data flushes. Still observe its exit below; a
                    # broken input pipe is not evidence that stopping is unknown.
                    pass
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        raise ServiceFault("supervisor_stop_unknown") from None
                process.stdout.close()
                watcher.join(timeout=0.1)
                if (
                    process.returncode is None
                    or process.returncode < 0
                    or process.returncode == 124
                ):
                    raise ServiceFault("supervisor_stop_unknown")
