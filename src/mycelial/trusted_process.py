"""Run operator-installed Python scripts outside the credential-bearing runtime.

This is trusted development, not host isolation. Same-user code can access the
host independently of its deliberately minimal environment and job channel.
"""

from __future__ import annotations

import hashlib
import os
import selectors
import struct
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import rfc8785

from mycelial.services.settings import ServiceFault, _read_file
from mycelial.worker_channel import FRAME_BYTES, OUTPUT_BYTES, FrameStream, stage, unstage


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


class TrustedProcess:
    """Execute one bound job with bounded streams and an independent deadline watchdog."""

    def run(
        self,
        handler: InstalledProcess,
        job: dict[str, Any],
        value: Any,
        *,
        guard: Callable[[], None] | None = None,
        action: Callable[[dict[str, Any]], Any] | None = None,
    ) -> ProcessOutcome:
        """Run trusted code, rechecking installed runtime authority before every action."""
        try:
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
        with tempfile.TemporaryDirectory(prefix="mycelial-job-") as directory:
            initial = stream.encode(
                "checkpoint_input" if "checkpointRef" in job else "input",
                stage(value, Path(directory)),
            )
            script = Path(directory) / "handler.py"
            script.write_bytes(content)
            script.chmod(0o400)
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
                            return ProcessOutcome(
                                "failed",
                                reason="worker_failed",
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
