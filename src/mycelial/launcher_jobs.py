"""Supervise bounded job channels independently of agent runtime availability."""

from __future__ import annotations

import hashlib
import os
import queue
import secrets
import selectors
import struct
import subprocess
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import rfc8785

from mycelial.launcher import InstalledContainer, LauncherCatalog
from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_inputs import UPLOAD_PREFIX, LauncherInputs, declared_artifacts
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_value
from mycelial.worker_channel import (
    ARTIFACT_FOLDER,
    FRAME_BYTES,
    OUTPUT_BYTES,
    FrameStream,
    initial_frame,
    stage,
)
from mycelial.worker_limits import decision_seconds


class LauncherJob:
    """Bind relayed I/O to a certificate-selected agent and exact immutable job."""

    def __init__(
        self,
        engine: RootlessEngine,
        handler: InstalledContainer,
        job: dict[str, Any],
        directory: Path,
        value: Any,
        *,
        constraints: dict[str, Any] | None = None,
        cleanup: Callable[[Path], None] = lambda directory: None,
    ) -> None:
        """Create one stable engine identity; never retry an uncertain create/start."""
        self.engine, self.handler, self.job, self.directory = engine, handler, job, directory
        self.cleanup = cleanup
        self.stream = FrameStream(job["jobId"], job["generation"])
        self.token = secrets.token_urlsafe(32)
        self.events: queue.Queue[dict[str, Any]] = queue.Queue(32)
        self.lock = threading.RLock()
        self.launch_lock = threading.Lock()
        self.stop_lock = threading.Lock()
        self.finished = threading.Event()
        self.stopping = threading.Event()
        self.authority_lock = threading.Lock()
        self.pending_action = False
        self.action_sequence: int | None = None
        self.action_claimed = False
        self.result_seen = False
        self.outcome: dict[str, Any] = {"execution": "unknown", "reason": "launcher_stop_unknown"}
        self.identifier: str | None = None
        self.process: subprocess.Popen[bytes] | None = None
        self.deadline = datetime.fromisoformat(job["completeBy"])
        self.decision_seconds: float | None = None
        if job["role"] != "capability":
            maximum = decision_seconds(job["role"])
            self.decision_seconds = min(maximum, job.get("decisionSeconds", maximum))
            self.deadline = min(
                self.deadline, datetime.now(UTC) + timedelta(seconds=5 + self.decision_seconds)
            )
        self.ready_seen = self.decision_seconds is None
        self.watchdog: threading.Timer | None = None
        self.launch_deadline = time.monotonic() + 5
        kind, payload = initial_frame(job, value, constraints)
        self.initial = self._frame(kind, payload)
        self.identifier = engine.create(
            handler, "mycelial-job-" + directory.name, directory, deadline=self.launch_deadline
        )

    def _frame(self, kind: str, value: Any) -> bytes:
        payload = stage(value, self.directory, sealed=ARTIFACT_FOLDER)
        if payload["mode"] == "staged":
            (self.directory / payload["artifactId"]).chmod(0o444)
        return self.stream.encode(kind, payload)

    def start(self) -> None:
        """Start a daemon supervisor; a separate timer can stop even blocked pipe writes."""
        remaining = (self.deadline - datetime.now(UTC)).total_seconds()
        if self.decision_seconds is not None:
            remaining = min(remaining, 5)
        if remaining <= 0:
            self.stop("deadline_elapsed")
            return
        watchdog = threading.Timer(remaining, self.stop, args=("deadline_elapsed",))
        self.watchdog = watchdog
        watchdog.daemon = True
        watchdog.start()

        def supervise() -> None:
            try:
                self._relay()
            except ServiceFault, OSError, ValueError, TypeError, KeyError, queue.Full:
                self.stop("worker_channel_failed")
            finally:
                if self.watchdog is not None:
                    self.watchdog.cancel()
                if self.process is not None:
                    try:
                        self.process.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait(timeout=1)
                    for stream in (self.process.stdin, self.process.stdout, self.process.stderr):
                        if stream is not None:
                            try:
                                stream.close()
                            except BrokenPipeError:
                                pass

        threading.Thread(target=supervise, daemon=True).start()

    def _relay(self) -> None:
        if self.identifier is None:
            raise ServiceFault("launcher_stop_unknown")
        with self.launch_lock:
            if self.finished.is_set():
                return
            remaining = self.launch_deadline - time.monotonic()
            if remaining <= 0:
                raise ServiceFault("worker_launch_expired")
            self.engine.command("start", self.identifier, timeout=min(2, remaining))
            self.process = self.engine.attach(self.identifier)
            process = self.process
        if process.stdin is None or process.stdout is None or process.stderr is None:
            raise ServiceFault("launcher_engine_unavailable")
        process.stdin.write(self.initial)
        process.stdin.flush()
        self.initial = b""
        buffer, logs = bytearray(), 0
        tokens, updated = 40.0, time.monotonic()
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ, "output")
            selector.register(process.stderr, selectors.EVENT_READ, "log")
            while not self.finished.is_set():
                for key, _ in selector.select(0.1):
                    data = os.read(key.fd, 65536)
                    if not data:
                        selector.unregister(key.fileobj)
                        continue
                    if key.data == "log":
                        logs += len(data)
                        if logs > 65536:
                            raise ServiceFault("worker_log_limit")
                        continue
                    buffer.extend(data)
                    while len(buffer) >= 4:
                        length = struct.unpack("!I", buffer[:4])[0]
                        if not 1 <= length <= FRAME_BYTES:
                            raise ServiceFault("invalid_worker_frame", 400)
                        if len(buffer) < length + 4:
                            break
                        with self.lock:
                            frame = self.stream.decode(bytes(buffer[4 : 4 + length]))
                            del buffer[: 4 + length]
                            if self.result_seen or self.pending_action:
                                raise ServiceFault("invalid_worker_frame", 400)
                            if frame["kind"] == "ready" and not self.ready_seen:
                                self.ready_seen = True
                                self.deadline = min(
                                    self.deadline,
                                    datetime.now(UTC)
                                    + timedelta(seconds=self.decision_seconds or 0),
                                )
                                if self.watchdog is not None:
                                    self.watchdog.cancel()
                                self.watchdog = threading.Timer(
                                    max(0, (self.deadline - datetime.now(UTC)).total_seconds()),
                                    self.stop,
                                    args=("deadline_elapsed",),
                                )
                                self.watchdog.daemon = True
                                self.watchdog.start()
                            elif frame["kind"] == "result" and self.ready_seen:
                                self.result_seen = True
                                frame["payload"] = self._result(frame["payload"])
                                process.stdin.write(
                                    self.stream.encode("stop", {"reason": "result_received"})
                                )
                                process.stdin.flush()
                            elif (
                                frame["kind"] == "action_request"
                                and self.job["role"] == "capability"
                            ):
                                now = time.monotonic()
                                tokens = min(40.0, tokens + 20 * (now - updated))
                                updated = now
                                if tokens < 1 or not isinstance(frame["payload"], dict):
                                    raise ServiceFault("rate_limited", 429)
                                tokens -= 1
                                self.pending_action = True
                                self.action_sequence = frame["sequence"]
                                self.action_claimed = False
                            else:
                                raise ServiceFault("invalid_worker_frame", 400)
                            self.events.put_nowait(frame)
                if process.poll() is not None and not selector.get_map():
                    good = process.returncode == 0 and self.result_seen and not buffer
                    self.stop(None if good else "worker_failed")
                    return

    def _result(self, payload: Any) -> Any:
        if not isinstance(payload, dict):
            raise ServiceFault("invalid_worker_frame", 400)
        if set(payload) == {"mode", "value"} and payload["mode"] == "inline":
            return payload["value"]
        if (
            set(payload) != {"mode", "artifactId", "sha256"}
            or payload["mode"] != "staged"
            or not isinstance(payload["artifactId"], str)
            or not isinstance(payload["sha256"], str)
            or self.identifier is None
        ):
            raise ServiceFault("invalid_worker_frame", 400)
        content = self.engine.output(self.identifier, payload["artifactId"], self.handler.python)
        if hashlib.sha256(content).hexdigest() != payload["sha256"]:
            raise ServiceFault("invalid_worker_frame", 400)
        self.stream.output_bytes += len(content)
        if self.stream.output_bytes > OUTPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        return decode_value(content, max_bytes=OUTPUT_BYTES)

    def reply(self, value: Any) -> None:
        """Accept only one runtime reply to an outstanding action on this bound session."""
        with self.lock:
            if (
                self.stopping.is_set()
                or self.finished.is_set()
                or not self.pending_action
                or not self.action_claimed
                or datetime.now(UTC) >= self.deadline
                or self.process is None
                or self.process.stdin is None
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            self.pending_action = False
            self.process.stdin.write(self._frame("action_response", value))
            self.process.stdin.flush()

    def authorize_action(self, sequence: int) -> None:
        """Admit each action once before stopping; admitted effects may remain in flight."""
        with self.authority_lock:
            if (
                self.stopping.is_set()
                or self.finished.is_set()
                or not self.pending_action
                or self.action_claimed
                or type(sequence) is not int
                or sequence != self.action_sequence
                or datetime.now(UTC) >= self.deadline
            ):
                raise ServiceFault("job_authority_unavailable", 403)
            self.action_claimed = True

    def poll(self) -> dict[str, Any]:
        """Return one bounded event; terminal state only follows observed engine stopping."""
        try:
            event = self.events.get(timeout=0.1)
            if event["kind"] == "action_request" and self.stopping.is_set():
                return {"outcome": self.outcome} if self.finished.is_set() else {"waiting": True}
            return {"event": event}
        except queue.Empty:
            if self.finished.is_set():
                return {"outcome": self.outcome}
            return {"waiting": True}

    def stop(self, reason: str | None = "runtime_closed") -> dict[str, Any]:
        """Use independent engine control, never wait for a worker-held channel lock."""
        # Concurrent stop calls are safe at the engine. Avoid the relay lock: a
        # hostile child refusing stdin must not block deadline enforcement.
        deadline = time.monotonic() + 10
        with self.authority_lock:
            self.stopping.set()
        if not self.stop_lock.acquire(timeout=max(0, deadline - time.monotonic())):
            return self.outcome
        try:
            if not self.launch_lock.acquire(timeout=max(0, deadline - time.monotonic())):
                return self.outcome
            try:
                return self._stop(reason, deadline)
            finally:
                self.launch_lock.release()
        finally:
            self.stop_lock.release()

    def _stop(self, reason: str | None, deadline: float) -> dict[str, Any]:
        """Observe stopping while holding only bounded start/stop serialization locks."""
        if self.finished.is_set():
            return self.outcome
        stopped = self.identifier is not None and self.engine.stop(
            self.identifier, deadline=deadline
        )
        if stopped:
            self.outcome = {
                "execution": "completed" if reason is None else "failed",
                "reason": reason,
                "worker_instance": "rootless-container:" + str(self.identifier),
            }
            with (self.directory / ".stopped").open("xb") as evidence:
                evidence.write(rfc8785.dumps(self.outcome))
                evidence.flush()
                os.fsync(evidence.fileno())
            # A container with an unknown state can still read its input, so the
            # staged artifacts stay until the engine reports that it stopped.
            self.cleanup(self.directory)
        self.finished.set()
        if self.process is not None:
            self.process.terminate()
        return self.outcome


class Launcher:
    """Bound admission and preserve stable job identities across launcher restarts."""

    def __init__(
        self,
        catalog: LauncherCatalog,
        engine: RootlessEngine,
        directory: Path,
        *,
        transfers: int = 2,
    ) -> None:
        """Require a private operator state directory separate from runtime/worker storage."""
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        metadata = directory.stat()
        if directory.is_symlink() or metadata.st_uid != os.getuid() or metadata.st_mode & 0o077:
            raise ServiceFault("unsafe_launcher_state")
        self.catalog, self.engine, self.directory = catalog, engine, directory
        self.jobs: dict[str, LauncherJob] = {}
        self.lock = threading.Lock()
        self.readiness_lock = threading.Lock()
        self.inputs = LauncherInputs(directory, transfers)
        self.unreconciled = any(
            entry.is_dir()
            and not entry.name.startswith(("probe-", UPLOAD_PREFIX))
            and not (entry / ".stopped").is_file()
            for entry in directory.iterdir()
        )
        self.creating = 0
        self.admission = threading.BoundedSemaphore(32)
        self.verified_at = 0.0

    def ready(self) -> None:
        """Cache actual probes briefly; every worker repeats verification before handler import."""
        with self.readiness_lock:
            if self.unreconciled:
                raise ServiceFault("launcher_reconciliation_required")
            if time.monotonic() - self.verified_at < 30:
                return
            for index, handler in enumerate(self.catalog.handlers.values()):
                directory = self.directory / f"probe-{index}"
                directory.mkdir(mode=0o755, exist_ok=True)
                self.engine.ready(handler, directory)
            self.verified_at = time.monotonic()

    def _select(self, agent: str, job: Any) -> InstalledContainer:
        """Require an installed handler and this agent's own current job."""
        if not isinstance(job, dict):
            raise ServiceFault("invalid_request", 400)
        handler = self.catalog.select(job)
        remaining = (datetime.fromisoformat(job["completeBy"]) - datetime.now(UTC)).total_seconds()
        if (
            job["agentId"] != agent
            or not 0 < remaining <= 86400
            or job["state"] not in {"starting", "running"}
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        return handler

    def _admit(self, artifacts: int = 0) -> None:
        """Bound one more job, its artifacts and the disk; the caller holds the lock."""
        active = self.creating + sum(
            not item.finished.is_set()
            or "worker_instance" not in item.outcome
            or not item.events.empty()
            for item in self.jobs.values()
        )
        if active >= 64 or len(list(self.directory.iterdir())) >= 4096:
            raise ServiceFault("busy", 429)
        disk = os.statvfs(self.directory)
        needed = (active + 1) * OUTPUT_BYTES + self.inputs.reserved + artifacts + 4194304
        if disk.f_bavail * disk.f_frsize < needed:
            raise ServiceFault("storage_pressure")

    def stage(self, agent: str, body: dict[str, Any]) -> dict[str, bool]:
        """Reserve space for the received artifacts of one exact job, before its launch."""
        if set(body) != {"job", "artifacts"}:
            raise ServiceFault("invalid_request", 400)
        job = body["job"]
        self._select(agent, job)
        if job["role"] != "capability":
            raise ServiceFault("job_authority_unavailable", 403)
        entries, size = declared_artifacts(job, body["artifacts"])
        if not self.admission.acquire(blocking=False):
            raise ServiceFault("busy", 429)
        try:
            self.ready()
            key = hashlib.sha256((agent + job["jobId"]).encode()).hexdigest()
            with self.lock:
                if (self.directory / key).exists():
                    raise ServiceFault("job_already_dispatched", 409)
                self._admit(size)
                self.inputs.open(agent, key, job, entries, size)
            return {"staging": True}
        finally:
            self.admission.release()

    def launch(self, agent: str, body: dict[str, Any]) -> dict[str, str]:
        """Authorise identity/catalog before allocating a bounded durable launch intent.

        ``artifacts`` is the number of files that the runtime staged for this job.
        It is required when the job lists input references: a reference without
        staged bytes is only a name, and the worker cannot open it.
        """
        if (
            set(body) - {"constraints", "artifacts"} != {"job", "input"}
            or not isinstance(body["job"], dict)
            or not isinstance(body.get("constraints", {}), dict)
            or type(body.get("artifacts", 0)) is not int
        ):
            raise ServiceFault("invalid_request", 400)
        job, count = body["job"], body.get("artifacts", 0)
        handler = self._select(agent, job)
        if job["inputRefs"] and "artifacts" not in body:
            raise ServiceFault("invalid_request", 400)
        if not self.admission.acquire(blocking=False):
            raise ServiceFault("busy", 429)
        try:
            self.ready()
            key = hashlib.sha256((agent + job["jobId"]).encode()).hexdigest()
            with self.lock:
                self._admit()
                directory = self.directory / key
                # The new directory is the exclusive intent. fsync the parent before
                # any engine interaction so restart cannot silently repeat a launch.
                if directory.exists():
                    raise ServiceFault("job_already_dispatched", 409)
                if count or self.inputs.holds(key):
                    self.inputs.launch(key, job, count, directory)
                else:
                    directory.mkdir(mode=0o700)
                descriptor = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
                self.creating += 1
            try:
                launched = LauncherJob(
                    self.engine,
                    handler,
                    job,
                    directory,
                    body["input"],
                    constraints=body.get("constraints"),
                    cleanup=self.inputs.stopped,
                )
            except BaseException:
                # Any ambiguous engine create consumes capacity until operator
                # reconciliation; the exclusive intent survives process failure.
                self.unreconciled = True
                raise
            finally:
                with self.lock:
                    self.creating -= 1
            with self.lock:
                self.jobs[launched.token] = launched
            if (directory / ".stop-requested").exists():
                launched.stop()
            else:
                launched.start()
            return {"session": launched.token}
        finally:
            self.admission.release()

    def upload(
        self,
        agent: str,
        identifier: str,
        generation: int,
        index: int,
        length: int,
        read: Callable[[int], bytes],
    ) -> dict[str, bool]:
        """Receive the next artifact of a job that this same certificate staged."""
        key = hashlib.sha256((agent + identifier).encode()).hexdigest()
        self.inputs.receive(key, generation, index, length, read)
        return {"stored": True}

    def close_job(self, agent: str, identifier: str) -> dict[str, Any]:
        """Fence delayed launch by certificate-bound stable job ID, even without a session.

        A creating or interrupted intent stays unknown until its exact container
        can be inspected. An absent intent is durably closed before acknowledging
        never-started. Neither path retries an uncertain engine command.
        """
        if str(UUID(identifier)) != identifier or UUID(identifier).version != 4:
            raise ServiceFault("invalid_request", 400)
        key = hashlib.sha256((agent + identifier).encode()).hexdigest()
        with self.lock:
            existing = next(
                (
                    job
                    for job in self.jobs.values()
                    if job.job["agentId"] == agent and job.job["jobId"] == identifier
                ),
                None,
            )
            directory = self.directory / key
            self.inputs.discard(key)
            if existing is None:
                if not directory.exists():
                    if len(list(self.directory.iterdir())) >= 4096:
                        raise ServiceFault("busy", 429)
                    directory.mkdir(mode=0o700)
                    outcome: dict[str, Any] = {"execution": "not_started", "launch_closed": True}
                    marker = directory / ".stopped"
                elif (directory / ".stopped").is_file():
                    retained = decode_value((directory / ".stopped").read_bytes(), max_bytes=65536)
                    if not isinstance(retained, dict):
                        raise ServiceFault("launcher_stop_unknown")
                    return retained
                else:
                    outcome = {"execution": "unknown", "reason": "launcher_stop_unknown"}
                    marker = directory / ".stop-requested"
                if not marker.exists():
                    with marker.open("xb") as output:
                        output.write(rfc8785.dumps(outcome))
                        output.flush()
                        os.fsync(output.fileno())
                    for path in (directory, self.directory):
                        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
                        try:
                            os.fsync(descriptor)
                        finally:
                            os.close(descriptor)
                return outcome
        return existing.stop()

    def observe_job(self, agent: str, identifier: str) -> dict[str, Any]:
        """Report what is known about one job; change no job, marker or container.

        ``absent`` proves nothing: a delayed launch can still arrive. Only ``close_job``
        ends that possibility.
        """
        if str(UUID(identifier)) != identifier or UUID(identifier).version != 4:
            raise ServiceFault("invalid_request", 400)
        directory = self.directory / hashlib.sha256((agent + identifier).encode()).hexdigest()
        with self.lock:
            running = any(
                job.job["agentId"] == agent
                and job.job["jobId"] == identifier
                and not job.finished.is_set()
                for job in self.jobs.values()
            )
            if running:
                return {"observation": "running"}
            if not directory.is_dir():
                return {"observation": "absent"}
            try:
                retained = decode_value((directory / ".stopped").read_bytes(), max_bytes=65536)
            except OSError, ValueError, ServiceFault:
                return {"observation": "unknown"}
        if not isinstance(retained, dict):
            return {"observation": "unknown"}
        if retained == {"execution": "not_started", "launch_closed": True}:
            return {"observation": "never_started"}
        if isinstance(retained.get("worker_instance"), str):
            return {"observation": "stopped"}
        return {"observation": "unknown"}

    def session(self, agent: str, token: str) -> LauncherJob:
        """Require the certificate and opaque session together; job IDs grant no authority."""
        with self.lock:
            job = self.jobs.get(token)
        if job is None or job.job["agentId"] != agent:
            raise ServiceFault("job_authority_unavailable", 403)
        return job
