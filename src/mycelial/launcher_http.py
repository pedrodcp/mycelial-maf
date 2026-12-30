"""Expose a private mTLS launcher endpoint, never a general container-engine API."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import re
import socket
import ssl
import threading
from collections.abc import Callable, Iterator, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import rfc8785
from pydantic import BaseModel, ConfigDict

from mycelial.launcher import InstalledContainer, LauncherCatalog
from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_inputs import UPLOAD_IDLE_SECONDS, UPLOAD_SECONDS
from mycelial.launcher_jobs import Launcher
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_value
from mycelial.trusted_process import ProcessOutcome, StagedInput, WorkerNotStarted
from mycelial.worker_channel import OUTPUT_BYTES
from mycelial.worker_limits import ARTIFACT_INPUT_BYTES

REFUSALS = {
    "busy",
    "job_already_dispatched",
    "job_authority_unavailable",
    "invalid_request",
    "installed_handler_unavailable",
}
UPLOAD_REFUSALS = REFUSALS | {
    "artifact_digest_mismatch",
    "artifact_length_mismatch",
    "artifact_staging_failed",
    "payload_too_large",
    "storage_pressure",
}
UPLOAD_PATH = re.compile(
    r"/v1/upload/([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})/([1-9][0-9]{0,8})/([0-9]{1,2})"
)


class LauncherConnection(BaseModel):
    """Keep per-agent client credentials outside jobs and require verified server TLS."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    origin: str
    ca_file: str
    certificate: str
    private_key: str

    def context(self) -> ssl.SSLContext:
        """Load integrity-protected public trust and a private local identity key."""
        parsed = urlsplit(self.origin)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.path not in {"", "/"}
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ServiceFault("invalid_launcher_configuration")
        _read_file(Path(self.private_key), 16384, private=True)
        for name in (self.ca_file, self.certificate):
            _read_file(Path(name), 65536, private=False, integrity=True)
        context = ssl.create_default_context(cafile=self.ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.load_cert_chain(self.certificate, self.private_key)
        return context


def _chunks(item: StagedInput) -> Iterator[bytes]:
    """Read the declared number of bytes, never more, and always release the reader."""
    remaining = item.size
    try:
        reader = item.open()
        try:
            while data := reader.read():
                remaining -= len(data)
                if remaining < 0:
                    raise ServiceFault("artifact_length_mismatch", 409)
                yield data
        finally:
            reader.close()
    except OSError:
        raise ServiceFault("artifact_staging_failed", 503) from None
    if remaining:
        raise ServiceFault("artifact_length_mismatch", 409)


class LauncherClient:
    """Use short-lived bounded control calls; never retry launch after ambiguous transport loss."""

    def __init__(self, settings: LauncherConnection) -> None:
        """Bind one immutable TLS identity and origin."""
        self.context = settings.context()
        self.origin = urlsplit(settings.origin)

    def call(self, operation: str, body: dict[str, Any]) -> dict[str, Any]:
        """Read a fixed-size response without redirects, proxy inheritance or credential logging."""
        content = rfc8785.dumps(body)
        if len(content) > OUTPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        connection = http.client.HTTPSConnection(
            str(self.origin.hostname), self.origin.port or 443, context=self.context, timeout=25
        )
        try:
            connection.request(
                "POST",
                "/v1/" + operation,
                body=content,
                headers={"Content-Type": "application/json"},
            )
            return self._answer(connection, UPLOAD_REFUSALS if operation == "stage" else REFUSALS)
        except OSError, http.client.HTTPException, ValueError:
            raise ServiceFault("launcher_unavailable") from None
        finally:
            connection.close()

    def _answer(
        self, connection: http.client.HTTPSConnection, refusals: set[str]
    ) -> dict[str, Any]:
        response = connection.getresponse()
        value = decode_value(response.read(OUTPUT_BYTES + 1), max_bytes=OUTPUT_BYTES)
        if not isinstance(value, dict):
            raise ServiceFault("launcher_unavailable")
        if response.status != 200:
            code = value.get("code")
            raise ServiceFault(
                code if code in refusals else "launcher_unavailable", response.status
            )
        return value

    def upload(self, job: dict[str, Any], index: int, item: StagedInput) -> None:
        """Send one artifact's exact bytes; each chunk passed the reader's authority checks."""
        connection = http.client.HTTPSConnection(
            str(self.origin.hostname), self.origin.port or 443, context=self.context, timeout=25
        )
        try:
            try:
                connection.request(
                    "POST",
                    f"/v1/upload/{job['jobId']}/{job['generation']}/{index}",
                    body=_chunks(item),
                    headers={
                        "Content-Type": "application/octet-stream",
                        "Content-Length": str(item.size),
                    },
                )
            except OSError:
                # The launcher can refuse and close before it has read all bytes.
                # Its answer, when it still arrives, says why.
                if connection.sock is None:
                    raise
            self._answer(connection, UPLOAD_REFUSALS)
        except OSError, http.client.HTTPException, ValueError:
            raise ServiceFault("launcher_unavailable") from None
        finally:
            connection.close()

    def ready(self) -> None:
        """Require effective rootless confinement on the remote host."""
        if self.call("ready", {}) != {"ready": True}:
            raise ServiceFault("launcher_unavailable")


class RestrictedProcess:
    """Adapt the launcher to the same runtime-owned job/action interface as trusted workers."""

    def __init__(self, client: LauncherClient) -> None:
        """Retain credentials only in the runtime transport, not job frames."""
        self.client = client

    def run(
        self,
        handler: InstalledContainer,
        job: dict[str, Any],
        value: Any,
        *,
        guard: Callable[[], None] | None = None,
        action: Callable[[dict[str, Any]], Any] | None = None,
        inputs: Sequence[StagedInput] = (),
        constraints: dict[str, Any] | None = None,
    ) -> ProcessOutcome:
        """Re-authorise every broker action; failed observation keeps reservations unknown.

        Non-empty ``constraints`` are sent beside the input so the launcher can
        deliver them to the handler; an empty set keeps the original request body.

        ``inputs`` are sent and verified before the launch. When one is refused,
        the final ``close`` removes the earlier ones and no worker starts.
        """
        from datetime import UTC, datetime

        if handler.registration["handlerRef"] != job["handlerRef"]:
            raise WorkerNotStarted("installed_handler_unavailable", 403)
        if guard is not None:
            try:
                guard()
            except ServiceFault as error:
                raise WorkerNotStarted(error.code, error.status) from None
        watching = threading.Event()
        authority_error: ServiceFault | None = None

        def watch_authority() -> None:
            nonlocal authority_error
            while not watching.wait(0.2):
                try:
                    if guard is not None:
                        guard()
                except Exception as error:
                    authority_error = (
                        error
                        if isinstance(error, ServiceFault)
                        else ServiceFault("job_authority_unavailable")
                    )
                    # Stable identity closes delayed launch too. This transport
                    # never waits for the ordinary job channel or a broker reply.
                    try:
                        self.client.call("close", {"jobId": job["jobId"]})
                    except ServiceFault:
                        pass
                    return

        watcher = threading.Thread(target=watch_authority, daemon=True)
        watcher.start()
        result: Any = None
        seen = False
        ready = job["role"] == "capability"
        execution, reason = "failed", None
        try:
            body: dict[str, Any] = {"job": job, "input": value}
            if constraints:
                body["constraints"] = constraints
            if job["inputRefs"]:
                body["artifacts"] = len(inputs)
            if inputs:
                self._send(job, inputs, guard)
            launched = self.client.call("launch", body)
            token = launched.get("session")
            if not isinstance(token, str) or re.fullmatch(r"[A-Za-z0-9_-]{43}", token) is None:
                raise ServiceFault("launcher_unavailable")
            sequence = 0
            while datetime.now(UTC) < datetime.fromisoformat(job["completeBy"]):
                if guard is not None:
                    guard()
                response = self.client.call("poll", {"session": token})
                if "outcome" in response:
                    outcome = response["outcome"]
                    execution = (
                        "completed" if outcome["execution"] == "completed" and seen else "failed"
                    )
                    reason = outcome.get("reason")
                    break
                if "event" not in response:
                    continue
                frame = response["event"]
                if (
                    frame["jobId"] != job["jobId"]
                    or frame["generation"] != job["generation"]
                    or frame["sequence"] != sequence
                    or seen
                ):
                    raise ServiceFault("invalid_worker_frame", 400)
                sequence += 1
                if frame["kind"] == "ready" and not ready:
                    ready = True
                elif frame["kind"] == "result" and ready:
                    seen, result = True, frame["payload"]
                elif (
                    frame["kind"] == "action_request"
                    and job["role"] == "capability"
                    and action is not None
                ):
                    if guard is not None:
                        guard()
                    self.client.call("action", {"session": token, "sequence": frame["sequence"]})
                    reply = action(frame["payload"])
                    self.client.call("reply", {"session": token, "value": reply})
                else:
                    raise ServiceFault("invalid_worker_frame", 400)
            else:
                reason = "deadline_elapsed"
        except ServiceFault as error:
            reason = error.code
        finally:
            # Observe stopping through a reserved control call, including an
            # ambiguous launch reply. Lost/creating intents cannot invent exit.
            try:
                stopped = self.client.call("close", {"jobId": job["jobId"]})
            finally:
                watching.set()
                watcher.join(timeout=0.1)
        instance = stopped.get("worker_instance")
        if stopped.get("execution") == "not_started" and stopped.get("launch_closed") is True:
            return ProcessOutcome(
                "not_started",
                reason=reason,
                worker_instance="launcher-never-started:" + job["jobId"],
            )
        if not isinstance(instance, str) or not instance.startswith("rootless-container:"):
            raise ServiceFault("launcher_stop_unknown")
        if authority_error is not None:
            reason = authority_error.code
        if reason == "task_stop_requested":
            execution = "stopped"
        return ProcessOutcome(execution, result, reason, instance)

    def _send(
        self,
        job: dict[str, Any],
        inputs: Sequence[StagedInput],
        guard: Callable[[], None] | None,
    ) -> None:
        artifacts = [
            {"artifactRef": item.reference, "sourceRef": item.source, "sizeBytes": item.size}
            for item in inputs
        ]
        self.client.call("stage", {"job": job, "artifacts": artifacts})
        for index, item in enumerate(inputs):
            if guard is not None:
                guard()
            self.client.upload(job, index, item)


class LauncherServer(ThreadingHTTPServer):
    """Bound TLS handshakes/HTTP threads and isolate launch admission from stopping."""

    daemon_threads = True
    request_queue_size = 32

    def __init__(
        self,
        address: tuple[str, int],
        launcher: Launcher,
        context: ssl.SSLContext,
        agents: dict[str, str],
        observers: dict[str, str] | None = None,
    ) -> None:
        """Map exact client-certificate fingerprints to operator-provisioned agents.

        An observer can only read the job states of its one agent. No certificate is
        an agent and an observer.
        """
        observers = observers or {}
        if agents.keys() & observers.keys():
            raise ServiceFault("invalid_launcher_configuration")
        for fingerprint, agent in (*agents.items(), *observers.items()):
            if re.fullmatch(r"[0-9a-f]{64}", fingerprint) is None or str(UUID(agent)) != agent:
                raise ServiceFault("invalid_launcher_configuration")
        self.launcher, self.context, self.agents = launcher, context, agents
        self.observers = observers
        self.requests = threading.BoundedSemaphore(96)
        self.ordinary = threading.BoundedSemaphore(80)
        self.ingress_lock = threading.Lock()
        self.ingress_bytes = 0
        super().__init__(address, LauncherRequest)

    def process_request(self, request: Any, client_address: Any) -> None:
        """Refuse excess raw connections before allocating threads or parsing TLS."""
        if not self.requests.acquire(blocking=False):
            self.shutdown_request(request)
            return
        super().process_request(request, client_address)

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        """Perform bounded mutual TLS in a worker, preserving accept-loop/control availability."""
        try:
            request.settimeout(2)
            secured = self.context.wrap_socket(request, server_side=True)

            super().process_request_thread(secured, client_address)
        except OSError:
            self.shutdown_request(request)
        finally:
            self.requests.release()

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Suppress ordinary backend tracebacks containing untrusted requests or local paths."""


class LauncherInput(io.BufferedReader):
    """Cap aggregate request-line/header bytes before standard-library HTTP parsing."""

    header_bytes = 0

    def readline(self, size: int | None = -1) -> bytes:
        """Reject a slow or fragmented collection of individually legal oversized headers."""
        remaining = 65536 - self.header_bytes
        line = super().readline(
            min(size if size is not None and size >= 0 else 65537, remaining + 1)
        )
        self.header_bytes += len(line)
        if self.header_bytes > 65536:
            raise http.client.LineTooLong("launcher headers")
        return line


class LauncherRequest(BaseHTTPRequestHandler):
    """Expose a fixed set of operations after certificate authentication and strict parsing."""

    server: LauncherServer

    def setup(self) -> None:
        """Wrap the raw socket reader before any HTTP request bytes are consumed."""
        super().setup()
        self.rfile.close()
        self.rfile = LauncherInput(self.connection.makefile("rb", buffering=0))

    def expire(self) -> None:
        """Interrupt socket I/O even while buffered file objects still reference the socket."""
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def handle(self) -> None:
        """Bound the entire header phase, including clients sending a slow trickle."""
        self.header_deadline = threading.Timer(3, self.expire)
        self.header_deadline.daemon = True
        self.header_deadline.start()
        try:
            super().handle()
        finally:
            self.header_deadline.cancel()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        """Do not log session tokens, peer content or TLS identities."""

    def do_POST(self) -> None:
        """Reject ambiguous framing, unknown fields and cross-agent session substitution."""
        acquired = False
        reserved = 0
        try:
            self.header_deadline.cancel()
            if not isinstance(self.connection, ssl.SSLSocket):
                raise ServiceFault("job_authority_unavailable", 403)
            certificate = self.connection.getpeercert(binary_form=True)
            fingerprint = hashlib.sha256(certificate or b"").hexdigest()
            identities = self.server.observers if self.path == "/v1/observe" else self.server.agents
            agent = identities.get(fingerprint)
            if agent is None:
                raise ServiceFault("job_authority_unavailable", 403)
            if self.path not in {"/v1/stop", "/v1/close"}:
                acquired = self.server.ordinary.acquire(blocking=False)
                if not acquired:
                    raise ServiceFault("busy", 429)
            upload = UPLOAD_PATH.fullmatch(self.path)
            lengths = self.headers.get_all("Content-Length", [])
            if (
                len(lengths) != 1
                or re.fullmatch(r"[0-9]{1,8}", lengths[0]) is None
                or self.headers.get("Transfer-Encoding") is not None
                or self.headers.get("Content-Type")
                != ("application/octet-stream" if upload else "application/json")
            ):
                raise ServiceFault("invalid_request", 400)
            length = int(lengths[0])
            if upload is not None:
                self.respond(200, self.upload(agent, upload, length))
                return
            if not 1 <= length <= OUTPUT_BYTES:
                raise ServiceFault("payload_too_large", 413)
            with self.server.ingress_lock:
                if self.server.ingress_bytes + length > 2 * OUTPUT_BYTES:
                    raise ServiceFault("busy", 429)
                self.server.ingress_bytes += length
                reserved = length
            # A socket timeout alone resets for every read. The wall timer bounds
            # slow trickle bodies as well as individual reads.
            deadline = threading.Timer(3, self.expire)
            deadline.daemon = True
            deadline.start()
            try:
                content = self.rfile.read(length)
            finally:
                deadline.cancel()
            if len(content) != length:
                raise ServiceFault("invalid_request", 400)
            body = decode_value(content, max_bytes=OUTPUT_BYTES)
            if not isinstance(body, dict):
                raise ServiceFault("invalid_request", 400)
            result = self.dispatch(agent, body)
            self.respond(200, result)
        except ServiceFault as error:
            self.respond(error.status, {"code": error.code})
        except OSError, ValueError, TypeError, KeyError:
            self.respond(400, {"code": "invalid_request"})
        finally:
            with self.server.ingress_lock:
                self.server.ingress_bytes -= reserved
            if acquired:
                self.server.ordinary.release()
            self.close_connection = True

    def upload(self, agent: str, path: re.Match[str], length: int) -> dict[str, Any]:
        """Stream one artifact to the disk; its bytes never enter the ingress memory budget."""
        if length > ARTIFACT_INPUT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        # The runtime checks its authority between two chunks, so the peer may
        # pause. The wall timer still ends a body that arrives too slowly.
        self.connection.settimeout(UPLOAD_IDLE_SECONDS)
        deadline = threading.Timer(UPLOAD_SECONDS, self.expire)
        deadline.daemon = True
        deadline.start()
        try:
            return dict(
                self.server.launcher.upload(
                    agent, path[1], int(path[2]), int(path[3]), length, self.receive
                )
            )
        finally:
            deadline.cancel()

    def receive(self, size: int) -> bytes:
        """Return the bytes that arrived, or nothing after the peer has stopped."""
        try:
            return self.rfile.read1(size)
        except OSError:
            return b""

    def dispatch(self, agent: str, body: dict[str, Any]) -> dict[str, Any]:
        """Select bound session authority before using any received operation data."""
        launcher = self.server.launcher
        if self.path == "/v1/ready" and not body:
            launcher.ready()
            return {"ready": True}
        if self.path == "/v1/stage":
            return dict(launcher.stage(agent, body))
        if self.path == "/v1/launch":
            return launcher.launch(agent, body)
        if self.path == "/v1/observe":
            if set(body) != {"jobId"} or not isinstance(body["jobId"], str):
                raise ServiceFault("invalid_request", 400)
            return launcher.observe_job(agent, body["jobId"])
        if self.path == "/v1/close":
            if set(body) != {"jobId"} or not isinstance(body["jobId"], str):
                raise ServiceFault("invalid_request", 400)
            return launcher.close_job(agent, body["jobId"])
        if self.path not in {"/v1/poll", "/v1/reply", "/v1/stop", "/v1/action"}:
            raise ServiceFault("not_found", 404)
        expected = {"session"}
        if self.path == "/v1/reply":
            expected.add("value")
        elif self.path == "/v1/action":
            expected.add("sequence")
        if set(body) != expected or not isinstance(body.get("session"), str):
            raise ServiceFault("invalid_request", 400)
        job = launcher.session(agent, body["session"])
        if self.path == "/v1/poll":
            return job.poll()
        if self.path == "/v1/stop":
            return job.stop()
        if self.path == "/v1/action":
            job.authorize_action(body["sequence"])
            return {"admitted": True}
        job.reply(body["value"])
        return {"accepted": True}

    def respond(self, status: int, body: dict[str, Any]) -> None:
        """Bound JSON and close every response; never reflect raw engine exceptions."""
        content = rfc8785.dumps(body)
        if len(content) > OUTPUT_BYTES:
            status, content = 413, b'{"code":"payload_too_large"}'
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(content)
        except OSError:
            pass


def main() -> None:
    """Run an operator-configured host user service using a private JSON configuration."""
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    arguments = parser.parse_args()
    config = json.loads(_read_file(arguments.config, 1048576, private=True))
    # Observers are optional: a launcher without them refuses each observation.
    observers = config.pop("observers", {})
    # Each agent can hold this many times 64 MiB of staged artifacts.
    transfers = config.pop("concurrent_transfers", 2)
    if set(config) != {
        "listen_host",
        "listen_port",
        "ca_file",
        "certificate",
        "private_key",
        "agents",
        "catalog",
        "engine_socket",
        "seccomp",
        "seccomp_sha256",
        "state_directory",
    }:
        raise ServiceFault("invalid_launcher_configuration")
    if not config["agents"] or len(config["agents"]) > 64 or len(observers) > 64:
        raise ServiceFault("invalid_launcher_configuration")
    _read_file(Path(config["private_key"]), 16384, private=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=config["ca_file"])
    context.load_cert_chain(config["certificate"], config["private_key"])
    launcher = Launcher(
        LauncherCatalog(Path(config["catalog"])),
        RootlessEngine(
            Path(config["engine_socket"]), Path(config["seccomp"]), config["seccomp_sha256"]
        ),
        Path(config["state_directory"]),
        transfers=transfers,
    )
    launcher.ready()
    with LauncherServer(
        (config["listen_host"], config["listen_port"]),
        launcher,
        context,
        config["agents"],
        observers,
    ) as server:
        server.serve_forever(poll_interval=0.1)


if __name__ == "__main__":
    main()
