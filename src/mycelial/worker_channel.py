"""Exchange bounded, job-bound frames; stream possession supplies local authority."""

from __future__ import annotations

import fcntl
import hashlib
import io
import os
import re
import stat
import struct
import sys
from pathlib import Path
from typing import Any, BinaryIO
from uuid import UUID, uuid4

import rfc8785

from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body, decode_value
from mycelial.worker_limits import FRAME_BYTES as FRAME_BYTES
from mycelial.worker_limits import OUTPUT_BYTES as OUTPUT_BYTES

_DECISION_CHANNEL: JobChannel | None = None

ARTIFACT_FOLDER = "artifacts"
ARTIFACT_MANIFEST = "manifest.json"
ARTIFACT_MANIFEST_BYTES = 65536
# Resolved by the worker entrypoint before handler code runs, so a handler's
# chdir cannot redirect artifact lookups. None outside a trusted-process job.
ARTIFACT_ROOT: Path | None = None
_ARTIFACT_KEYS = ("ownerAgentId", "artifactId", "sha256")


class ArtifactInput(io.RawIOBase):
    """Read one staged artifact; the full read must match the recorded digest.

    The runtime verified the copy before launch. The end-of-stream recheck
    catches accidental change only: a trusted process runs as the same user
    and could rewrite both the file and the manifest. It is not isolation.
    """

    def __init__(self, descriptor: int, size: int, sha256: str) -> None:
        """Own one read-only descriptor opened by ``JobChannel.artifact``."""
        super().__init__()
        self._descriptor, self._size, self._sha256 = descriptor, size, sha256
        self._digest, self._position = hashlib.sha256(), 0

    def readable(self) -> bool:
        """Staged input is read-only."""
        return True

    def readinto(self, buffer: Any) -> int:
        """Fill ``buffer`` from the staged file, verifying length and digest at the end."""
        view = memoryview(buffer).cast("B")
        data = os.read(self._descriptor, min(len(view), self._size - self._position))
        if data:
            self._digest.update(data)
            self._position += len(data)
            view[: len(data)] = data
            return len(data)
        if len(view) and (self._position != self._size or self._digest.hexdigest() != self._sha256):
            raise ServiceFault("artifact_digest_mismatch", 409)
        return 0

    def close(self) -> None:
        """Release the descriptor."""
        if not self.closed and self._descriptor >= 0:
            os.close(self._descriptor)
            self._descriptor = -1
        super().close()


def _same_artifact(left: Any, right: Any) -> bool:
    return isinstance(left, dict) and all(
        isinstance(left.get(key), str) and left.get(key) == right.get(key) for key in _ARTIFACT_KEYS
    )


def prepare_decision_channel() -> None:
    """Finish trusted channel setup before the host starts the decision time budget."""
    global _DECISION_CHANNEL
    _DECISION_CHANNEL = JobChannel.connect()
    sys.stdout.buffer.write(_DECISION_CHANNEL.stream.encode("ready", {}))
    sys.stdout.buffer.flush()


def _require_utf8(content: bytes) -> None:
    # json.loads(bytes) also accepts UTF-16/32 and BOMs; this channel does not.
    try:
        content.decode("utf-8")
    except UnicodeError:
        raise ServiceFault("invalid_worker_frame", 400) from None
    if content.startswith(b"\xef\xbb\xbf"):
        raise ServiceFault("invalid_worker_frame", 400)


def stage(value: Any, directory: Path, *, sealed: str | None = None) -> dict[str, Any]:
    """Represent large job-local data by an opaque reference, never a supplied path.

    ``sealed`` names one directory of the launcher that has its own budget.
    """
    content = rfc8785.dumps(value)
    if len(content) <= FRAME_BYTES - 1024:
        return {"mode": "inline", "value": value}
    if len(content) > OUTPUT_BYTES:
        raise ServiceFault("payload_too_large", 413)
    identifier = uuid4()
    # Both directions share this private directory. Serialize aggregate charging
    # across the runtime and SDK without waiting on a worker-held file lock.
    descriptor = os.open(directory / ".stage.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        total = 0
        with os.scandir(directory) as entries:
            for count, entry in enumerate(entries):
                metadata = entry.stat(follow_symlinks=False)
                if entry.name == sealed and stat.S_ISDIR(metadata.st_mode):
                    continue
                if count >= 256 or not stat.S_ISREG(metadata.st_mode):
                    raise ServiceFault("staging_limit_reached", 413)
                total += metadata.st_size
        if total + len(content) > OUTPUT_BYTES:
            raise ServiceFault("staging_limit_reached", 413)
        path = directory / str(identifier)
        with path.open("xb") as output:
            path.chmod(0o600)
            output.write(content)
    except BlockingIOError:
        raise ServiceFault("rate_limited", 429) from None
    finally:
        os.close(descriptor)
    return {
        "mode": "staged",
        "artifactId": str(identifier),
        "sha256": hashlib.sha256(content).hexdigest(),
    }


def unstage(payload: Any, directory: Path, *, readonly: bool = False) -> Any:
    """Open only bounded regular job-local content with its exact recorded digest."""
    if not isinstance(payload, dict):
        raise ServiceFault("invalid_worker_frame", 400)
    if set(payload) == {"mode", "value"} and payload["mode"] == "inline":
        return payload["value"]
    if set(payload) != {"mode", "artifactId", "sha256"} or payload["mode"] != "staged":
        raise ServiceFault("invalid_worker_frame", 400)
    if (
        not isinstance(payload["artifactId"], str)
        or not isinstance(payload["sha256"], str)
        or re.fullmatch(r"[0-9a-f]{64}", payload["sha256"]) is None
    ):
        raise ServiceFault("invalid_worker_frame", 400)
    try:
        identifier = UUID(payload["artifactId"])
    except ValueError:
        raise ServiceFault("invalid_worker_frame", 400) from None
    if identifier.version != 4 or str(identifier) != payload["artifactId"]:
        raise ServiceFault("invalid_worker_frame", 400)
    content = _read_file(
        directory / str(identifier), OUTPUT_BYTES, private=not readonly, integrity=True
    )
    if hashlib.sha256(content).hexdigest() != payload["sha256"]:
        raise ServiceFault("invalid_worker_frame", 400)
    _require_utf8(content)
    value = decode_value(content, max_bytes=OUTPUT_BYTES)
    # Staging is single-use channel transport, not durable artifact storage.
    if not readonly:
        (directory / str(identifier)).unlink()
    return value


class FrameStream:
    """Bind strict per-direction sequences to one already authenticated local stream."""

    def __init__(self, job: str, generation: int) -> None:
        """Retain only non-secret routing identity, never a peer-provided session token."""
        self.job, self.generation = job, generation
        self.sent = self.received = self.output_bytes = 0

    def encode(self, kind: str, payload: Any) -> bytes:
        """Encode one versioned frame; callers stage content exceeding this bound."""
        frame = dict(
            jobId=self.job,
            generation=self.generation,
            sequence=self.sent,
            kind=kind,
            payload=payload,
        )
        validate_record("WorkerChannelFrame", frame)
        content = rfc8785.dumps(frame)
        if len(content) > FRAME_BYTES:
            raise ServiceFault("payload_too_large", 413)
        self.sent += 1
        return struct.pack("!I", len(content)) + content

    def decode(self, content: bytes) -> dict[str, Any]:
        """Reject substitution, coercion and replay before dispatching any operation."""
        _require_utf8(content)
        frame = decode_body(content)
        validate_record("WorkerChannelFrame", frame)
        self.output_bytes += len(content) + 4
        if (
            frame["jobId"] != self.job
            or type(frame["generation"]) is not int
            or frame["generation"] != self.generation
            or type(frame["sequence"]) is not int
            or frame["sequence"] != self.received
            or self.output_bytes > OUTPUT_BYTES
        ):
            raise ServiceFault("invalid_worker_frame", 400)
        self.received += 1
        return frame


def read_frame(source: BinaryIO) -> bytes:
    """Read exactly one bounded length-prefixed payload; truncated streams fail closed."""
    header = source.read(4)
    if len(header) != 4:
        raise ServiceFault("invalid_worker_frame", 400)
    length = struct.unpack("!I", header)[0]
    if not 1 <= length <= FRAME_BYTES:
        raise ServiceFault("invalid_worker_frame", 400)
    content = source.read(length)
    if len(content) != length:
        raise ServiceFault("invalid_worker_frame", 400)
    return content


def _open_staged(folder: Path, entry: dict[str, Any]) -> io.BufferedReader:
    """Open one manifest entry's generated file, refusing anything malformed."""
    name, size, local = entry.get("file"), entry.get("sizeBytes"), entry.get("artifactRef")
    digest = local.get("sha256") if isinstance(local, dict) else None
    try:
        if (
            not isinstance(name, str)
            or str(UUID(name)) != name
            or type(size) is not int
            or not isinstance(digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise ValueError
    except ValueError:
        raise ServiceFault("artifact_input_unavailable", 404) from None
    try:
        descriptor = os.open(folder / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError:
        raise ServiceFault("artifact_input_unavailable", 404) from None
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            raise OSError("unexpected_staged_file")
    except OSError:
        os.close(descriptor)
        raise ServiceFault("artifact_input_unavailable", 404) from None
    return io.BufferedReader(ArtifactInput(descriptor, size, digest))


def initial_frame(
    job: dict[str, Any], value: Any, constraints: dict[str, Any] | None = None
) -> tuple[str, Any]:
    """Choose the initial frame kind and payload for one job launch.

    ``constraints`` are the accepted request's constraints, already validated
    against the contract's ``supportedConstraints`` at acceptance. They travel
    beside the application input, never inside it, so a handler cannot confuse
    a requester limit with task data. Without constraints the frame is
    unchanged from earlier versions.
    """
    if constraints is not None and not isinstance(constraints, dict):
        raise ServiceFault("invalid_request", 400)
    if "checkpointRef" in job:
        if constraints:
            if not isinstance(value, dict) or set(value) != {"input", "checkpoint"}:
                raise ServiceFault("invalid_request", 400)
            value = {**value, "constraints": constraints}
        return "checkpoint_input", value
    if constraints:
        return "constrained_input", {"input": value, "constraints": constraints}
    return "input", value


class JobChannel:
    """Expose only input, constraints, result and broker actions to an installed script."""

    def __init__(
        self,
        stream: FrameStream,
        value: Any,
        *,
        checkpoint: Any = None,
        resuming: bool = False,
        constraints: dict[str, Any] | None = None,
    ) -> None:
        """Construct from the runtime's initial input frame using connect().

        ``constraints`` holds the accepted request's validated constraints, or an
        empty mapping when the request set none. Handlers apply them as limits
        that may only tighten the contract's own maxima.
        """
        self.stream, self.input = stream, value
        self.checkpoint, self.resuming = checkpoint, resuming
        self.constraints: dict[str, Any] = dict(constraints or {})

    @classmethod
    def connect(cls) -> JobChannel:
        """Accept the initial bound job input; identifiers alone grant no remote authority."""
        if _DECISION_CHANNEL is not None:
            return _DECISION_CHANNEL
        content = read_frame(sys.stdin.buffer)
        frame = decode_body(content)
        stream = FrameStream(frame["jobId"], frame["generation"])
        frame = stream.decode(content)
        if frame["kind"] not in {"input", "checkpoint_input", "constrained_input"}:
            raise ServiceFault("invalid_worker_frame", 400)
        directory = (
            Path("/input") if os.environ.get("MYCELIAL_RESTRICTED_CHANNEL") == "1" else Path.cwd()
        )
        value = unstage(frame["payload"], directory, readonly=directory == Path("/input"))
        if frame["kind"] == "checkpoint_input":
            if (
                not isinstance(value, dict)
                or set(value) - {"constraints"} != {"input", "checkpoint"}
                or not isinstance(value.get("constraints", {}), dict)
            ):
                raise ServiceFault("invalid_worker_frame", 400)
            return cls(
                stream,
                value["input"],
                checkpoint=value["checkpoint"],
                resuming=True,
                constraints=value.get("constraints"),
            )
        if frame["kind"] == "constrained_input":
            if (
                not isinstance(value, dict)
                or set(value) != {"input", "constraints"}
                or not isinstance(value["constraints"], dict)
            ):
                raise ServiceFault("invalid_worker_frame", 400)
            return cls(stream, value["input"], constraints=value["constraints"])
        return cls(stream, value)

    def result(self, value: Any) -> None:
        """Publish one untrusted result for independent provider schema validation."""
        sys.stdout.buffer.write(self.stream.encode("result", stage(value, Path.cwd())))
        sys.stdout.buffer.flush()
        if os.environ.get("MYCELIAL_RESTRICTED_CHANNEL") == "1":
            # Keep tmpfs output mounted until the launcher has copied and checked
            # it. The stop frame acknowledges receipt; it grants no action scope.
            reply = self.stream.decode(read_frame(sys.stdin.buffer))
            if reply["kind"] != "stop":
                raise ServiceFault("invalid_worker_frame", 400)

    def artifact(self, reference: dict[str, Any]) -> io.BufferedReader:
        """Open a staged received artifact named by this job, as a read-only stream.

        ``reference`` may be the artifact reference exactly as the task input
        names it (owner, artifact ID and SHA-256), or the job's local reference.
        Anything not staged for this job is refused. Handlers never see a path.
        A restricted worker reads them from its read-only input mount.
        """
        restricted = os.environ.get("MYCELIAL_RESTRICTED_CHANNEL") == "1"
        folder = Path("/input") / ARTIFACT_FOLDER if restricted else ARTIFACT_ROOT
        if folder is None:
            raise ServiceFault("artifact_input_unavailable", 404)
        try:
            manifest = decode_body(
                _read_file(
                    folder / ARTIFACT_MANIFEST,
                    ARTIFACT_MANIFEST_BYTES,
                    private=not restricted,
                    integrity=True,
                )
            )
        except ServiceFault:
            raise ServiceFault("artifact_input_unavailable", 404) from None
        entries = manifest.get("artifacts") if isinstance(manifest, dict) else None
        if not isinstance(entries, list):
            raise ServiceFault("artifact_input_unavailable", 404)
        for entry in entries:
            if not isinstance(entry, dict) or not (
                _same_artifact(reference, entry.get("sourceRef", {}))
                or _same_artifact(reference, entry.get("artifactRef", {}))
            ):
                continue
            return _open_staged(folder, entry)
        raise ServiceFault("artifact_input_unavailable", 404)

    def action(self, proposal: dict[str, Any]) -> Any:
        """Ask the broker; the runtime supplies authority and rechecks every operation."""
        sys.stdout.buffer.write(self.stream.encode("action_request", proposal))
        sys.stdout.buffer.flush()
        reply = self.stream.decode(read_frame(sys.stdin.buffer))
        if reply["kind"] != "action_response":
            raise ServiceFault("invalid_worker_frame", 400)
        directory = (
            Path("/input") if os.environ.get("MYCELIAL_RESTRICTED_CHANNEL") == "1" else Path.cwd()
        )
        return unstage(reply["payload"], directory, readonly=directory == Path("/input"))
