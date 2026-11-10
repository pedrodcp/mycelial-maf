"""Exchange bounded, job-bound frames; stream possession supplies local authority."""

from __future__ import annotations

import fcntl
import hashlib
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


def stage(value: Any, directory: Path) -> dict[str, Any]:
    """Represent large job-local data by an opaque reference, never a supplied path."""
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


class JobChannel:
    """Expose only input, result and broker actions to an installed capability script."""

    def __init__(
        self, stream: FrameStream, value: Any, *, checkpoint: Any = None, resuming: bool = False
    ) -> None:
        """Construct from the runtime's initial input frame using connect()."""
        self.stream, self.input = stream, value
        self.checkpoint, self.resuming = checkpoint, resuming

    @classmethod
    def connect(cls) -> JobChannel:
        """Accept the initial bound job input; identifiers alone grant no remote authority."""
        if _DECISION_CHANNEL is not None:
            return _DECISION_CHANNEL
        content = read_frame(sys.stdin.buffer)
        frame = decode_body(content)
        stream = FrameStream(frame["jobId"], frame["generation"])
        frame = stream.decode(content)
        if frame["kind"] not in {"input", "checkpoint_input"}:
            raise ServiceFault("invalid_worker_frame", 400)
        directory = (
            Path("/input") if os.environ.get("MYCELIAL_RESTRICTED_CHANNEL") == "1" else Path.cwd()
        )
        value = unstage(frame["payload"], directory, readonly=directory == Path("/input"))
        if frame["kind"] == "checkpoint_input":
            if not isinstance(value, dict) or set(value) != {"input", "checkpoint"}:
                raise ServiceFault("invalid_worker_frame", 400)
            return cls(stream, value["input"], checkpoint=value["checkpoint"], resuming=True)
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
