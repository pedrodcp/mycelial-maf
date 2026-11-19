"""Stream opaque bytes for the ``checksum.bytes`` version 1 reference capability.

The content is treated as opaque: no decoding, parsing or interpretation. The
only bound is the configured artifact size (64 MiB by default); reading stops at
the first chunk that would exceed it, so oversized input is never fully consumed.
Standard library only, so the file can be vendored into an installed handler.
"""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Iterable
from pathlib import Path

MAX_INPUT_BYTES = 67108864
CHUNK_BYTES = 65536


class ChecksumRejected(ValueError):
    """Report why input is outside the contract using a fixed, value-free reason code."""

    def __init__(self, code: str) -> None:
        """Keep only the safe reason code."""
        super().__init__(code)
        self.code = code


def checksum_chunks(
    chunks: Iterable[bytes], *, max_bytes: int = MAX_INPUT_BYTES
) -> dict[str, str | int]:
    """Return ``{"sha256", "sizeBytes"}`` for the streamed content within ``max_bytes``.

    ``max_bytes`` is the requester's ``maxInputBytes`` constraint and may only
    tighten the contract maximum.
    """
    if not 0 <= max_bytes <= MAX_INPUT_BYTES:
        raise ChecksumRejected("invalid_constraints")
    digest = hashlib.sha256()
    size = 0
    for chunk in chunks:
        if not isinstance(chunk, bytes):
            raise ChecksumRejected("invalid_chunk")
        size += len(chunk)
        if size > max_bytes:
            raise ChecksumRejected("input_too_large")
        digest.update(chunk)
    return {"sha256": digest.hexdigest(), "sizeBytes": size}


def checksum_file(path: Path, *, max_bytes: int = MAX_INPUT_BYTES) -> dict[str, str | int]:
    """Checksum one operator-selected local regular file, refusing symlinks and devices.

    This is a developer convenience for local fixtures; it is never given a
    peer-chosen path.
    """
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        raise ChecksumRejected("unsafe_input") from None
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise ChecksumRejected("unsafe_input")
    with os.fdopen(descriptor, "rb") as source:
        return checksum_chunks(iter(lambda: source.read(CHUNK_BYTES), b""), max_bytes=max_bytes)


def main() -> None:
    """Run as an installed ``checksum.bytes`` handler over the bound job channel.

    The staged artifact is streamed in fixed chunks. A requester ``maxInputBytes``
    constraint may only tighten the contract bound. On rejection the handler exits
    non-zero without printing input data, so the runtime reports a fixed failure.
    """
    import sys

    from mycelial.worker_channel import JobChannel

    channel = JobChannel.connect()
    try:
        limit = channel.constraints.get("maxInputBytes", MAX_INPUT_BYTES)
        with channel.artifact(channel.input["artifactRef"]) as stream:
            result = checksum_chunks(iter(lambda: stream.read(CHUNK_BYTES), b""), max_bytes=limit)
    except ChecksumRejected, TypeError:
        sys.exit(1)
    channel.result(result)


if __name__ == "__main__":
    main()
