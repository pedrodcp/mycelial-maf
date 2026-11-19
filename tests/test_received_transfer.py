"""Bound the peer task-input upload bridge and its admission (ticket 58).

Binding, authority, quota and digest checks belong to ``ReceivedArtifacts`` and
are covered by its PostgreSQL module; these tests cover only the route bridge.
"""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import received_transfer
from mycelial.services.received_artifacts import ReceivedArtifacts
from mycelial.services.received_transfer import ReceivedTransfers, _BodyStream, _Declaration
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A72")

RETENTION: dict[str, Any] = {"deleteBy": "2026-11-20T00:00:00Z"}


def test_body_stream_reassembles_chunks_and_reports_completion() -> None:
    stream = _BodyStream(6, RETENTION, idle_seconds=1)

    def feed() -> None:
        for part in (b"abc", b"def", None):
            stream.feed(part)

    feeder = threading.Thread(target=feed)
    feeder.start()
    out = []
    while data := stream.read(4):
        out.append(data)
    feeder.join()
    assert b"".join(out) == b"abcdef" and stream.complete
    assert stream.retention == RETENTION


def test_short_body_is_not_complete() -> None:
    stream = _BodyStream(6, RETENTION, idle_seconds=1)
    stream.feed(b"abc")
    stream.feed(None)
    assert stream.read(8) == b"abc" and stream.read(8) == b""
    assert not stream.complete


def test_idle_sender_fails_the_read() -> None:
    stream = _BodyStream(6, RETENTION, idle_seconds=0.2)
    started = time.monotonic()
    with pytest.raises(ServiceFault) as idle:
        stream.read(4)
    assert idle.value.code == "transfer_idle" and time.monotonic() - started < 2


def test_abort_ends_the_body_without_blocking() -> None:
    stream = _BodyStream(6, RETENTION, idle_seconds=5)
    stream.abort()
    assert stream.read(4) == b"" and not stream.complete
    with pytest.raises(ServiceFault) as closed:
        stream.feed(b"x")
    assert closed.value.code == "transfer_closed"


@pytest.mark.parametrize("size", [0, 65537])
def test_oversized_reads_are_refused(size: int) -> None:
    with pytest.raises(ServiceFault) as refused:
        _BodyStream(1, RETENTION, idle_seconds=1).read(size)
    assert refused.value.code == "invalid_request"


SENDER = uuid4()


@pytest.fixture
def transfers(monkeypatch: pytest.MonkeyPatch) -> ReceivedTransfers:
    """Transfers over a stub store; the peer guard authenticates every call as SENDER."""
    monkeypatch.setattr(received_transfer, "require_peer", lambda *args, **kwargs: SENDER)

    class Pool:
        def begin(self) -> Any:
            class Context:
                def __enter__(self) -> object:
                    return object()

                def __exit__(self, *args: object) -> None:
                    return None

            return Context()

    store = SimpleNamespace(pools=SimpleNamespace(ordinary=Pool()), settings=SimpleNamespace())
    received = cast(ReceivedArtifacts, SimpleNamespace(store=store))
    return ReceivedTransfers(received, concurrency=2, idle_seconds=1)


def declare(transfers: ReceivedTransfers, artifact: UUID, size: int = 4) -> None:
    """Register a live declaration directly; ``declare`` itself needs PostgreSQL."""
    declared = _Declaration(
        SENDER,
        cast(Any, None),
        {"artifactId": str(artifact), "sizeBytes": size, "retention": RETENTION},
        time.monotonic() + 60,
    )
    transfers._declarations[(SENDER, str(artifact))] = declared


def test_upload_requires_a_live_declaration(transfers: ReceivedTransfers) -> None:
    with pytest.raises(ServiceFault) as missing:
        transfers.begin(cast(Any, None), uuid4(), 4)
    assert missing.value.code == "artifact_declaration_required"


def test_expired_declaration_is_gone(transfers: ReceivedTransfers) -> None:
    artifact = uuid4()
    declare(transfers, artifact)
    key = (SENDER, str(artifact))
    transfers._declarations[key] = _Declaration(
        SENDER,
        cast(Any, None),
        transfers._declarations[key].declaration,
        time.monotonic() - 1,
    )
    with pytest.raises(ServiceFault) as expired:
        transfers.begin(cast(Any, None), artifact, 4)
    assert expired.value.code == "artifact_declaration_required"


@pytest.mark.parametrize(("length", "code"), [(5, "payload_too_large"), (3, "invalid_request")])
def test_content_length_must_equal_the_declared_size(
    transfers: ReceivedTransfers, length: int, code: str
) -> None:
    artifact = uuid4()
    declare(transfers, artifact)
    with pytest.raises(ServiceFault) as refused:
        transfers.begin(cast(Any, None), artifact, length)
    assert refused.value.code == code


def test_one_upload_per_artifact_and_a_bounded_pool(transfers: ReceivedTransfers) -> None:
    first, second, third = uuid4(), uuid4(), uuid4()
    for artifact in (first, second, third):
        declare(transfers, artifact)
    upload = transfers.begin(cast(Any, None), first, 4)
    with pytest.raises(ServiceFault) as duplicate:
        transfers.begin(cast(Any, None), first, 4)
    assert duplicate.value.code == "artifact_busy"
    transfers.begin(cast(Any, None), second, 4)
    with pytest.raises(ServiceFault) as full:
        transfers.begin(cast(Any, None), third, 4)
    assert (full.value.code, full.value.status) == ("busy", 429)
    transfers.release(upload._declared)
    transfers.begin(cast(Any, None), third, 4)  # the freed slot is reusable
