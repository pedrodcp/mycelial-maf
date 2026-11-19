"""Check the requester-side task-input transport without network I/O (ticket 58).

The broker's guarded file stream (ticket 26) stops the next byte when authority is
withdrawn; these tests check that the transport pulls every chunk through that
stream, builds the declaration only from the offer and the sender's own manifest,
and submits the offer before any dispatch.
"""

from __future__ import annotations

from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.artifact_transfer_client import (
    ArtifactTransferClient,
    artifact_input_target,
    send_task_input,
)
from mycelial.services.disclosure_broker import DisclosureOffer
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A72")

CONTEXT = {"kind": "task", "taskRef": {"agentId": str(uuid4()), "taskId": str(uuid4())}}
RETENTION = {"deleteBy": "2026-11-20T00:00:00Z"}


class Offer:
    binding = {"context": CONTEXT, "dataSha256": "d" * 64}


class Stream:
    """A guarded stream stand-in; ``revoke_after`` models withdrawn authority."""

    def __init__(self, data: bytes, revoke_after: int | None = None) -> None:
        self.data, self.position, self.revoke_after = data, 0, revoke_after
        self.reads = 0

    @property
    def retention(self) -> dict[str, Any]:
        return dict(RETENTION)

    @property
    def complete(self) -> bool:
        return self.position == len(self.data)

    def read(self, size: int = 65536) -> bytes:
        self.reads += 1
        if self.revoke_after is not None and self.reads > self.revoke_after:
            raise ServiceFault("disclosure_unavailable", 403)
        chunk = self.data[self.position : self.position + 4]
        self.position += len(chunk)
        return chunk


class Client:
    provider = uuid4()

    def __init__(self) -> None:
        self.declared: list[dict[str, Any]] = []
        self.uploaded = b""

    def declare(self, declaration: dict[str, Any]) -> dict[str, Any]:
        self.declared.append(declaration)
        return {"state": "reserved"}

    def upload(self, declaration: dict[str, Any], next_chunk: Any) -> dict[str, Any]:
        while chunk := next_chunk():
            self.uploaded += chunk
        return {"state": "available"}


def deliver(client: Client, stream: Stream, size: int) -> list[dict[str, Any]]:
    manifests: list[dict[str, Any]] = []
    target = artifact_input_target(
        cast(ArtifactTransferClient, client),
        artifact_id=uuid4(),
        size_bytes=size,
        media_type="text/csv",
        on_manifest=manifests.append,
    )
    target.deliver(cast(DisclosureOffer, Offer()), stream)  # type: ignore[arg-type]
    return manifests


def test_declaration_comes_from_the_offer_and_the_sender_manifest() -> None:
    client, data = Client(), b"abcdefghij"
    assert deliver(client, Stream(data), len(data)) == [{"state": "available"}]
    (declared,) = client.declared
    assert declared["context"] == CONTEXT and declared["contentSha256"] == "d" * 64
    assert declared["sizeBytes"] == len(data) and declared["mediaType"] == "text/csv"
    assert declared["retention"] == RETENTION
    assert client.uploaded == data


def test_withdrawn_authority_stops_the_next_chunk() -> None:
    client, stream = Client(), Stream(b"abcdefghij", revoke_after=1)
    with pytest.raises(ServiceFault) as stopped:
        deliver(client, stream, 10)
    assert stopped.value.code == "disclosure_unavailable"
    assert client.uploaded == b"abcd"  # nothing after the failed guard


def test_upload_that_ends_before_the_stream_is_refused() -> None:
    class ShortClient(Client):
        def upload(self, declaration: dict[str, Any], next_chunk: Any) -> dict[str, Any]:
            self.uploaded += next_chunk()
            return {"state": "available"}

    with pytest.raises(ServiceFault) as incomplete:
        deliver(ShortClient(), Stream(b"abcdefghij"), 10)
    assert incomplete.value.code == "disclosure_incomplete"


def test_offer_is_submitted_before_dispatch() -> None:
    calls: list[str] = []
    offer = Offer()
    offer_record: dict[str, Any] = {}

    class Broker:
        def prepare(self, *args: Any, **kwargs: Any) -> Any:
            calls.append("prepare")
            return SimpleOffer()

        def dispatch(self, *args: Any) -> str:
            calls.append("dispatch")
            return "sent"

    class SimpleOffer:
        binding = offer.binding
        decisions: list[dict[str, Any]] = []

    class Offers:
        def offer(self, value: dict[str, Any]) -> None:
            calls.append("offer")
            offer_record.update(value)

    result = send_task_input(
        cast(Any, Broker()), cast(Any, Offers()), object(), uuid4(), uuid4(), purpose="task.input"
    )
    assert cast(Any, result) == "sent" and calls == ["prepare", "offer", "dispatch"]
    assert offer_record == {"binding": offer.binding, "decisions": []}
