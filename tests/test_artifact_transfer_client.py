"""Check the requester-side task-input transport without network I/O (ticket 58).

The broker's guarded file stream (ticket 26) stops the next byte when authority is
withdrawn; these tests check that the transport pulls every chunk through that
stream, builds the declaration only from the offer and the sender's own manifest,
and submits the offer before any dispatch.
"""

from __future__ import annotations

from typing import Any, cast
from uuid import UUID, uuid4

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
    binding = {"actionId": str(uuid4()), "context": CONTEXT, "dataSha256": "d" * 64}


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
    assert declared["commandId"] == Offer.binding["actionId"]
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


@pytest.mark.parametrize("fault", ["recipient", "digest", "retention"])
def test_upload_rejects_a_receipt_for_another_copy_or_wider_lifetime(fault: str) -> None:
    import json
    from datetime import UTC, datetime, timedelta

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient

    now = datetime.now(UTC)
    recipient, sender, artifact, owner = (str(uuid4()) for _ in range(4))
    context = {
        "kind": "task",
        "taskRef": {"agentId": sender, "taskId": str(uuid4())},
        "rootGoalRef": {"agentId": recipient, "goalId": str(uuid4())},
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "completeBy": (now + timedelta(minutes=2)).isoformat().replace("+00:00", "Z"),
    }
    retention = {
        "originalOwnerId": owner,
        "collectedAt": now.isoformat().replace("+00:00", "Z"),
        "deleteBy": context["completeBy"],
        "classification": "internal",
        "sourceRefs": [],
        "sourceDeleteBy": [],
        "originRefs": [
            {
                "authorityAgentId": sender,
                "artifactId": artifact,
                "sha256": "d" * 64,
                "originalOwnerId": owner,
            }
        ],
        "policyRef": {"name": "test", "version": "1", "sha256": "a" * 64},
    }
    declaration = {
        "commandId": str(uuid4()),
        "artifactId": artifact,
        "context": context,
        "sizeBytes": 2,
        "contentSha256": "d" * 64,
        "mediaType": "application/json",
        "retention": retention,
    }
    manifest: dict[str, Any] = {
        "artifactRef": {"ownerAgentId": recipient, "artifactId": str(uuid4()), "sha256": "d" * 64},
        "sizeBytes": 2,
        "contentSha256": "d" * 64,
        "mediaType": "application/json",
        "context": context,
        "state": "available",
        "retention": json.loads(json.dumps(retention)),
        "createdAt": now.isoformat().replace("+00:00", "Z"),
        "availableAt": now.isoformat().replace("+00:00", "Z"),
        "revision": 1,
    }
    if fault == "recipient":
        manifest["artifactRef"]["ownerAgentId"] = str(uuid4())
    elif fault == "digest":
        manifest["artifactRef"]["sha256"] = "e" * 64
    else:
        manifest["retention"]["deleteBy"] = (
            (now + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
        )

    def token_response(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200, json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300}
        )

    credentials = ServiceTokenClient(
        "sender",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "sender-test"}),
        ECKey.generate_key("P-256"),
        transport=httpx2.MockTransport(token_response),
    )
    client = ArtifactTransferClient(
        "https://receiver.test/",
        UUID(recipient),
        credentials,
        transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=manifest)),
    )
    parts = [b"{}", b""]
    try:
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.upload(declaration, lambda: parts.pop(0))
    finally:
        client.close()
        credentials.close()
