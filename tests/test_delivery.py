"""Verify the public delivery contract without granting execution from a receipt."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import uuid4

import pytest
import rfc8785

from mycelial.services.delivery import event_submission
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A04", "A13", "A21", "A59", "A70", "A78", "A80")


def test_event_identity_is_bounded_and_canonical_without_refreshing_source_time() -> None:
    body: dict[str, Any] = {
        "sourceId": "warehouse",
        "eventId": "upstream-42",
        "typeRef": {"name": "changed", "version": "1"},
        "occurredAt": "2026-01-01T00:00:00Z",
        "payload": {"b": 2, "a": 1},
    }
    event = event_submission(rfc8785.dumps(body))
    assert event.body == body
    assert event.sha256 == hashlib.sha256(rfc8785.dumps(body)).hexdigest()
    assert event.source_id == "warehouse"
    assert event.event_id == "upstream-42"
    for field in ("sourceId", "eventId"):
        with pytest.raises(ServiceFault):
            event_submission(rfc8785.dumps({**body, field: "x" * 257}))
    with pytest.raises(ServiceFault):
        event_submission(rfc8785.dumps({**body, "principalId": str(uuid4())}))


def test_publisher_payload_schema_is_local_and_bounded() -> None:
    from mycelial.schema_validation import validate_instance

    validate_instance({"type": "integer", "minimum": 0}, 3)
    with pytest.raises(ServiceFault):
        validate_instance({"type": "integer", "minimum": 0}, -1)
    with pytest.raises(ServiceFault):
        validate_instance({"$ref": "https://untrusted.test/schema"}, {})


@pytest.mark.parametrize("peer", [False, True])
@pytest.mark.parametrize("substitution", [None, "source", "digest", "state", "receipt-path"])
def test_sdk_rejects_substituted_receipts_and_uses_fresh_transport_proofs(
    substitution: str | None,
    peer: bool,
) -> None:
    import json

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.delivery_client import DeliveryClient

    proofs: list[str] = []
    agent = uuid4()
    command = uuid4()
    body: dict[str, Any] = {
        "sourceId": "source",
        "eventId": "42",
        "typeRef": {"name": "changed", "version": "1"},
        "payload": 1,
    }
    receipt: dict[str, Any] = {
        "receiptId": str(uuid4()),
        "eventRef": {"sourceId": "source", "eventId": "42"},
        "typeRef": body["typeRef"],
        "bodySha256": hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
        "receivedAt": "2026-11-06T12:00:00Z",
        "receiptSequence": 1,
        "processingState": "pending",
    }

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        proofs.append(request.headers["DPoP"])
        if request.method == "POST":
            expected = f"/v1/agents/{agent}/events" if peer else f"/v1/owner/agents/{agent}/events"
            assert request.url.path == expected
        if request.method == "GET":
            receipt_agent = uuid4() if substitution == "receipt-path" else agent
            return httpx2.Response(
                200,
                json={
                    "receiptId": str(uuid4()),
                    "commandId": str(command),
                    "bodySha256": "a" * 64,
                    "recordedAt": "2026-11-06T12:00:00Z",
                    "state": "recorded",
                    "statusPath": f"/v1/agents/{receipt_agent}/receipts/{command}",
                },
            )
        result = json.loads(json.dumps(receipt))
        if substitution == "source":
            result["eventRef"]["sourceId"] = "foreign"
        elif substitution == "digest":
            result["bodySha256"] = "0" * 64
        elif substitution == "state":
            result["processingState"] = "accepted"
        return httpx2.Response(202, json=result)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "publisher",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "publisher-1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = DeliveryClient("https://agent.test/", agent, session, transport=transport)
    publish = client.publish_peer_event if peer else client.publish_event
    try:
        if substitution in {"source", "digest", "state"}:
            with pytest.raises(ServiceFault, match="invalid_service_response"):
                publish(rfc8785.dumps(body))
        else:
            assert publish(rfc8785.dumps(body)) == receipt
            assert publish(rfc8785.dumps(body)) == receipt
            assert proofs[0] != proofs[1]
            if substitution == "receipt-path":
                with pytest.raises(ServiceFault, match="invalid_service_response"):
                    client.read_receipt(command)
            else:
                assert client.read_receipt(command)["state"] == "recorded"
    finally:
        client.close()
        session.close()
