"""Verify exact original-authority disclosure bindings at the authenticated SDK seam."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import uuid4

import httpx2
import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A09", "A19", "A41", "A73")


def test_recipient_claim_is_online_exact_and_repeated_reads_do_not_create_permits() -> None:
    from mycelial.services.disclosure_client import DisclosureClient

    authority, owner, sender, recipient, artifact, disclosure = [uuid4() for _ in range(6)]
    request: dict[str, Any] = {
        "transferId": str(uuid4()),
        "actionId": str(uuid4()),
        "originRef": {
            "authorityAgentId": str(authority),
            "artifactId": str(artifact),
            "sha256": "a" * 64,
            "originalOwnerId": str(owner),
        },
        "senderAgentId": str(sender),
        "recipientAgentId": str(recipient),
        "context": {"kind": "goal", "goalRef": {"agentId": str(sender), "goalId": str(uuid4())}},
        "dataSha256": "b" * 64,
        "purpose": "decision_metadata",
        "deleteBy": "2026-11-08T12:00:00Z",
        "completeBy": "2026-11-07T12:10:00Z",
    }
    record: dict[str, Any] = {
        "disclosureId": str(disclosure),
        "request": request,
        "requestSha256": hashlib.sha256(rfc8785.dumps(request)).hexdigest(),
        "state": "approved",
        "revision": 1,
        "createdAt": "2026-11-07T12:00:00Z",
        "expiresAt": "2026-11-07T12:01:00Z",
        "policyRef": {"name": "share", "version": "1", "sha256": "c" * 64},
        "claimState": "unclaimed",
    }
    proofs: list[str] = []

    def respond(call: httpx2.Request) -> httpx2.Response:
        if call.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        proofs.append(call.headers["DPoP"])
        return httpx2.Response(
            202 if call.method == "POST" and not call.url.path.endswith("/claims") else 200,
            json=record,
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "peer",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = DisclosureClient("https://authority.test/", authority, session, transport=transport)
    try:
        assert client.request(request) == record
        assert client.read(disclosure) == record
        record.update(
            claimState="claimed",
            claimedByAgentId=str(recipient),
            claimedAt="2026-11-07T12:00:10Z",
            revision=2,
        )
        assert client.claim(disclosure, request) == record
        assert client.claim(disclosure, request) == record
        assert len(set(proofs)) == 4
        record["expiresAt"] = "2026-11-07T12:11:00Z"
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(disclosure)
        record["expiresAt"] = "2026-11-07T12:01:00Z"
        record["claimedAt"] = record["expiresAt"]
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(disclosure)
        record["claimedAt"] = "2026-11-07T12:00:10Z"
        record["requestSha256"] = "d" * 64
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(disclosure)
    finally:
        client.close()
        session.close()


def test_preflight_receipt_is_bound_to_the_exact_offer_and_recipient() -> None:
    from mycelial.services.disclosure_client import DisclosureClient

    authority, sender, recipient = uuid4(), uuid4(), uuid4()
    binding: dict[str, Any] = {
        "actionId": str(uuid4()),
        "transferId": str(uuid4()),
        "senderAgentId": str(sender),
        "recipientAgentId": str(recipient),
        "context": {"kind": "goal", "goalRef": {"agentId": str(sender), "goalId": str(uuid4())}},
        "dataSha256": "a" * 64,
        "purpose": "decision_metadata",
        "deleteBy": "2026-11-08T12:00:00Z",
        "completeBy": "2026-11-07T12:10:00Z",
        "originRefs": [
            {
                "authorityAgentId": str(authority),
                "artifactId": str(uuid4()),
                "originalOwnerId": str(uuid4()),
                "sha256": "b" * 64,
            }
        ],
    }
    body: dict[str, Any] = {
        "binding": binding,
        "decisions": [
            {
                "originRef": binding["originRefs"][0],
                "disclosureId": str(uuid4()),
                "requestSha256": "c" * 64,
            }
        ],
    }
    receipt = {
        key: binding[key]
        for key in ("actionId", "transferId", "senderAgentId", "recipientAgentId", "dataSha256")
    }
    receipt.update(
        receiptId=str(uuid4()),
        offerSha256=hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
        expiresAt=binding["completeBy"],
    )

    def respond(call: httpx2.Request) -> httpx2.Response:
        if call.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        assert call.url.path == f"/v1/agents/{recipient}/disclosure-offers"
        return httpx2.Response(202, json=receipt)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "peer",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = DisclosureClient("https://recipient.test/", recipient, session, transport=transport)
    try:
        assert client.offer(body) == receipt
        receipt["recipientAgentId"] = str(sender)
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.offer(body)
    finally:
        client.close()
        session.close()
