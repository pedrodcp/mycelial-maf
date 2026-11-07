"""Verify durable work receipts and request decisions at the authenticated SDK seam."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A01", "A36", "A40", "A41", "A80")


def test_work_receipt_is_not_acceptance_and_requires_both_message_and_kind_scopes() -> None:
    from mycelial.services.work_client import WorkClient

    requester, provider, network, goal, allocation = (uuid4() for _ in range(5))
    now = datetime.now(UTC)
    request: dict[str, Any] = {
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "rootGoalRef": {"agentId": str(requester), "goalId": str(goal)},
        "capabilityRef": {
            "providerAgentId": str(provider),
            "name": "echo",
            "version": "1",
            "sha256": "a" * 64,
        },
        "decisionMetadata": {"format": "json", "size": 10},
        "inputDelivery": {"mode": "deferred", "inputRequired": True},
        "acceptBy": (now + timedelta(seconds=15)).isoformat().replace("+00:00", "Z"),
        "inputDueBy": (now + timedelta(seconds=60)).isoformat().replace("+00:00", "Z"),
        "completeBy": (now + timedelta(seconds=300)).isoformat().replace("+00:00", "Z"),
        "requestUnitRef": {
            "authorityAgentId": str(requester),
            "goalId": str(goal),
            "allocationId": str(allocation),
        },
    }
    envelope: dict[str, Any] = {
        "protocolVersion": "1",
        "kind": "work.request",
        "messageId": str(uuid4()),
        "sentAt": now.isoformat().replace("+00:00", "Z"),
        "networkId": str(network),
        "senderAgentId": str(requester),
        "recipientAgentId": str(provider),
        "payload": request,
    }
    disclosure_receipt = uuid4()
    receipt = {
        "receiptId": str(uuid4()),
        "commandId": envelope["messageId"],
        "bodySha256": hashlib.sha256(rfc8785.dumps(envelope)).hexdigest(),
        "recordedAt": now.isoformat().replace("+00:00", "Z"),
        "state": "recorded",
        "statusPath": f"/v1/agents/{provider}/receipts/{envelope['messageId']}",
    }
    decision = {
        "requestId": request["requestId"],
        "requesterAgentId": str(requester),
        "providerAgentId": str(provider),
        "revision": 1,
        "updatedAt": now.isoformat().replace("+00:00", "Z"),
        "decision": "pending",
    }
    scopes: list[str] = []
    proofs: list[str] = []

    def respond(call: httpx2.Request) -> httpx2.Response:
        if call.url.host == "identity.test":
            scopes.append(parse_qs(call.content.decode())["scope"][0])
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        proofs.append(call.headers["DPoP"])
        if call.method == "POST":
            assert call.headers["Mycelial-Disclosure-Receipt"] == str(disclosure_receipt)
            assert call.url.path == f"/v1/agents/{provider}/messages"
            return httpx2.Response(202, json=receipt)
        assert call.url.path == f"/v1/agents/{provider}/requests/{request['requestId']}"
        return httpx2.Response(200, json=decision)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "requester",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = WorkClient("https://provider.test/", provider, requester, session, transport=transport)
    try:
        assert client.deliver(envelope, disclosure_receipt=disclosure_receipt) == receipt
        assert client.request(UUID(request["requestId"])) == decision
        assert decision["decision"] == "pending" and "taskRef" not in decision
        assert scopes[:2] == ["peer:message:deliver peer:work:request", "peer:task:read"]
        assert len(set(proofs)) == 2
        decision["providerAgentId"] = str(uuid4())
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.request(UUID(request["requestId"]))
        receipt["bodySha256"] = "b" * 64
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.deliver(envelope, disclosure_receipt=disclosure_receipt)
    finally:
        client.close()
        session.close()


def test_request_unit_binding_matches_the_published_execution_profile() -> None:
    import json
    from pathlib import Path

    from mycelial.work import allocation_binding

    examples = json.loads(Path("docs/contracts/v1/execution-examples.json").read_text())
    expected = next(
        case["data"] for case in examples["valid"] if case["schema"] == "AllocationBinding"
    )
    assert (
        expected["intentSha256"]
        == "b1b400af5abca405bdab65c7b347c12acd64cffcbcc8c7b07b04c3272c2e548c"
    )
    assert allocation_binding(examples["requestMessage"]) == expected
    draft = examples["requestMessage"]
    draft["payload"].pop("requestUnitRef")
    assert allocation_binding(draft) == expected
    draft["payload"]["decisionMetadata"] = {"changed": True}
    assert allocation_binding(draft)["intentSha256"] != expected["intentSha256"]
