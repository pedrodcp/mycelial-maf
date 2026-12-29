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
        if "/receipts/" in call.url.path:
            return httpx2.Response(200, json=receipt)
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
        message = UUID(envelope["messageId"])
        assert decision["decision"] == "pending" and "taskRef" not in decision
        assert scopes[:2] == ["peer:message:deliver peer:work:request", "peer:task:read"]
        assert len(set(proofs)) == 2
        assert client.receipt(message) == receipt
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.receipt(uuid4())
        decision["providerAgentId"] = str(uuid4())
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.request(UUID(request["requestId"]))
        receipt["bodySha256"] = "b" * 64
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.deliver(envelope, disclosure_receipt=disclosure_receipt)
        decision["providerAgentId"] = str(provider)
        accepted_terms = {
            key: request[key]
            for key in (
                "requestId",
                "operationId",
                "rootGoalRef",
                "capabilityRef",
                "requestUnitRef",
                "acceptBy",
                "inputDueBy",
                "completeBy",
            )
        }
        accepted_terms.update(
            requestSha256=hashlib.sha256(rfc8785.dumps(request)).hexdigest(),
            inputMode="deferred",
            inputRequired=True,
        )
        decision.update(
            decision="accepted",
            decidedAt=decision["updatedAt"],
            taskRef={"agentId": str(uuid4()), "taskId": str(uuid4())},
            acceptedTerms=accepted_terms,
        )
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.request(UUID(request["requestId"]))
        decision["taskRef"]["agentId"] = str(provider)
        accepted_terms["requestId"] = str(uuid4())
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.request(UUID(request["requestId"]))
        accepted_terms["requestId"] = request["requestId"]
        accepted_terms["capabilityRef"] = {
            **request["capabilityRef"],
            "providerAgentId": str(uuid4()),
        }
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.request(UUID(request["requestId"]))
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


def test_owner_can_explicitly_register_inline_exception_through_policy_sdk() -> None:
    from pathlib import Path

    from mycelial.services.policy_client import PolicyClient

    agent = uuid4()
    observed: list[dict[str, Any]] = []

    def respond(call: httpx2.Request) -> httpx2.Response:
        if call.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        import json

        observed.append(json.loads(call.content))
        body = observed[-1]
        from mycelial.policy import definition_reference
        from mycelial.services.policy_client import definition_path

        return httpx2.Response(
            201,
            json={
                "receiptId": str(uuid4()),
                "commandId": body["commandId"],
                "bodySha256": hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
                "recordedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "state": "recorded",
                "statusPath": f"/v1/owner/agents/{agent}/"
                + definition_path(definition_reference(body["body"])),
            },
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "owner-key"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = PolicyClient("https://provider.test/", agent, session, transport=transport)
    content = Path("docs/contracts/v1/policy-example.toml").read_text()
    content = content.replace("schemaVersion = 1", "schemaVersion = 1\nallowInlineInput = true")
    try:
        client.register_toml(content.encode(), command_id=uuid4())
        assert observed[0]["body"]["allowInlineInput"] is True
    finally:
        client.close()
        session.close()


def test_an_approval_that_ends_with_its_request_expires_the_request() -> None:
    from mycelial.services.work import refused_approval

    now = datetime.now(UTC)
    assert refused_approval(now) == ("expired", "deadline_elapsed")
    assert refused_approval(now + timedelta(minutes=1)) == ("declined", "policy_denied")
