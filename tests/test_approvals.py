"""Exercise owner approval SDK boundaries without supplying execution authority."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import pytest

pytestmark = pytest.mark.acceptance("A08", "A18", "A30", "A66", "A80")


def test_owner_sdk_binds_exact_approval_and_rejects_coerced_revision() -> None:
    import json

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.approval_client import ApprovalClient
    from mycelial.services.settings import ServiceFault

    agent, owner, approval, action = uuid4(), uuid4(), uuid4(), uuid4()
    record: dict[str, Any] = {
        "approvalId": str(approval),
        "binding": {
            "ownerId": str(owner),
            "agentId": str(agent),
            "actionId": str(action),
            "context": {"kind": "goal", "goalRef": {"agentId": str(agent), "goalId": str(uuid4())}},
            "recipientRef": "https-operation:" + "a" * 64,
            "operationKind": "action.execute",
            "parametersSha256": "b" * 64,
            "dataSha256": "c" * 64,
            "policyRef": {"name": "policy", "version": "1", "sha256": "d" * 64},
            "authorityEndsAt": "2026-11-07T12:10:00Z",
        },
        "state": "pending",
        "revision": 1,
        "createdAt": "2026-11-07T12:00:00Z",
        "updatedAt": "2026-11-07T12:00:00Z",
    }
    proofs: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        proofs.append(request.headers["DPoP"])
        if request.method == "POST":
            return httpx2.Response(
                200,
                json={
                    **record,
                    "state": "granted",
                    "revision": 2,
                    "grantedAt": "2026-11-07T12:00:30Z",
                    "updatedAt": "2026-11-07T12:00:30Z",
                    "grantedByPrincipalId": str(uuid4()),
                    "expiresAt": "2026-11-07T12:01:30Z",
                },
            )
        return httpx2.Response(200, json=record)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner-automation",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "owner-1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = ApprovalClient("https://agent.test/", agent, session, transport=transport)
    try:
        assert client.read(approval) == record
        result = client.change(approval, 1, command="grant", command_id=uuid4())
        assert result["state"] == "granted" and result["revision"] == 2
        assert proofs[0] != proofs[1]
        for revision in (1.0, True, "1"):
            with pytest.raises(ServiceFault, match="invalid_request"):
                client.change(approval, revision, command="grant", command_id=uuid4())  # type: ignore[arg-type]
        assert len(proofs) == 2
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(uuid4())
        original = json.loads(json.dumps(record))
        invalid = [
            {**original, "revision": 1.0},
            {
                **original,
                "state": "granted",
                "grantedAt": "2026-11-07T12:00:30Z",
                "expiresAt": "2026-11-07T12:01:30Z",
                "grantedByPrincipalId": str(uuid4()),
            },
            {
                **original,
                "state": "consumed",
                "grantedAt": "2026-11-07T12:00:30Z",
                "updatedAt": "2026-11-07T12:01:30Z",
                "consumedAt": "2026-11-07T12:01:30Z",
                "expiresAt": "2026-11-07T12:01:30Z",
                "grantedByPrincipalId": str(uuid4()),
                "actionIntentId": str(action),
            },
        ]
        for substituted in invalid:
            record.clear()
            record.update(substituted)
            with pytest.raises(ServiceFault, match="invalid_service_response"):
                client.read(approval)
    finally:
        client.close()
        session.close()
