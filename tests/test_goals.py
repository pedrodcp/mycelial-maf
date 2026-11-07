"""Verify owner goal SDK bindings through the authenticated public interface."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import httpx2
import pytest
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A29", "A46", "A47", "A48", "A56", "A67", "A80")


def test_goal_submission_retains_identity_and_budget_and_rejects_coercion() -> None:
    from mycelial.services.goal_client import GoalClient

    agent, goal, owner = uuid4(), uuid4(), uuid4()
    reference = {"name": "goal", "version": "1", "sha256": "a" * 64}
    record: dict[str, Any] = {
        "goalRef": {"agentId": str(agent), "goalId": str(goal)},
        "ownerId": str(owner),
        "goalTypeRef": reference,
        "kind": "finite",
        "revision": 1,
        "updatedAt": "2026-11-07T12:00:00Z",
        "lifecycle": "active",
        "satisfaction": {"state": "unknown"},
        "priority": 1,
        "workBudget": {
            "requestLimit": 5,
            "requestsUsed": 0,
            "revisionLimit": 2,
            "revisionsUsed": 0,
        },
        "satisfactionCheckRefs": [reference],
    }
    proofs: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        proofs.append(request.headers["DPoP"])
        return httpx2.Response(201 if request.url.path.endswith("/goals") else 200, json=record)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = GoalClient("https://agent.test/", agent, session, transport=transport)
    body = {
        "commandId": str(uuid4()),
        "goalId": str(goal),
        "goalTypeRef": reference,
        "requestLimit": 5,
        "revisionLimit": 2,
    }
    try:
        assert client.submit(body) == record
        assert client.read(goal) == record
        assert proofs[0] != proofs[1]
        for bad in (5.0, True, "5"):
            with pytest.raises(ServiceFault, match="invalid_request"):
                client.submit({**body, "requestLimit": bad})
        assert len(proofs) == 2
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(uuid4())
    finally:
        client.close()
        session.close()
