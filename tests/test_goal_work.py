"""Check the owner SDK boundary without granting trust to response-supplied bindings."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import httpx2
import pytest
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.goal_client import GoalClient
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A28", "A33", "A35", "A50", "A51", "A80")


@pytest.mark.parametrize("substitution", [None, "goal", "request", "provider", "revision"])
def test_goal_work_sdk_binds_controls_and_uses_fresh_proofs(substitution: str | None) -> None:
    agent, goal, provider, request_id, task_id = (uuid4() for _ in range(5))
    record: dict[str, Any] = dict(
        goalRef={"agentId": str(agent), "goalId": str(goal)},
        requestId=str(request_id),
        providerAgentId=str(provider),
        revision=1,
        updatedAt="2026-11-10T12:00:00Z",
        requestState="accepted",
        withdrawalState="none",
        cancellationState="requested",
        cancelRequested=True,
        availability="available",
        taskRef={"agentId": str(provider), "taskId": str(task_id)},
    )
    proofs: list[str] = []

    def respond(message: httpx2.Request) -> httpx2.Response:
        if message.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        proofs.append(message.headers["DPoP"])
        result = dict(record)
        if substitution == "goal":
            result["goalRef"] = {"agentId": str(agent), "goalId": str(uuid4())}
        if substitution == "provider":
            result["taskRef"] = {"agentId": str(uuid4()), "taskId": str(task_id)}
        if substitution == "revision":
            result["revision"] = 1.0
        if message.method == "POST":
            assert (
                message.url.path
                == f"/v1/owner/agents/{agent}/goals/{goal}/work/{request_id}/commands"
            )
            if substitution == "request":
                result["requestId"] = str(uuid4())
            return httpx2.Response(202, json=result)
        return httpx2.Response(200, json={"goalRef": record["goalRef"], "items": [result]})

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "goal-work"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = GoalClient("https://agent.test/", agent, session, transport=transport)
    try:
        if substitution in {"goal", "provider", "revision"}:
            with pytest.raises(ServiceFault, match="invalid_service_response"):
                client.work(goal)
        else:
            assert client.work(goal)["items"] == [record]
        command_id = uuid4()
        if substitution:
            with pytest.raises(ServiceFault, match="invalid_service_response"):
                client.cancel_work(goal, request_id, 1, command_id=command_id)
        else:
            assert client.cancel_work(goal, request_id, 1, command_id=command_id) == record
            assert client.cancel_work(goal, request_id, 1, command_id=command_id) == record
            assert len(set(proofs)) == 3
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.cancel_work(goal, request_id, True, command_id=uuid4())
    finally:
        client.close()
        session.close()
