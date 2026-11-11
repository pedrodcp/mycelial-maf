"""Test the installed typed-evidence boundary without external system authority."""

from datetime import UTC, datetime, timedelta

import pytest

from mycelial.services.knowledge import FactType, assess_time

pytestmark = pytest.mark.acceptance("A15", "A71")


def test_old_receipt_and_future_source_time_cannot_refresh_evidence() -> None:
    now = datetime.now(UTC)
    fact = FactType("availability", "1", b'{"type":"boolean"}', ("inventory-check",))
    assessment, until = assess_time(fact, now - timedelta(hours=1), now, now + timedelta(days=1))
    assert assessment == "validated"
    assert until == now - timedelta(minutes=55)
    assessment, until = assess_time(fact, now + timedelta(seconds=1), now, now + timedelta(days=1))
    assert assessment == "invalid" and until == now


def test_sdk_rejects_observations_from_another_agent_or_requested_identity() -> None:
    import json
    from pathlib import Path
    from uuid import UUID, uuid4

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.knowledge_client import KnowledgeClient
    from mycelial.services.settings import ServiceFault

    examples = json.loads(Path("docs/contracts/v1/data-examples.json").read_text())
    record = next(
        item["data"] for item in examples["valid"] if item["schema"] == "ObservationRecord"
    )
    proofs: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        proofs.append(request.headers["DPoP"])
        return httpx2.Response(200, json=record)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = KnowledgeClient(
        "https://agent.test/", UUID(record["agentId"]), session, transport=transport
    )
    try:
        assert client.read(UUID(record["observationId"])) == record
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(uuid4())
        record["agentId"] = str(uuid4())
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.read(UUID(record["observationId"]))
        assert len(set(proofs)) == 3
    finally:
        client.close()
        session.close()
