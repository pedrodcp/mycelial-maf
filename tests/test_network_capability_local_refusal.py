"""A local schema-check refusal is not reported as an invalid remote publication."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import UUID

import pytest


def test_capability_fetch_keeps_a_local_validation_refusal_retryable() -> None:
    """The one-helper-per-process slot refuses a concurrent check as ``rate_limited``.

    Two requester calls in one process may fetch the same valid publication at
    once. The second schema check is refused locally; that must stay a
    retryable local refusal, not ``invalid_service_response`` about the network.
    """
    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial import schema_validation
    from mycelial.capabilities import CapabilityDefinition
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.settings import ServiceFault

    body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]["body"]
    body.update(name="local-refusal", inputSchema={"const": 2})
    publication = CapabilityDefinition.from_body(json.dumps(body).encode()).publication()

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        return httpx2.Response(200, json=publication)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "agent-a",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "agent-1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    sdk = NetworkClient(
        "https://network.test/",
        UUID("00000000-0000-4000-8000-000000000400"),
        session,
        transport=transport,
    )
    with schema_validation._SCHEMA_LOCK:
        schema_validation._VALID_SCHEMAS.clear()
    try:
        assert schema_validation._SLOT.acquire(blocking=False)
        try:
            with pytest.raises(ServiceFault) as refused:
                sdk.capability(publication["contractRef"])
        finally:
            schema_validation._SLOT.release()
        assert (refused.value.code, refused.value.status) == ("rate_limited", 429)
        # Once the helper is free the same valid publication is accepted.
        assert sdk.capability(publication["contractRef"]).publication() == publication
    finally:
        sdk.close()
        session.close()
