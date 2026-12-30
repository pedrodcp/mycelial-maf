"""Exercise live membership through the public SDK, with a synthetic remote network."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx2
import pytest
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.network_client import NetworkClient

pytestmark = pytest.mark.acceptance("A12", "A13", "A61", "A63")


def test_membership_sdk_supports_revision_bound_suspension_and_removal() -> None:
    network, agent, principal, owner, administrator = (uuid4() for _ in range(5))

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        body = json.loads(request.content)
        result: dict[str, Any] = {
            "networkId": str(network),
            "agentId": str(agent),
            "ownerId": str(owner),
            "principalId": str(principal),
            "state": body["state"],
            "revision": body["expectedRevision"] + 1,
            "changedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "changedByPrincipalId": str(administrator),
            "reasonCode": body["reasonCode"],
        }
        return httpx2.Response(200, json=result)

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "administrator",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "admin"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = NetworkClient("https://network.test/", network, session, transport=transport)
    try:
        assert client.suspend(agent, 2, "security", command_id=uuid4())["state"] == "suspended"
        assert client.remove(agent, 3, "retired", command_id=uuid4())["revision"] == 4
    finally:
        client.close()
        session.close()


@pytest.mark.parametrize("audience", ["peer-api", "owner-api", ["peer-api", "owner-api"]])
def test_event_http_requires_explicit_peer_audience(audience: str | list[str]) -> None:
    import asyncio
    import time

    from joserfc import jwt

    from mycelial.identity import PrincipalIdentity, ProofUse, create_dpop_proof
    from mycelial.services.http import create_app
    from mycelial.services.records import PrincipalRegistration
    from mycelial.services.runtime import ServiceRuntime
    from mycelial.services.settings import ServiceSettings

    agent, owner, network, principal = (uuid4() for _ in range(4))
    signer = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    proof = ECKey.generate_key("P-256")
    issuer = "https://issuer.test/realm"
    settings = ServiceSettings.model_validate(
        {
            "version": 1,
            "kind": "agent",
            "instance_id": str(agent),
            "owner_id": str(owner),
            "network_id": str(network),
            "public_origin": "https://agent.test/",
            "control_origin": "https://control.test/",
            "listen_port": 8442,
            "control_port": 8443,
            "tls_certificate": "/missing.crt",
            "tls_private_key": "/missing.key",
            "database": {
                "host": "localhost",
                "name": "agent",
                "role": "runtime",
                "password_file": "/missing.password",
                "ca_file": "/missing.crt",
            },
            "trusts": [
                {
                    "issuer": issuer,
                    "jwks_uri": "https://issuer.test/keys",
                    "audiences": ["owner-api", "peer-api"],
                    "peer_audience": "peer-api",
                }
            ],
        }
    )

    class DatabaseBoundary:
        def check_ready(self) -> None:
            pass

        def lookup(self, *args: Any) -> PrincipalRegistration:
            return PrincipalRegistration(
                PrincipalIdentity(
                    principal,
                    issuer,
                    "publisher",
                    "publisher",
                    "network_service",
                    frozenset({"network:membership:publish"}),
                ),
                network_id=network,
            )

        def authorize_read(self, *args: Any) -> None:
            pass

        def require_entry(self, method: str, path: str) -> None:
            pass

        def check_identity_trust(self, *args: str) -> None:
            pass

        def consume(self, use: ProofUse) -> None:
            pass

    transport = httpx2.MockTransport(
        lambda request: httpx2.Response(200, json={"keys": [signer.as_dict()]})
    )
    runtime = ServiceRuntime(settings, DatabaseBoundary(), transport=transport)
    app = create_app(runtime, listener="control")
    uri = f"https://control.test/v1/agents/{agent}/events"
    now = int(time.time())
    token = jwt.encode(
        {"alg": "RS256", "kid": "issuer-1"},
        {
            "iss": issuer,
            "sub": "publisher",
            "azp": "publisher",
            "mycelial_token_use": "access",
            "aud": audience,
            "iat": now,
            "exp": now + 300,
            "jti": str(uuid4()),
            "scope": "network:membership:publish",
            "cnf": {"jkt": proof.thumbprint()},
        },
        signer,
        algorithms=["RS256"],
    )

    async def exercise() -> None:
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as client:
            response = await client.post(
                uri,
                json={},
                headers={
                    "Authorization": f"DPoP {token}",
                    "DPoP": create_dpop_proof(proof, "POST", uri, access_token=token),
                },
            )
            if audience == "peer-api":
                # Authentication passed; the owning persistence adapter is intentionally absent.
                assert response.status_code == 503
                assert response.json()["code"] == "temporarily_unavailable"
            else:
                assert response.status_code == 401

    try:
        asyncio.run(exercise())
    finally:
        app.close()
