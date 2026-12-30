"""Exercise the public capability SDK and network HTTP/CLI boundaries."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.acceptance("A01", "A02", "A17", "A24", "A40", "A80")


def test_capability_sdk_preserves_exact_reference_contract() -> None:
    from mycelial.capabilities import CapabilityDefinition

    reference = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]
    definition = CapabilityDefinition.from_body(json.dumps(reference["body"]).encode())
    assert definition.publication() == reference
    assert definition.sha256 == "d97de72dfd4acd452c53e33e48f98a14d190d79dfe3000f91bd12fec5aa7414b"
    returned = definition.publication()
    returned["body"]["description"] = "Changed copy"
    assert definition.publication() == reference


def test_capability_sdk_rejects_malformed_and_external_schema_publications() -> None:
    from mycelial.capabilities import CapabilityDefinition
    from mycelial.services.settings import ServiceFault

    reference = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]
    for schema in (
        {"$ref": "https://untrusted.example.test/schema"},
        {"type": "invented-type"},
        {"$schema": "https://untrusted.example.test/dialect", "type": "object"},
    ):
        body = {**reference["body"], "inputSchema": schema}
        with pytest.raises(ServiceFault, match="invalid_request"):
            CapabilityDefinition.from_body(json.dumps(body).encode())


def test_capability_sdk_checks_exact_publication_and_local_schema_bundle() -> None:
    from mycelial.capabilities import CapabilityDefinition
    from mycelial.services.settings import ServiceFault

    reference = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]
    assert (
        CapabilityDefinition.from_publication(json.dumps(reference).encode()).publication()
        == reference
    )
    changed = {**reference, "contractRef": {**reference["contractRef"], "sha256": "0" * 64}}
    with pytest.raises(ServiceFault, match="invalid_request"):
        CapabilityDefinition.from_publication(json.dumps(changed).encode())
    body = {
        **reference["body"],
        "inputSchema": {
            "$id": "urn:example:local-schema",
            "$defs": {"value": {"type": "string"}},
            "type": "object",
            "properties": {"value": {"$ref": "#/$defs/value"}},
            "const": {"$ref": "https://example.test/ordinary-data"},
        },
    }
    assert CapabilityDefinition.from_body(json.dumps(body).encode()).publication()["body"] == body


def test_network_enrollment_requires_authentication_at_public_http_boundary(tmp_path: Path) -> None:
    import asyncio
    import base64
    import threading
    from collections.abc import AsyncIterator
    from typing import Any

    import httpx2

    from mycelial.services.http import create_app
    from mycelial.services.runtime import ServiceRuntime
    from mycelial.services.settings import ServiceFault, ServiceSettings

    released, ready = threading.Event(), threading.Event()
    lookup_lock = threading.Lock()

    class UnavailableDatabase:
        waiting = 0

        def check_ready(self) -> None:
            raise ServiceFault("storage_unavailable")

        def require_entry(self, method: str, path: str) -> None:
            pass

        def check_identity_trust(self, *args: str) -> None:
            pass

        def lookup(self, *args: Any) -> Any:
            with lookup_lock:
                self.waiting += 1
                if self.waiting == 8:
                    ready.set()
            released.wait(5)
            raise ServiceFault("storage_unavailable")

        def authorize_read(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

        def consume(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

    network = "00000000-0000-4000-8000-000000000400"
    settings = ServiceSettings.model_validate(
        {
            "version": 1,
            "kind": "network",
            "instance_id": network,
            "network_id": network,
            "public_origin": "https://network.test:8443/",
            "control_origin": "https://network.test:8444/",
            "listen_port": 8443,
            "control_port": 8444,
            "tls_certificate": str(tmp_path / "unused.crt"),
            "tls_private_key": str(tmp_path / "unused.key"),
            "database": {
                "host": "localhost",
                "name": "network",
                "role": "network_runtime",
                "password_file": str(tmp_path / "unused.password"),
                "ca_file": str(tmp_path / "unused-ca.crt"),
            },
            "trusts": [
                {
                    "issuer": "https://identity.test/realm",
                    "jwks_uri": "https://identity.test/certs",
                    "audiences": ["network-api"],
                }
            ],
        }
    )
    application = create_app(ServiceRuntime(settings, UnavailableDatabase()), listener="public")

    control_application = create_app(
        application.runtime, listener="control", capacity=application.capacity
    )

    async def exercise() -> None:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=application), base_url=settings.public_origin
        ) as client:
            response = await client.post(f"/v1/networks/{network}/enrollment", json={})
            assert response.status_code == 401
            assert set(response.json()) == {"requestId", "code", "message"}
            publication = await client.post(f"/v1/networks/{network}/capabilities", json={})
            assert publication.status_code == 401
            endpoint = await client.put(
                f"/v1/networks/{network}/directory/00000000-0000-4000-8000-000000000402", json={}
            )
            assert endpoint.status_code == 401
            fetched = await client.get(
                f"/v1/networks/{network}/capabilities/00000000-0000-4000-8000-000000000402/profile.csv/1/"
                + "0" * 64
            )
            assert fetched.status_code == 401
            encoded = await client.get(
                f"/v1/networks/{network}/capabilities/00000000-0000-4000-8000-000000000402/caf%C3%A9%2Fpath%3F/1/"
                + "0" * 64
            )
            assert encoded.status_code == 401
            valid_page = await client.get(f"/v1/networks/{network}/directory?limit=1")
            assert valid_page.status_code == 401
            bad_page = await client.get(f"/v1/networks/{network}/directory?limit=101")
            assert bad_page.status_code == 400
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=control_application),
            base_url=settings.control_origin,
        ) as client:
            denied = await client.post(f"/v1/networks/{network}/membership/commands", json={})
            assert denied.status_code == 401

        # Untrusted tokens can stall at the external mapping lookup before signature
        # validation. They must never take the administrator's execution capacity.
        def segment(value: dict[str, str]) -> str:
            return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=").decode()

        token = ".".join(
            (
                segment({"alg": "RS256", "kid": "untrusted"}),
                segment({"iss": settings.trusts[0].issuer, "sub": "agent", "azp": "agent-a"}),
                "c2ln",
            )
        )
        async with (
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=application, client=("198.51.100.5", 10000)),
                base_url=settings.public_origin,
            ) as public,
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=control_application),
                base_url=settings.control_origin,
            ) as control,
        ):
            pending = [
                asyncio.create_task(
                    public.post(
                        f"/v1/networks/{network}/enrollment",
                        json={},
                        headers={"Authorization": f"DPoP {token}", "DPoP": "untrusted"},
                    )
                )
                for _ in range(8)
            ]
            try:
                assert await asyncio.to_thread(ready.wait, 2)
                admitted = await control.post(
                    f"/v1/networks/{network}/membership/commands", json={}
                )
                assert admitted.status_code == 401
            finally:
                released.set()
                await asyncio.gather(*pending)

        # Bound large incomplete uploads before buffering; control calls remain
        # available while the public byte budget is occupied.
        body_ready, release_body = asyncio.Event(), asyncio.Event()
        entered = 0

        async def large_body() -> AsyncIterator[bytes]:
            nonlocal entered
            entered += 1
            if entered == 8:
                body_ready.set()
            await release_body.wait()
            yield b"x" * 1048576

        async with (
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=application, client=("203.0.113.5", 10001)),
                base_url=settings.public_origin,
            ) as public,
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=control_application),
                base_url=settings.control_origin,
            ) as control,
        ):
            headers = {"Content-Length": "1048576", "Content-Type": "application/json"}
            pending = [
                asyncio.create_task(
                    public.post(
                        f"/v1/networks/{network}/capabilities",
                        content=large_body(),
                        headers=headers,
                    )
                )
                for _ in range(8)
            ]
            try:
                await asyncio.wait_for(body_ready.wait(), 2)
                denied = await public.post(
                    f"/v1/networks/{network}/capabilities", content=b"x" * 1048576, headers=headers
                )
                assert denied.status_code == 429
                admitted = await control.post(
                    f"/v1/networks/{network}/membership/commands", json={}
                )
                assert admitted.status_code == 401
            finally:
                release_body.set()
                await asyncio.gather(*pending)

    try:
        asyncio.run(exercise())
    finally:
        application.close()


@pytest.mark.parametrize("fault", ["binding", "stale", "authority", "status"])
def test_network_sdk_binds_status_response_to_exact_query(fault: str) -> None:
    from datetime import UTC, datetime
    from uuid import UUID

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.settings import ServiceFault

    agent = UUID("00000000-0000-4000-8000-000000000402")
    network = UUID("00000000-0000-4000-8000-000000000400")
    query = UUID("00000000-0000-4000-8000-000000000450")
    substituted = False

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            if substituted and fault == "authority":
                return httpx2.Response(503, json={"error": "temporarily_unavailable"})
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        return httpx2.Response(
            202 if substituted and fault == "status" else 200,
            json={
                "queryId": str(agent if substituted and fault == "binding" else query),
                "networkId": str(network),
                "checkedAt": "2000-01-01T00:00:00Z"
                if substituted and fault == "stale"
                else datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "members": [{"agentId": str(agent), "state": "unknown", "revision": 0}],
            },
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "agent-a",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "agent-1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    sdk = NetworkClient("https://network.test/", network, session, transport=transport)
    try:
        result = sdk.status([agent], query_id=query)
        assert result["members"] == [{"agentId": str(agent), "state": "unknown", "revision": 0}]
        substituted = True
        expected = "temporarily_unavailable" if fault == "authority" else "invalid_service_response"
        with pytest.raises(ServiceFault, match=expected):
            sdk.status([agent], query_id=query)
    finally:
        sdk.close()
        session.close()


def test_capability_sdk_bounds_metadata_and_rejects_database_invalid_strings() -> None:
    from mycelial.capabilities import CapabilityDefinition
    from mycelial.services.settings import ServiceFault

    body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]["body"]
    with pytest.raises(ServiceFault, match="payload_too_large"):
        CapabilityDefinition.from_body(json.dumps({**body, "description": "x" * 65537}).encode())
    with pytest.raises(ServiceFault, match="invalid_request"):
        CapabilityDefinition.from_body(
            json.dumps({**body, "description": "bad\u0000value"}).encode()
        )


def test_network_sdk_fetches_encoded_exact_contract_and_large_schema() -> None:
    from uuid import UUID

    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.capabilities import CapabilityDefinition
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient

    body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]["body"]
    body.update(name="café/path?", inputSchema={"const": 1, "description": "x" * 70000})
    definition = CapabilityDefinition.from_body(json.dumps(body).encode())
    publication = definition.publication()

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        if request.method == "POST":
            changed = json.loads(json.dumps(publication))
            changed["body"]["inputSchema"]["const"] = True
            return httpx2.Response(200, json=changed)
        assert b"caf%C3%A9%2Fpath%3F" in request.url.raw_path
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
    try:
        assert sdk.capability(publication["contractRef"]).publication() == publication
        from mycelial.services.settings import ServiceFault

        with pytest.raises(ServiceFault, match="invalid_service_response"):
            sdk.publish_capability(
                definition, command_id=UUID("00000000-0000-4000-8000-000000000405")
            )
    finally:
        sdk.close()
        session.close()


def test_capability_publish_cli_requires_caller_command_before_loading_credentials(
    tmp_path: Path,
) -> None:
    import subprocess
    import sys

    arguments = [
        sys.executable,
        "-m",
        "mycelial",
        "capability",
        "publish",
        "--agent-profile",
        str(tmp_path / "absent-agent.json"),
        "--url",
        "https://network.test/",
        "--body",
        str(tmp_path / "absent-definition.json"),
    ]
    missing = subprocess.run(arguments, capture_output=True, text=True, timeout=10, check=False)
    assert missing.returncode == 2
    assert "--command-id" in missing.stderr
    assert "invalid_agent_configuration" not in missing.stderr
    accepted = subprocess.run(
        [*arguments, "--command-id", "00000000-0000-4000-8000-000000000450"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert accepted.returncode == 2
    assert "invalid_agent_configuration" in accepted.stderr
    assert "unrecognized arguments" not in accepted.stderr


@pytest.mark.parametrize("unsafe_key", [False, True])
def test_network_cli_rejects_invalid_or_unprotected_agent_configuration(
    tmp_path: Path, unsafe_key: bool
) -> None:
    import subprocess
    import sys

    profile = tmp_path / "agent.json"
    key = tmp_path / "assertion.jwk"
    key.write_text("sensitive-key-material")
    key.chmod(0o644)
    data: dict[str, object] = {"unexpected": "sensitive-configuration-content"}
    if unsafe_key:
        data = {
            "version": 1,
            "networkId": "00000000-0000-4000-8000-000000000400",
            "agentId": "00000000-0000-4000-8000-000000000402",
            "principalId": "00000000-0000-4000-8000-000000000312",
            "clientId": "agent-a",
            "tokenEndpoint": "https://identity.test/token",
            "assertionKeyFile": str(key),
            "proofKeyFile": str(key),
        }
    profile.write_text(json.dumps(data))
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mycelial",
            "network",
            "enroll",
            "--agent-profile",
            str(profile),
            "--url",
            "https://network.test/",
            "--api-base-uri",
            "https://agent.test/",
            "--command-id",
            "00000000-0000-4000-8000-000000000450",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 2
    assert "invalid_agent_configuration" in result.stderr
    assert "sensitive-" not in result.stderr and "Traceback" not in result.stderr
