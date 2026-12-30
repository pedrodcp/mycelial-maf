"""Test service startup and public wire boundaries with synthetic operator configuration."""

from __future__ import annotations

from pathlib import Path

import pytest

from mycelial.services.settings import ServiceFault, ServiceSettings, read_secret
from mycelial.services.wire import PageRequest, decode_body

pytestmark = pytest.mark.acceptance("A17", "A25", "A58", "A78", "A80")


@pytest.fixture
def service_settings(tmp_path: Path) -> ServiceSettings:
    return ServiceSettings.model_validate(
        {
            "version": 1,
            "kind": "agent",
            "instance_id": "00000000-0000-4000-8000-000000000402",
            "owner_id": "00000000-0000-4000-8000-000000000401",
            "network_id": "00000000-0000-4000-8000-000000000400",
            "public_origin": "https://localhost:8442/",
            "control_origin": "https://localhost:8443/",
            "control_port": 8443,
            "listen_port": 8442,
            "tls_certificate": str(tmp_path / "missing.crt"),
            "tls_private_key": str(tmp_path / "missing.key"),
            "database": {
                "host": "localhost",
                "name": "agent",
                "role": "runtime",
                "password_file": str(tmp_path / "missing.password"),
                "ca_file": str(tmp_path / "missing.crt"),
            },
            "trusts": [
                {
                    "issuer": "https://issuer.test/realm",
                    "jwks_uri": "https://issuer.test/certs",
                    "audiences": ["owner-api"],
                }
            ],
        }
    )


def test_secrets_require_private_regular_files(tmp_path: Path) -> None:
    secret = tmp_path / "password"
    secret.write_text("synthetic-password")
    secret.chmod(0o600)
    assert bool(read_secret(secret) == "synthetic-password")
    secret.chmod(0o644)
    with pytest.raises(ServiceFault):
        read_secret(secret)
    secret.chmod(0o600)
    alias = tmp_path / "alias"
    alias.symlink_to(secret)
    with pytest.raises(ServiceFault):
        read_secret(alias)


def test_wire_rejects_duplicate_deep_and_oversized_json_and_unbounded_pages() -> None:
    assert decode_body(b'{"commandId":"synthetic"}') == {"commandId": "synthetic"}
    for body in (
        b'{"a":1,"a":2}',
        b'{"a":NaN}',
        b"[" * 34 + b"0" + b"]" * 34,
        b" " * (1048576 + 1),
    ):
        with pytest.raises(ServiceFault):
            decode_body(body)
    assert PageRequest().limit == 25
    with pytest.raises(ServiceFault):
        PageRequest(limit=101)


def test_public_ingress_denies_untrusted_headers_before_authentication(
    service_settings: ServiceSettings,
) -> None:
    import asyncio
    from typing import Any

    import httpx2

    from mycelial.services.http import create_app
    from mycelial.services.runtime import ServiceRuntime

    class UnavailableDatabase:
        def check_ready(self) -> None:
            raise ServiceFault("storage_unavailable")

        def require_entry(self, method: str, path: str) -> None:
            pass

        def check_identity_trust(self, *args: str) -> None:
            pass

        def lookup(self, *args: Any) -> Any:
            raise ServiceFault("storage_unavailable")

        def authorize_read(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

        def consume(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

    settings = service_settings
    runtime = ServiceRuntime(settings, UnavailableDatabase())
    application = create_app(runtime)

    async def exercise() -> None:
        transport = httpx2.ASGITransport(app=application, client=("192.0.2.10", 1234))
        async with httpx2.AsyncClient(
            transport=transport, base_url="https://localhost:8443"
        ) as client:
            path = f"/v1/owner/agents/{settings.instance_id}/diagnostics"
            response = await client.get(path)
            assert response.status_code == 401
            assert set(response.json()) == {"requestId", "code", "message"}
            response = await client.get(path, headers={"Host": "evil.test"})
            assert response.status_code == 400
            response = await client.get("/health/live", headers={"X-Forwarded-For": "127.0.0.1"})
            assert response.status_code == 404
            response = await client.get(path, headers={"Content-Encoding": "gzip"})
            assert response.status_code == 400
            response = await client.get("/openapi.json")
            assert response.status_code == 404
            invalid_statuses = [
                (await client.get(path, headers={"Host": "evil.test"})).status_code
                for _ in range(20)
            ]
            assert invalid_statuses[-1] == 429

    try:
        asyncio.run(exercise())
    finally:
        application.close()


def test_service_cli_requires_explicit_configuration_and_operator_migration(tmp_path: Path) -> None:
    import subprocess
    import sys

    for command in (
        ("serve", "--help"),
        ("database", "migrate", "--help"),
        ("diagnostics", "--help"),
    ):
        result = subprocess.run(
            [sys.executable, "-m", "mycelial", *command],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert result.returncode == 0
    config = tmp_path / "invalid.toml"
    config.write_text('password="do-not-echo-configuration"')
    result = subprocess.run(
        [sys.executable, "-m", "mycelial", "serve", "--config", str(config)],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 7
    assert "do-not-echo-configuration" not in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("issuer_down", [False, True])
def test_authenticated_burst_and_replay_use_verified_principal(
    service_settings: ServiceSettings, issuer_down: bool
) -> None:
    import asyncio
    import time
    from typing import Any
    from uuid import UUID

    import httpx2
    from joserfc import jwt
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import IdentityDenied, PrincipalIdentity, ProofUse, create_dpop_proof
    from mycelial.services.http import create_app
    from mycelial.services.records import PrincipalRegistration
    from mycelial.services.runtime import ServiceRuntime

    issuer = service_settings.trusts[0].issuer
    signer = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    key = ECKey.generate_key("P-256")
    principal = PrincipalIdentity(
        UUID(int=1),
        issuer,
        "human-1",
        "owner-cli",
        "owner_human",
        frozenset({"owner:records:read"}),
    )

    class DatabaseBoundary:
        used: set[str] = set()
        denied = False

        def check_ready(self) -> None:
            pass

        def require_entry(self, method: str, path: str) -> None:
            pass

        def check_identity_trust(self, *args: str) -> None:
            pass

        def lookup(self, *args: Any) -> PrincipalRegistration:
            return PrincipalRegistration(principal)

        def authorize_read(self, *args: Any) -> None:
            if self.denied:
                raise ServiceFault("not_found", 404)

        def consume(self, use: ProofUse) -> None:
            if use.proof_id in self.used:
                raise IdentityDenied("proof_replay")
            self.used.add(use.proof_id)

    database = DatabaseBoundary()

    def issuer_response(request: httpx2.Request) -> httpx2.Response:
        if issuer_down:
            raise httpx2.ConnectError("sensitive-issuer-transport-detail")
        return httpx2.Response(200, json={"keys": [signer.as_dict(alg="RS256", use="sig")]})

    transport = httpx2.MockTransport(issuer_response)
    runtime = ServiceRuntime(service_settings, database, transport=transport)
    application = create_app(runtime)
    now = int(time.time())
    token = jwt.encode(
        {"alg": "RS256", "kid": "issuer-1"},
        {
            "iss": issuer,
            "sub": principal.subject,
            "azp": principal.client_id,
            "aud": "owner-api",
            "mycelial_token_use": "access",
            "scope": "owner:records:read",
            "acr": "mycelial:mfa",
            "iat": now,
            "exp": now + 300,
            "jti": "access-1",
            "cnf": {"jkt": key.thumbprint()},
        },
        signer,
        algorithms=["RS256"],
    )
    uri = (
        service_settings.control_origin
        + f"v1/owner/agents/{service_settings.instance_id}/diagnostics"
    )

    async def exercise() -> None:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=application),
            base_url=service_settings.control_origin,
        ) as client:
            for _ in range(12):
                proof = create_dpop_proof(key, "GET", uri, access_token=token)
                response = await client.get(
                    uri, headers={"Authorization": f"DPoP {token}", "DPoP": proof}
                )
                if issuer_down:
                    assert response.status_code == 503
                    assert "sensitive-issuer-transport-detail" not in response.text
                    return
                assert response.status_code == 200
            replay = await client.get(
                uri, headers={"Authorization": f"DPoP {token}", "DPoP": proof}
            )
            assert replay.status_code == 401
            database.denied = True
            denied = await client.get(
                uri,
                headers={
                    "Authorization": f"DPoP {token}",
                    "DPoP": create_dpop_proof(key, "GET", uri, access_token=token),
                },
            )
            assert denied.status_code == 404

    try:
        asyncio.run(exercise())
    finally:
        application.close()


def test_cancelled_http_requests_cannot_queue_unbounded_thread_work(
    service_settings: ServiceSettings,
) -> None:
    import asyncio
    import threading
    import time
    from typing import Any

    import httpx2
    from joserfc import jwt
    from joserfc.jwk import RSAKey

    from mycelial.services.http import create_app
    from mycelial.services.runtime import ServiceRuntime

    released = threading.Event()
    entered = [0]
    lock = threading.Lock()

    class SlowDatabase:
        def check_ready(self) -> None:
            pass

        def require_entry(self, method: str, path: str) -> None:
            pass

        def check_identity_trust(self, *args: str) -> None:
            pass

        def lookup(self, *args: Any) -> Any:
            with lock:
                entered[0] += 1
            released.wait(8)
            raise ServiceFault("storage_unavailable")

        def authorize_read(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

        def consume(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

    signer = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    token = jwt.encode(
        {"alg": "RS256", "kid": "issuer-1"},
        {"iss": service_settings.trusts[0].issuer, "sub": "human-1", "azp": "owner-cli"},
        signer,
        algorithms=["RS256"],
    )
    runtime = ServiceRuntime(service_settings, SlowDatabase())
    application = create_app(runtime)

    async def exercise() -> None:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=application),
            base_url=service_settings.control_origin,
        ) as client:
            uri = f"v1/owner/agents/{service_settings.instance_id}/diagnostics"
            for target in (4, 8):
                tasks = [
                    asyncio.create_task(
                        client.get(uri, headers={"Authorization": f"DPoP {token}", "DPoP": "proof"})
                    )
                    for _ in range(4)
                ]
                deadline = time.monotonic() + 3
                while entered[0] < target:
                    if time.monotonic() >= deadline:
                        pytest.fail("control_threads_not_started")
                    await asyncio.sleep(0.01)
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            response = await client.get(
                uri, headers={"Authorization": f"DPoP {token}", "DPoP": "proof"}
            )
            assert response.status_code == 429

    try:
        asyncio.run(exercise())
    finally:
        released.set()
        application.close()


def test_service_rejects_unusable_audience_configuration(service_settings: ServiceSettings) -> None:
    from pydantic import ValidationError

    from mycelial.services.settings import ServiceSettings

    data = service_settings.model_dump()
    data["trusts"][0]["audiences"] = ["owner-api", "another-api"]
    with pytest.raises(ValidationError):
        ServiceSettings.model_validate(data)
