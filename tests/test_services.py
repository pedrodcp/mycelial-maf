"""Test service startup and public wire boundaries with synthetic operator configuration."""

from __future__ import annotations

from pathlib import Path

import pytest

from mycelial.services.settings import ServiceFault, read_secret
from mycelial.services.wire import PageRequest, decode_body

pytestmark = pytest.mark.acceptance("A17", "A25", "A58", "A78", "A80")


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


def test_public_ingress_denies_untrusted_headers_before_authentication(tmp_path: Path) -> None:
    import asyncio
    from typing import Any

    import httpx2

    from mycelial.services.http import create_app
    from mycelial.services.runtime import ServiceRuntime
    from mycelial.services.settings import ServiceSettings

    class UnavailableDatabase:
        def check_ready(self) -> None:
            raise ServiceFault("storage_unavailable")

        def lookup(self, *args: Any) -> Any:
            raise ServiceFault("storage_unavailable")

        def authorize_read(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

        def consume(self, *args: Any) -> None:
            raise ServiceFault("storage_unavailable")

    settings = ServiceSettings.model_validate(
        {
            "version": 1,
            "kind": "agent",
            "instance_id": "00000000-0000-4000-8000-000000000402",
            "owner_id": "00000000-0000-4000-8000-000000000401",
            "network_id": "00000000-0000-4000-8000-000000000400",
            "public_origin": "https://localhost:8443/",
            "listen_port": 8443,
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
