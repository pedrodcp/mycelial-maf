"""Qualify enrollment and exact discovery through real network service boundaries."""

from __future__ import annotations

import os
import platform
from uuid import uuid4

import httpx2
import pytest

pytestmark = [
    pytest.mark.acceptance("A01", "A02", "A17", "A24", "A40", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DIRECTORY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real network PostgreSQL/Keycloak qualification",
    ),
]


def test_registered_agent_enrolls_without_acquiring_approval() -> None:
    from tools.network_fixture import NetworkFixture

    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        settings = fixture.provision_network()
        fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        body = {
            "commandId": str(uuid4()),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "principalId": fixture.agent_principal_id,
            "apiBaseUri": "https://agent.example.test/",
        }
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            response = fixture.agent_request(client, settings, "POST", "enrollment", body)
            assert response.status_code == 202
            result = response.json()
            assert result["state"] == "requested" and result["revision"] == 1
            assert result["ownerId"] == fixture.owner_id
            duplicate = fixture.agent_request(client, settings, "POST", "enrollment", body)
            assert duplicate.status_code == 202 and duplicate.json() == result
            status = fixture.agent_request(
                client,
                settings,
                "POST",
                "membership/status",
                {
                    "queryId": str(uuid4()),
                    "agentIds": [fixture.agent_id],
                },
            )
            assert status.status_code == 200
            assert status.json()["members"] == [
                {"agentId": fixture.agent_id, "state": "requested", "revision": 1}
            ]
            directory = fixture.agent_request(client, settings, "GET", "directory")
            assert directory.status_code == 403
    finally:
        fixture.close()
