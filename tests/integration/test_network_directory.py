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


def test_administrator_admission_and_exact_published_contracts() -> None:
    import json
    from datetime import UTC, datetime
    from pathlib import Path
    from uuid import UUID

    from joserfc.jwk import ECKey

    from mycelial.capabilities import CapabilityDefinition, ContractReference
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.pagination import DirectoryFilters
    from mycelial.services.settings import ServiceFault
    from tools.identity_fixture import CLIENT_ID
    from tools.network_fixture import NetworkFixture

    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        settings = fixture.provision_network()
        fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        tokens = ServiceTokenClient(
            CLIENT_ID,
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        agent = NetworkClient(
            settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls
        )
        try:
            requested = agent.enroll(
                UUID(fixture.agent_id),
                UUID(fixture.agent_principal_id),
                "https://agent.example.test/",
                command_id=uuid4(),
            )
            with fixture.admin_login() as login:
                admin = NetworkClient(
                    settings.control_origin, UUID(settings.network_id), login, tls=fixture.tls
                )
                try:
                    assert admin.members()["items"] == [requested]
                    command = uuid4()
                    approved = admin.approve(
                        UUID(fixture.agent_id), 1, "registration_reviewed", command_id=command
                    )
                    assert approved["state"] == "approved" and approved["revision"] == 2
                    assert (
                        admin.approve(
                            UUID(fixture.agent_id), 1, "registration_reviewed", command_id=command
                        )
                        == approved
                    )
                    with pytest.raises(ServiceFault, match="conflict"):
                        admin.approve(UUID(fixture.agent_id), 1, "stale_review", command_id=uuid4())
                finally:
                    admin.close()
            body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
                "capabilities"
            ][0]["body"]
            body["providerAgentId"] = fixture.agent_id
            definition = CapabilityDefinition.from_body(json.dumps(body).encode())
            publication = definition.publication()
            assert agent.publish_capability(definition).publication() == publication
            assert agent.publish_capability(definition).publication() == publication
            changed = CapabilityDefinition.from_body(
                json.dumps({**body, "description": "Changed same version"}).encode()
            )
            with pytest.raises(ServiceFault, match="conflict"):
                agent.publish_capability(changed)
            observed = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            command = uuid4()
            entry = agent.publish_endpoint(
                UUID(fixture.agent_id),
                "https://agent.example.test/",
                [publication["contractRef"]],
                0,
                reported_at=observed,
                command_id=command,
            )
            assert entry["revision"] == 1
            assert (
                agent.publish_endpoint(
                    UUID(fixture.agent_id),
                    "https://agent.example.test/",
                    [publication["contractRef"]],
                    0,
                    reported_at=observed,
                    command_id=command,
                )
                == entry
            )
            page = agent.directory(
                filters=DirectoryFilters(name="profile.csv", version="1", sha256=definition.sha256)
            )
            assert page["entries"] == [entry]
            assert "body" not in page["entries"][0]
            assert agent.capability(publication["contractRef"]).publication() == publication
            moved = agent.publish_endpoint(
                UUID(fixture.agent_id),
                "https://changed.example.test/api/",
                [publication["contractRef"]],
                1,
                reported_at=observed,
                command_id=uuid4(),
            )
            assert moved["agentId"] == fixture.agent_id and moved["revision"] == 2
            assert agent.capability(publication["contractRef"]).publication() == publication
            wrong: ContractReference = {
                "providerAgentId": fixture.agent_id,
                "name": "profile.csv",
                "version": "1",
                "sha256": "0" * 64,
            }
            with pytest.raises(ServiceFault, match="not_found"):
                agent.capability(wrong)
        finally:
            agent.close()
            tokens.close()
    finally:
        fixture.close()
