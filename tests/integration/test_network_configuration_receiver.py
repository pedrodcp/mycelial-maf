"""Qualify network copies through real authenticated publication and retrieval."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import uuid4

import httpx2
import pytest
import rfc8785

from mycelial.capabilities import CapabilityDefinition
from tests.integration.test_configuration_claims_postgres import (
    ConfigurationCase,
    configuration_case,
    environment,
)
from tools.network_fixture import NetworkFixture

__all__ = ["configuration_case", "environment"]

pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed real network configuration qualification",
    ),
]


def test_unconfigured_network_cannot_retain_publisher_asserted_configuration() -> None:
    """Admission and a valid digest cannot replace original-owner authority."""
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        settings = fixture.provision_network()
        fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as http:
            enrolled = fixture.agent_request(
                http,
                settings,
                "POST",
                "enrollment",
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.agent_id,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://agent.example.test/",
                },
            )
            assert enrolled.status_code == 202
            with fixture.admin_login() as login:
                approved = fixture.admin_request(
                    http,
                    settings,
                    login,
                    "POST",
                    "membership/commands",
                    {
                        "commandId": str(uuid4()),
                        "agentId": fixture.agent_id,
                        "expectedRevision": 1,
                        "state": "approved",
                        "reasonCode": "configuration_receiver_test",
                    },
                )
                assert approved.status_code == 200
            body: dict[str, Any] = {
                "providerAgentId": fixture.agent_id,
                "name": "unproven-network-copy",
                "version": "1",
                "description": "Synthetic publisher assertion without source authority",
                "lastUpdatedAt": "2026-11-12T00:00:00Z",
                "decisionMetadataSchema": False,
                "inputSchema": False,
                "outputSchema": False,
                "supportedConstraints": False,
                "retrySafety": {"mode": "no_automatic_repeat"},
            }
            definition = CapabilityDefinition.from_body(rfc8785.dumps(body))
            # Keep the previously accepted request valid: a rejection caused only
            # by the new command envelope would not establish the authority gate.
            response = fixture.agent_request(
                http, settings, "POST", "capabilities", dict(definition.publication())
            )
            assert response.status_code == 503
            reference = definition.publication()["contractRef"]
            fetched = fixture.agent_request(
                http,
                settings,
                "GET",
                "capabilities/"
                + "/".join(
                    reference[field] for field in ("providerAgentId", "name", "version", "sha256")
                ),
            )
            assert fetched.status_code == 404
    finally:
        fixture.close()


def test_registered_owner_configuration_is_published_through_distinct_network_identity(
    configuration_case: ConfigurationCase,
) -> None:
    """An installed receiver consults the actual source over authenticated TLS."""
    import json
    from uuid import UUID

    from joserfc.jwk import ECKey
    from sqlalchemy import text

    from mycelial.services.database import create_pool
    from mycelial.services.operator import configure_retention, register_membership_receiver
    from mycelial.services.policy import PolicyStore
    from tools.authority_fixture import PUBLISHER_CLIENT, PUBLISHER_SUBJECT
    from tools.identity_fixture import CLIENT_ID, write_private
    from tools.network_fixture import NETWORK_SERVICE_ID
    from tools.service_fixture import start_service

    case = configuration_case
    e, fixture = case.environment, case.environment.fixture
    suffix = uuid4().hex

    def credentials(name: str, key: Any) -> tuple[str, str]:
        assertion = fixture.directory / f"receiver-{name}-assertion-{suffix}.json"
        proof = fixture.directory / f"receiver-{name}-proof-{suffix}.json"
        write_private(assertion, json.dumps(key.as_dict(private=True)))
        write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
        return str(assertion), str(proof)

    agent_assertion, agent_proof = credentials("agent", fixture.service_key)
    agent_profile = fixture.directory / f"receiver-agent-profile-{suffix}.json"
    write_private(
        agent_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": e.agent_settings.network_id,
                "agentId": fixture.agent_id,
                "principalId": fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": agent_assertion,
                "proofKeyFile": agent_proof,
            }
        ),
    )
    source_settings = e.agent_settings.model_copy(
        update={
            "network_origin": e.network_settings.public_origin,
            "network_issuer": fixture.issuer,
            "network_agent_profile": str(agent_profile),
            "network_ca_file": str(fixture.directory / "tls.crt"),
        }
    )
    network_assertion, network_proof = credentials("network", fixture.publisher_key)
    network_profile = fixture.directory / f"receiver-network-profile-{suffix}.json"
    write_private(
        network_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": e.network_settings.network_id,
                "principalId": NETWORK_SERVICE_ID,
                "issuer": fixture.issuer,
                "clientId": PUBLISHER_CLIENT,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": network_assertion,
                "proofKeyFile": network_proof,
                "caFile": str(fixture.directory / "tls.crt"),
            }
        ),
    )
    receiver_settings = e.network_settings.model_copy(
        update={
            "membership_publisher_profile": str(network_profile),
            "configuration_retention_seconds": 600,
        }
    )
    privileged = fixture.operator_settings().model_copy(
        update={"name": e.network_settings.database.name}
    )
    operator = create_pool(privileged, 1, control=False)
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client,"
                    "scopes=array_append(scopes,'network:configuration:claim') "
                    "WHERE principal_id=:id"
                ),
                {
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                    "id": UUID(NETWORK_SERVICE_ID),
                },
            )
            configure_retention(connection, receiver_settings)
        register_membership_receiver(
            operator, UUID(fixture.agent_id), source_settings.control_origin
        )
        fixture.docker("stop", "--time", "1", e.service_container)
        e.service_container = start_service(
            fixture, source_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        fixture.docker("stop", "--time", "1", e.network_container)
        e.network_container = start_service(
            fixture, receiver_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        registration = PolicyStore(e.authority.store).read(
            case.owner, case.request["configurationRef"]
        )
        definition = CapabilityDefinition.from_body(rfc8785.dumps(registration["body"]))
        publication = definition.publication()
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as http:
            published = fixture.agent_request(
                http,
                receiver_settings,
                "POST",
                "capabilities",
                {"commandId": str(uuid4()), "publication": publication},
            )
            assert published.status_code == 200
            assert published.json() == publication
            reference = publication["contractRef"]
            fetched = fixture.agent_request(
                http,
                receiver_settings,
                "GET",
                "capabilities/"
                + "/".join(
                    reference[field] for field in ("providerAgentId", "name", "version", "sha256")
                ),
            )
            assert fetched.status_code == 200
            assert fetched.json() == publication
    finally:
        operator.dispose()
