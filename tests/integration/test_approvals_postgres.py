"""Qualify owner approvals and single-use broker consumption with real services."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from uuid import UUID, uuid4

import pytest
from joserfc.jwk import ECKey
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference
from mycelial.services.approval_client import ApprovalClient
from mycelial.services.approvals import ApprovalStore
from tests.integration.test_broker_postgres import Environment as BrokerEnvironment
from tests.integration.test_broker_postgres import activate_policy
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_live_authority import environment as _authority_environment
from tools.human_fixture import AUTOMATION_SUBJECT, HUMAN_AUDIENCE, HUMAN_CLIENT, HUMAN_SUBJECT

broker_environment = _broker_environment
authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A08", "A18", "A30", "A66", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_APPROVAL_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real owner/API/HTTPS approval qualification",
    ),
]


@dataclass
class Environment:
    broker: BrokerEnvironment
    client: ApprovalClient
    tokens: ServiceTokenClient
    store: ApprovalStore


@pytest.fixture(scope="module")
def environment(broker_environment: BrokerEnvironment) -> Iterator[Environment]:
    e = broker_environment
    fixture = e.authority.fixture
    scope = str(uuid4())
    fixture.operator_request(
        "POST",
        "/client-scopes",
        {
            "id": scope,
            "name": "owner:approval:manage",
            "protocol": "openid-connect",
            "attributes": {"include.in.token.scope": "true"},
        },
    )
    for name in (HUMAN_CLIENT, "owner-automation"):
        client = fixture.operator_request("GET", f"/clients?clientId={name}")[0]
        if name == HUMAN_CLIENT:
            # Network enrollment is complete. This fixture now gives the native
            # client only its owner audience/scope family for real owner MFA/CLI.
            client["defaultClientScopes"] = ["owner:records:read"]
            for mapper in client["protocolMappers"]:
                if mapper["protocolMapper"] == "oidc-audience-mapper":
                    mapper["config"]["included.custom.audience"] = HUMAN_AUDIENCE
            fixture.operator_request("PUT", f"/clients/{client['id']}", client)
        fixture.operator_request("PUT", f"/clients/{client['id']}/optional-client-scopes/{scope}")
    with e.authority.operator.begin() as connection:
        # Retain the legacy compatibility principal referenced by old command
        # rows. A distinct real UUIDv4 human registration owns new grant evidence.
        connection.execute(
            text(
                "UPDATE control.principals SET subject='compatibility-owner' WHERE principal_id=:id"
            ),
            {"id": UUID(int=301)},
        )
        connection.execute(
            text(
                "INSERT INTO control.principals SELECT :id,issuer,:subject,client_id,kind,"
                "array_append(scopes,'owner:approval:manage'),enabled,owner_id,agent_id,network_id "
                "FROM control.principals WHERE principal_id=:old"
            ),
            {"id": UUID(HUMAN_SUBJECT), "subject": HUMAN_SUBJECT, "old": UUID(int=301)},
        )
        connection.execute(
            text(
                "UPDATE control.principals SET principal_id=:new,"
                "scopes=array_append(scopes,'owner:approval:manage') WHERE principal_id=:old"
            ),
            {"new": UUID(AUTOMATION_SUBJECT), "old": UUID(int=304)},
        )
    tokens = ServiceTokenClient(
        "owner-automation",
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    client = ApprovalClient(
        e.authority.agent_settings.control_origin,
        UUID(e.authority.agent_settings.instance_id),
        tokens,
        tls=fixture.tls,
    )
    try:
        yield Environment(e, client, tokens, ApprovalStore(e.authority.authority.store))
    finally:
        client.close()
        tokens.close()


def test_owner_grant_is_separate_and_exact_broker_resume_consumes_once(
    environment: Environment,
) -> None:
    e = environment
    b = e.broker
    activate_policy(b, "require_approval")
    reference = definition_reference(b.manifest.model_dump(mode="json"))
    before = list(b.destination.effects)
    key = uuid4().hex
    proposed = b.broker.execute(b.session, key, reference, "/effects/add", {"amount": 101})
    identifier = UUID(proposed.intent["approvalRef"])
    pending = e.client.read(identifier)
    assert pending["state"] == "pending" and pending["revision"] == 1
    assert b.destination.effects == before
    command = uuid4()
    granted = e.client.change(identifier, 1, command="grant", command_id=command)
    assert granted["state"] == "granted"
    assert b.destination.effects == before
    assert b.broker.execute(b.session, key, reference, "/effects/add", {"amount": 101}) == proposed
    result = b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
    assert result.receipt is not None and result.receipt["outcome"] == "succeeded"
    consumed = e.client.read(identifier)
    assert consumed["state"] == "consumed"
    assert consumed["actionIntentId"] == result.intent["actionId"]
    assert b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"])) == result
    assert e.client.change(identifier, 1, command="grant", command_id=command) == granted
    assert b.destination.effects == before + [{"amount": 101}]
