"""Observe scene 2b of the three-owner demo against real original-authority state.

Alpha owns the original content and its disclosure policy. Bravo is a member under a
second owner and Charlie a member under a third owner. Alpha's policy names Bravo as
the only permitted recipient. Bravo then asks Alpha's authority to disclose Alpha's
content to Charlie. The test records what the authority answers; it does not claim to
stop a malicious Bravo host that already holds the bytes.

This test uses the SDK between agents. It does not run Bravo's received-copy flow, so
it cannot show Bravo's own local consent flag.
"""

from __future__ import annotations

import json
import os
import platform
from collections.abc import Iterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.network_client import NetworkClient
from mycelial.services.settings import ServiceFault
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    disclosure_request,
    registered,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import environment as _authority_environment
from tests.integration.test_policy_postgres import environment as _policy_environment
from tests.integration.test_work_postgres import session
from tools.network_fixture import AGENT_SCOPES, NETWORK_AUDIENCE

allocation_case = _allocation_case
authority_environment = _authority_environment
policy_environment = _policy_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DISCLOSURE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real original-authority disclosure qualification",
    ),
]

CHARLIE_AGENT = "00000000-0000-4000-8000-000000000601"
CHARLIE_PRINCIPAL = "00000000-0000-4000-8000-000000000316"
CHARLIE_OWNER = "00000000-0000-4000-8000-000000000703"


@pytest.fixture
def charlie_enrolled(disclosure_environment: DisclosureEnvironment) -> Iterator[None]:
    """Enroll and approve Charlie as a network member under a third owner."""
    e = disclosure_environment
    base = e.case[0]
    fixture = base.fixture
    network_id = base.agent_settings.network_id
    network_session, subject = session(e, NETWORK_AUDIENCE, AGENT_SCOPES)
    operator = create_pool(
        fixture.operator_settings().model_copy(
            update={"name": base.network_settings.database.name}
        ),
        1,
        control=False,
    )
    network = NetworkClient(
        base.network_settings.public_origin, UUID(network_id), network_session, tls=fixture.tls
    )
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.principals VALUES "
                    "(:id,:issuer,:subject,:client,'agent',:scopes,true,:owner,:agent,:network)"
                ),
                {
                    "id": UUID(CHARLIE_PRINCIPAL),
                    "issuer": fixture.issuer,
                    "subject": subject,
                    "client": network_session.client_id,
                    "scopes": list(AGENT_SCOPES),
                    "owner": UUID(CHARLIE_OWNER),
                    "agent": UUID(CHARLIE_AGENT),
                    "network": UUID(network_id),
                },
            )
        network.enroll(
            UUID(CHARLIE_AGENT),
            UUID(CHARLIE_PRINCIPAL),
            "https://charlie.example.test/",
            command_id=uuid4(),
        )
        with fixture.admin_login() as login:
            admin = NetworkClient(
                base.network_settings.control_origin, UUID(network_id), login, tls=fixture.tls
            )
            try:
                admin.approve(UUID(CHARLIE_AGENT), 1, "three-owner demo", command_id=uuid4())
            finally:
                admin.close()
        yield
    finally:
        network.close()
        operator.dispose()
        network_session.close()


def allow_recipients(e: DisclosureEnvironment, recipients: list[str]) -> None:
    """Activate Alpha's policy so `share.input` is allowed only to the named agents."""
    from pathlib import Path

    base = e.case[0]
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="recipients-" + uuid4().hex,
        ownerId=base.agent_settings.owner_id,
        agentId=base.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": f"share-{index}",
            "operations": ["share.input"],
            "when": {
                "fact": "/recipient/agentId",
                "op": "eq",
                "valueType": "string",
                "value": recipient,
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
        for index, recipient in enumerate(recipients)
    ]
    e.policies.register("policy", body, command_id=uuid4())
    with base.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    e.policies.change("policy", definition_reference(body), revision or 0, command_id=uuid4())


def forward_to(e: DisclosureEnvironment, content: Any, recipient: str) -> dict[str, Any]:
    """Return Bravo's request to Alpha's authority to disclose Alpha's content onward."""
    base = e.case[0]
    return {
        **disclosure_request(e, content),
        "senderAgentId": base.fixture.second_agent_id,
        "recipientAgentId": recipient,
    }


def observe(client: Any, request: dict[str, Any]) -> dict[str, Any]:
    """Record the authority's answer, whether it is a refusal or a decision record."""
    try:
        record = client.request(request)
    except ServiceFault as fault:
        return {"raised": str(fault), "status": getattr(fault, "status", None)}
    return {"state": record["state"], "claimState": record["claimState"], "record": record}


def test_original_authority_refuses_a_recipient_it_did_not_name(
    disclosure_environment: DisclosureEnvironment, charlie_enrolled: None
) -> None:
    e = disclosure_environment
    bravo = e.case[0].fixture.second_agent_id
    allow_recipients(e, [bravo])
    content = registered(e)

    control = observe(e.sender, disclosure_request(e, content))
    print("2b control, Alpha to Bravo:", json.dumps(control, default=str)[:300], flush=True)
    assert control.get("state") == "approved", control

    refused = observe(e.recipient, forward_to(e, content, CHARLIE_AGENT))
    print("2b forward, Bravo to Charlie:", json.dumps(refused, default=str)[:600], flush=True)
    assert refused.get("state") != "approved", refused

    # Cause check: only Alpha's recipient rule changes. The same forward now succeeds.
    allow_recipients(e, [bravo, CHARLIE_AGENT])
    allowed = observe(e.recipient, forward_to(e, content, CHARLIE_AGENT))
    print("2b cause check, rule widened:", json.dumps(allowed, default=str)[:300], flush=True)
    assert allowed.get("state") == "approved", allowed
