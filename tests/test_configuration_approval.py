"""Bind configuration consent to its actual owner, network and exact content."""

from pathlib import Path
from uuid import uuid4

import pytest

from mycelial.approvals import validate_binding
from mycelial.policy import evaluate_policy, parse_policy_toml
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A77", "A82")


def test_configuration_approval_cannot_authorise_execution_or_foreign_owner_content() -> None:
    agent, network = str(uuid4()), str(uuid4())
    context = {
        "kind": "configuration",
        "authorityAgentId": agent,
        "networkId": network,
        "configurationRef": {"name": "capability", "version": "1", "sha256": "a" * 64},
    }
    binding = {
        "ownerId": str(uuid4()),
        "agentId": agent,
        "actionId": str(uuid4()),
        "context": context,
        "recipientRef": "network:" + network,
        "operationKind": "configuration.publish",
        "parametersSha256": "b" * 64,
        "dataSha256": "a" * 64,
        "policyRef": {"name": "policy", "version": "1", "sha256": "c" * 64},
        "authorityEndsAt": "2026-11-13T00:00:00Z",
    }
    assert validate_binding(binding) == binding
    for change in (
        {"operationKind": "action.execute"},
        {"dataSha256": "d" * 64},
        {"recipientRef": "network:" + str(uuid4())},
        {"context": {**context, "authorityAgentId": str(uuid4())}},
    ):
        with pytest.raises(ServiceFault, match="invalid_request"):
            validate_binding({**binding, **change})


def test_publication_policy_cannot_authorise_backup_or_an_unbound_network() -> None:
    network = str(uuid4())
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy["rules"] = [
        {
            "ruleId": "publish-exact-network",
            "operations": ["configuration.publish"],
            "effect": "allow",
            "reasonCode": "owner_configuration_rule",
            "when": {
                "fact": "/recipient/networkId",
                "op": "eq",
                "valueType": "string",
                "value": network,
            },
        }
    ]
    facts = {"/recipient/networkId": network}
    assert evaluate_policy(policy, "configuration.publish", facts).effect == "allow"
    assert evaluate_policy(policy, "configuration.backup", facts).effect == "deny"
    assert evaluate_policy(policy, "configuration.publish", {}).effect == "deny"
    assert (
        evaluate_policy(
            policy, "configuration.publish", {"/recipient/networkId": str(uuid4())}
        ).effect
        == "deny"
    )
