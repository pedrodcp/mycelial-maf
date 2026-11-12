"""Qualify original-owner configuration authority before any network copy exists."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import uuid4

import pytest
import rfc8785

from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment, environment

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed original-owner configuration qualification",
    ),
]


def test_owner_registers_exact_capability_but_cannot_register_another_provider(
    environment: Environment,
) -> None:
    e = environment
    body: dict[str, Any] = {
        "providerAgentId": e.settings.instance_id,
        "name": "configuration-provenance-test",
        "version": "1",
        "description": "Synthetic bounded configuration",
        "lastUpdatedAt": "2026-11-12T00:00:00Z",
        "decisionMetadataSchema": False,
        "inputSchema": False,
        "outputSchema": False,
        "supportedConstraints": False,
        "retrySafety": {"mode": "no_automatic_repeat"},
    }
    reference = definition_reference(body)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "capability", "body": body}),
    )
    assert e.store.read(e.identity, reference)["body"] == body
    foreign = {**body, "name": "foreign-provider", "providerAgentId": str(uuid4())}
    with pytest.raises(ServiceFault, match="forbidden"):
        e.store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "capability", "body": foreign}),
        )
