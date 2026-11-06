"""Provision explicitly scoped owner-management identities for policy compatibility."""

from __future__ import annotations

from typing import Any

from tools.human_fixture import HUMAN_CLIENT
from tools.service_fixture import ServiceFixture


class PolicyFixture(ServiceFixture):
    """Add only the policy-management scope; never grant approval or peer authority."""

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Explicitly register an optional policy scope for owner human/automation tests."""
        super().configure_realm(realm)
        realm["clientScopes"].append(
            {
                "name": "owner:policy:manage",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        for client in realm["clients"]:
            if client["clientId"] in {HUMAN_CLIENT, "owner-automation"}:
                client.setdefault("optionalClientScopes", []).append("owner:policy:manage")
