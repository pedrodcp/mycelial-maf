"""Provision explicit owner goal management scopes for real compatibility tests."""

from __future__ import annotations

from typing import Any

from tools.human_fixture import HUMAN_CLIENT
from tools.policy_fixture import PolicyFixture


class GoalFixture(PolicyFixture):
    """Add goal controls independently of policy and membership administration."""

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Grant optional goal scope only to the established owner clients."""
        super().configure_realm(realm)
        realm["clientScopes"].append(
            {
                "name": "owner:goal:manage",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        for client in realm["clients"]:
            if client["clientId"] in {HUMAN_CLIENT, "owner-automation"}:
                client.setdefault("optionalClientScopes", []).append("owner:goal:manage")
