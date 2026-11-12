"""Provision distinct real peer-event, network and owner audiences for ticket 07."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any

from joserfc.jwk import RSAKey

from tools.identity_fixture import client_config
from tools.network_fixture import NetworkFixture

PEER_AUDIENCE = "mycelial:peer:authority-compat"
PUBLISHER_SUBJECT = "00000000-0000-4000-8000-000000000351"
PUBLISHER_CLIENT = "network-publisher"


@dataclass
class AuthorityFixture(NetworkFixture):
    """Keep publisher credentials separate from all agents and the human administrator."""

    publisher_key: RSAKey = field(
        default_factory=lambda: RSAKey.generate_key(2048, parameters={"kid": "publisher-1"}),
        repr=False,
    )

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Mint only peer-audience membership events for the registered network service."""
        super().configure_realm(realm)
        from tools.human_fixture import HUMAN_AUDIENCE

        # The base fixture shares mapper objects while constructing the realm.
        # Detach automation before restoring its distinct private owner audience.
        for client in realm["clients"]:
            if client["clientId"] == "owner-automation":
                client["protocolMappers"] = copy.deepcopy(client["protocolMappers"])
                for mapper in client["protocolMappers"]:
                    if mapper["protocolMapper"] == "oidc-audience-mapper":
                        mapper["config"]["included.custom.audience"] = HUMAN_AUDIENCE
        realm["clientScopes"].append(
            {
                "name": "network:membership:publish",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        realm["clientScopes"].append(
            {
                "name": "network:configuration:claim",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        publisher = client_config(PUBLISHER_CLIENT, self.publisher_key, framework=True)
        publisher["id"] = "00000000-0000-4000-8000-000000000352"
        publisher["defaultClientScopes"] = ["network:membership:publish"]
        publisher["optionalClientScopes"] = ["network:configuration:claim"]
        for mapper in publisher["protocolMappers"]:
            if mapper["protocolMapper"] == "oidc-audience-mapper":
                mapper["config"]["included.custom.audience"] = PEER_AUDIENCE
        realm["clients"].append(publisher)
        realm["users"].append(
            {
                "id": PUBLISHER_SUBJECT,
                "username": f"service-account-{PUBLISHER_CLIENT}",
                "enabled": True,
                "serviceAccountClientId": PUBLISHER_CLIENT,
            }
        )
