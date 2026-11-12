"""Opt in to real original-owner configuration authority for directory qualification.

This fixture creates a fresh owner database and real OIDC/TLS source service. It
does not repair legacy rows, invent retained source provenance, or replace the
network's production source client. Owner setup uses the approved authenticated
durable compatibility seam; each publication and read uses the actual network
service identity against the running source authority.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import Engine, text

from mycelial.capabilities import CapabilityDefinition
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.operator import (
    configure_retention,
    register_membership_publisher,
    register_membership_receiver,
)
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceSettings
from mycelial.services.store import ControlStore
from tools.authority_fixture import (
    PEER_AUDIENCE,
    PUBLISHER_CLIENT,
    PUBLISHER_SUBJECT,
    AuthorityFixture,
)
from tools.identity_fixture import CLIENT_ID, write_private
from tools.network_fixture import NETWORK_SERVICE_ID
from tools.service_fixture import start_service


@dataclass
class DirectoryConfiguration:
    """Own fresh source state while preserving the caller's real network endpoints."""

    network_settings: ServiceSettings
    source_settings: ServiceSettings
    source: PolicyStore
    owner: AuthenticatedIdentity
    pools: DatabasePools
    source_operator: Engine
    network_operator: Engine
    network_container: str

    def register(self, definition: CapabilityDefinition) -> None:
        """Register original canonical owner content before asking the network to copy it."""
        registration: dict[str, Any] = {
            "commandId": str(uuid4()),
            "kind": "capability",
            "body": dict(definition.publication()["body"]),
        }
        self.source.register(
            self.owner,
            rfc8785.dumps(registration),
        )

    def close(self) -> None:
        """Release source/operator DB sessions; the enclosing fixture owns containers."""
        self.pools.close()
        self.source_operator.dispose()
        self.network_operator.dispose()


def configure_directory_source(
    fixture: AuthorityFixture,
    settings: ServiceSettings,
    container: str,
    *,
    image: str,
    second: bool = False,
) -> DirectoryConfiguration:
    """Provision one real source after ordinary administrator admission has completed."""
    agent_id = fixture.second_agent_id if second else fixture.agent_id
    owner_id = fixture.second_owner_id if second else fixture.owner_id
    principal_id = fixture.second_principal_id if second else fixture.agent_principal_id
    agent_key = fixture.other_key if second else fixture.service_key
    client_id = "agent-b" if second else CLIENT_ID
    source_settings, source_migrator = fixture.provision(
        f"directory_source_{UUID(agent_id).hex[-8:]}_{uuid4().hex[:8]}",
        owner=UUID(owner_id).int,
        agent=UUID(agent_id).int,
        network=UUID(settings.network_id).int,
    )
    trust = source_settings.trusts[0].model_copy(
        update={
            "audiences": [*source_settings.trusts[0].audiences, PEER_AUDIENCE],
            "peer_audience": PEER_AUDIENCE,
        }
    )
    suffix = uuid4().hex

    def credentials(label: str, key: RSAKey) -> tuple[str, str]:
        assertion, proof = (
            fixture.directory / f"directory-{label}-assertion-{suffix}.json",
            fixture.directory / f"directory-{label}-proof-{suffix}.json",
        )
        write_private(assertion, json.dumps(key.as_dict(private=True)))
        write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
        return str(assertion), str(proof)

    agent_assertion, agent_proof = credentials("agent", agent_key)
    agent_profile = fixture.directory / f"directory-agent-profile-{suffix}.json"
    write_private(
        agent_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": settings.network_id,
                "agentId": agent_id,
                "principalId": principal_id,
                "clientId": client_id,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": agent_assertion,
                "proofKeyFile": agent_proof,
            }
        ),
    )
    source_settings = source_settings.model_copy(
        update={
            "trusts": [trust],
            "network_origin": settings.public_origin,
            "network_issuer": fixture.issuer,
            "network_agent_profile": str(agent_profile),
            "network_ca_file": str(fixture.directory / "tls.crt"),
            "configuration_retention_seconds": 3600,
        }
    )
    publisher_assertion, publisher_proof = credentials("publisher", fixture.publisher_key)
    publisher_profile = fixture.directory / f"directory-publisher-profile-{suffix}.json"
    write_private(
        publisher_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": settings.network_id,
                "principalId": NETWORK_SERVICE_ID,
                "issuer": fixture.issuer,
                "clientId": PUBLISHER_CLIENT,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": publisher_assertion,
                "proofKeyFile": publisher_proof,
                "caFile": str(fixture.directory / "tls.crt"),
            }
        ),
    )
    network_settings = settings.model_copy(
        update={
            "membership_publisher_profile": str(publisher_profile),
            "configuration_retention_seconds": 3600,
        }
    )
    source_operator = create_pool(source_migrator, 1, control=False)
    network_operator = create_pool(
        fixture.operator_settings().model_copy(update={"name": settings.database.name}),
        1,
        control=False,
    )
    pools = DatabasePools(source_settings.database, "agent")
    result: DirectoryConfiguration | None = None
    try:
        owner = AuthenticatedIdentity(
            uuid4(), UUID(source_settings.instance_id), "explicit-owner-harness", "fresh"
        )
        with source_operator.begin() as connection:
            configure_retention(connection, source_settings)
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,owner_id,agent_id,network_id) VALUES (:id,:issuer,"
                    "'directory-source-owner','directory-source-owner','owner_human',"
                    "ARRAY['owner:policy:manage','owner:records:read'],true,:owner,:agent,:network)"
                ),
                {
                    "id": owner.principal_id,
                    "issuer": fixture.issuer,
                    "owner": UUID(source_settings.owner_id),
                    "agent": UUID(source_settings.instance_id),
                    "network": UUID(settings.network_id),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,network_id) VALUES (:id,:issuer,:subject,:client,"
                    "'network_service',ARRAY['network:membership:publish',"
                    "'network:configuration:claim'],true,:network)"
                ),
                {
                    "id": UUID(NETWORK_SERVICE_ID),
                    "issuer": fixture.issuer,
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                    "network": UUID(settings.network_id),
                },
            )
        register_membership_publisher(
            source_operator,
            UUID(settings.network_id),
            UUID(NETWORK_SERVICE_ID),
            UUID(principal_id),
        )
        source = PolicyStore(ControlStore(pools, source_settings))
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            name="directory-publication-" + suffix,
            ownerId=source_settings.owner_id,
            agentId=source_settings.instance_id,
        )
        policy["rules"] = [
            {
                "ruleId": "publish-to-registered-network",
                "operations": ["configuration.publish"],
                "when": {
                    "fact": "/recipient/networkId",
                    "op": "eq",
                    "valueType": "string",
                    "value": settings.network_id,
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            }
        ]
        source.register(
            owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": policy})
        )
        source.change(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": "policy",
                    "definitionRef": definition_reference(policy),
                    "command": "activate",
                }
            ),
        )
        with network_operator.begin() as connection:
            configure_retention(connection, network_settings)
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client,"
                    "scopes=array_append(scopes,'network:configuration:claim') "
                    "WHERE principal_id=:id"
                ),
                {
                    "id": UUID(NETWORK_SERVICE_ID),
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                },
            )
        register_membership_receiver(
            network_operator, UUID(agent_id), source_settings.control_origin
        )
        start_service(fixture, source_settings, image)
        fixture.docker("stop", "--time", "1", container)
        network_container = start_service(fixture, network_settings, image)
        result = DirectoryConfiguration(
            network_settings,
            source_settings,
            source,
            owner,
            pools,
            source_operator,
            network_operator,
            network_container,
        )
        return result
    finally:
        if result is None:
            pools.close()
            source_operator.dispose()
            network_operator.dispose()
