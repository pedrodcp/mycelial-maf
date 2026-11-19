"""Provision the exact Q7 providers in the existing local compatibility topology.

There are three agent services and two owners, separate database roles and
artifact volumes. The fixture shares one IdP realm and PostgreSQL cluster, so it
does not qualify separate management issuers, hosts or restricted execution.
Operator SQL below provisions identities; behavior is observed through services.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Engine, text

from examples.reference_apps.catalog import write_catalog
from examples.reference_apps.contracts import load_reference_contracts
from examples.reference_apps.workflow import write_requester_catalog
from mycelial.capabilities import CapabilityDefinition
from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.policy_client import PolicyClient
from mycelial.services.requester import WorkPeer
from mycelial.services.settings import ServiceSettings
from mycelial.services.work_client import WorkClient
from tests.integration.test_work_postgres import (
    PEER_SCOPES,
    WorkEnvironment,
    configuration_publication_rule,
    configure_work_configuration_sources,
    profile,
    register_peer,
    session,
    timestamp,
)
from tools.authority_fixture import PEER_AUDIENCE, AuthorityFixture
from tools.identity_fixture import write_private
from tools.network_fixture import AGENT_SCOPES, NETWORK_AUDIENCE
from tools.service_fixture import start_service

CHECKSUM_AGENT = "00000000-0000-4000-8000-000000000502"
CHECKSUM_PRINCIPAL = "00000000-0000-4000-8000-000000000314"


@dataclass
class ReferenceFixture(AuthorityFixture):
    """Keep the approved immutable profile provider identity during provisioning."""

    second_agent_id: str = "00000000-0000-4000-8000-000000000501"
    goal_owner_principal_id: str = "00000000-0000-4000-8000-000000000315"


def activate(client: PolicyClient, kind: str, body: dict[str, Any]) -> dict[str, Any]:
    """Register and explicitly activate one owner-controlled definition."""
    client.register(kind, body, command_id=uuid4())
    return client.change(kind, definition_reference(body), 0, command_id=uuid4())


def install_handlers(
    e: WorkEnvironment, settings: ServiceSettings, policies: PolicyClient
) -> ServiceSettings:
    """Use the shipped provider catalog unchanged, selecting this provider's entry."""
    root = e.disclosure.case[0].fixture.directory / ("reference-" + uuid4().hex)
    catalog = write_catalog(root)
    document = json.loads(catalog.read_text())
    for entry in document["handlers"]:
        if entry["registration"]["capabilityRef"]["providerAgentId"] == settings.instance_id:
            activate(policies, "custom_handler", entry["registration"])
    artifacts, staging = root / "artifacts", root / "staging"
    artifacts.mkdir(mode=0o700)
    staging.mkdir(mode=0o700)
    return settings.model_copy(
        update={
            "worker_catalog": str(catalog),
            "artifact_volume": str(artifacts),
            "worker_staging_root": str(staging),
        }
    )


@dataclass
class ReferenceEnvironment:
    work: WorkEnvironment
    checksum_settings: ServiceSettings
    checksum_operator: Engine
    checksum_policy: PolicyClient
    checksum_network: NetworkClient
    checksum_container: str
    checksum_work: WorkClient
    checksum_disclosure: DisclosureClient
    checksum_peer: ServiceTokenClient
    alternate_profile: CapabilityDefinition
    requester_catalog: Path

    def peers(self) -> dict[UUID, WorkPeer]:
        """Return only operator-pinned work/disclosure transports."""
        return {
            UUID(self.work.settings.instance_id): WorkPeer(self.work.client, self.work.preflight),
            UUID(CHECKSUM_AGENT): WorkPeer(self.checksum_work, self.checksum_disclosure),
        }


@pytest.fixture
def reference_environment(work_environment: WorkEnvironment) -> Iterator[ReferenceEnvironment]:
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    network_session, network_subject = session(e.disclosure, NETWORK_AUDIENCE, AGENT_SCOPES)
    peer_session, peer_subject = session(e.disclosure, PEER_AUDIENCE, PEER_SCOPES)
    operator = network_operator = None
    clients: list[Any] = []
    try:
        network_operator = create_pool(
            fixture.operator_settings().model_copy(
                update={"name": base.network_settings.database.name}
            ),
            1,
            control=False,
        )
        with network_operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.principals VALUES "
                    "(:id,:issuer,:subject,:client,'agent',:scopes,true,:owner,:agent,:network)"
                ),
                dict(
                    id=UUID(CHECKSUM_PRINCIPAL),
                    issuer=fixture.issuer,
                    subject=network_subject,
                    client=network_session.client_id,
                    scopes=list(AGENT_SCOPES),
                    owner=UUID(fixture.second_owner_id),
                    agent=UUID(CHECKSUM_AGENT),
                    network=UUID(e.settings.network_id),
                ),
            )
        network = NetworkClient(
            base.network_settings.public_origin,
            UUID(e.settings.network_id),
            network_session,
            tls=fixture.tls,
        )
        clients.append(network)
        network.enroll(
            UUID(CHECKSUM_AGENT),
            UUID(CHECKSUM_PRINCIPAL),
            "https://checksum.example.test/",
            command_id=uuid4(),
        )
        with fixture.admin_login() as login:
            admin = NetworkClient(
                base.network_settings.control_origin,
                UUID(e.settings.network_id),
                login,
                tls=fixture.tls,
            )
            try:
                admin.approve(UUID(CHECKSUM_AGENT), 1, "reference", command_id=uuid4())
            finally:
                admin.close()
        settings, migrator = fixture.provision(
            "reference_checksum_" + uuid4().hex[:8],
            owner=UUID(fixture.second_owner_id).int,
            agent=UUID(CHECKSUM_AGENT).int,
            network=UUID(e.settings.network_id).int,
        )
        settings = settings.model_copy(update={"trusts": e.settings.trusts})
        operator = create_pool(migrator, 1, control=False)
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:artifact:manage') "
                    "WHERE kind='owner_service' AND enabled"
                )
            )
        with operator.begin() as connection, e.operator.connect() as provider_connection:
            connection.execute(
                text("DELETE FROM control.principals WHERE kind IN ('owner_human','owner_service')")
            )
            for row in provider_connection.execute(
                text("SELECT * FROM control.principals WHERE kind='owner_service' AND enabled")
            ).mappings():
                connection.execute(
                    text(
                        "INSERT INTO control.principals VALUES "
                        "(:id,:issuer,:subject,:client,'owner_service',:scopes,true,:owner,:agent,:network)"
                    ),
                    dict(
                        id=uuid4(),
                        issuer=row["issuer"],
                        subject=row["subject"],
                        client=row["client_id"],
                        scopes=row["scopes"],
                        owner=UUID(fixture.second_owner_id),
                        agent=UUID(CHECKSUM_AGENT),
                        network=UUID(e.settings.network_id),
                    ),
                )
        requester_subject = fixture.operator_request(
            "GET", "/clients?clientId=" + e.requester.client_id
        )[0]["id"]
        requester_subject = fixture.operator_request(
            "GET", f"/clients/{requester_subject}/service-account-user"
        )["id"]
        for engine in (base.operator, e.operator, operator):
            register_peer(
                engine,
                e.disclosure,
                CHECKSUM_PRINCIPAL,
                CHECKSUM_AGENT,
                fixture.second_owner_id,
                peer_session,
                peer_subject,
            )
        register_peer(
            operator,
            e.disclosure,
            fixture.agent_principal_id,
            fixture.agent_id,
            fixture.owner_id,
            e.requester,
            requester_subject,
        )
        publications = load_reference_contracts()
        alternate_body: dict[str, Any] = dict(publications["profile.csv"]["body"])
        alternate_body["providerAgentId"] = CHECKSUM_AGENT
        alternate = CapabilityDefinition.from_body(rfc8785.dumps(alternate_body))
        checksum = CapabilityDefinition.from_publication(
            json.dumps(publications["checksum.bytes"]).encode()
        )
        manifest = fixture.directory / ("reference-contracts-" + uuid4().hex + ".json")
        write_private(
            manifest,
            json.dumps(
                {
                    "version": 1,
                    "capabilities": [
                        {
                            "publication": contract.publication(),
                            "availability": "available",
                            "suspended": False,
                        }
                        for contract in (checksum, alternate)
                    ],
                }
            ),
        )
        settings = settings.model_copy(
            update={
                "network_origin": base.network_settings.public_origin,
                "network_issuer": fixture.issuer,
                "network_ca_file": str(fixture.directory / "tls.crt"),
                "network_agent_profile": profile(
                    e.disclosure, CHECKSUM_AGENT, CHECKSUM_PRINCIPAL, network_session
                ),
                "peer_agent_profile": profile(
                    e.disclosure, CHECKSUM_AGENT, CHECKSUM_PRINCIPAL, peer_session
                ),
                "peer_issuer": fixture.issuer,
                "peer_ca_file": str(fixture.directory / "tls.crt"),
                "peer_authorities": {
                    fixture.agent_id: e.root_settings.public_origin,
                    CHECKSUM_AGENT: settings.public_origin,
                },
                "work_contract_profile": str(manifest),
            }
        )
        configure_work_configuration_sources(
            e.disclosure, e.root_settings, settings, operator, provider_principal=CHECKSUM_PRINCIPAL
        )
        container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        policies = PolicyClient(
            settings.control_origin, UUID(CHECKSUM_AGENT), e.policies.session, tls=fixture.tls
        )
        clients.append(policies)
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=settings.owner_id,
            agentId=CHECKSUM_AGENT,
            name="reference-checksum-" + uuid4().hex,
        )
        policy["rules"] = [
            {
                "ruleId": "accept-checksum",
                "operations": ["work.accept"],
                "when": {
                    "fact": "/contract/name",
                    "op": "eq",
                    "valueType": "string",
                    "value": "checksum.bytes",
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            },
            configuration_publication_rule(settings.network_id),
        ]
        sharing = {
            "ruleId": "share-reference-results",
            "operations": ["share.input"],
            "when": {
                "fact": "/data/classification",
                "op": "eq",
                "valueType": "string",
                "value": "internal",
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
        policy["rules"].append(sharing)
        activate(policies, "policy", policy)
        for active in e.policies.activations()["items"]:
            if active["kind"] == "limits" and active["state"] == "active":
                activate(policies, "limits", e.policies.read(active["definitionRef"])["body"])
        for contract in (checksum, alternate):
            policies.register(
                "capability", dict(contract.publication()["body"]), command_id=uuid4()
            )
            network.publish_capability(contract, command_id=uuid4())
        entry = network.directory(filters=DirectoryFilters(agent_id=UUID(CHECKSUM_AGENT)))[
            "entries"
        ][0]

        network.publish_endpoint(
            UUID(CHECKSUM_AGENT),
            settings.public_origin,
            [checksum.publication()["contractRef"], alternate.publication()["contractRef"]],
            entry["revision"],
            reported_at=timestamp(datetime.now(UTC)),
            command_id=uuid4(),
        )
        settings = install_handlers(e, settings, policies)
        fixture.docker("stop", "--time", "1", container)
        container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        active = next(
            item
            for item in e.policies.activations()["items"]
            if item["kind"] == "policy" and item["state"] == "active"
        )
        provider_policy = e.policies.read(active["definitionRef"])["body"]
        provider_policy["name"] = "reference-provider-sharing-" + uuid4().hex
        provider_policy["rules"].append(sharing)
        e.policies.register("policy", provider_policy, command_id=uuid4())
        e.policies.change(
            "policy", definition_reference(provider_policy), active["revision"], command_id=uuid4()
        )
        e.settings = e.settings.model_copy(
            update={
                "peer_authorities": {
                    **e.settings.peer_authorities,
                    e.settings.instance_id: e.settings.public_origin,
                }
            }
        )
        e.settings = install_handlers(e, e.settings, e.policies)
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        requester_root = fixture.directory / ("requester-checks-" + uuid4().hex)
        requester_catalog = write_requester_catalog(requester_root)
        requester_contracts = requester_root / "contracts.json"
        write_private(requester_contracts, json.dumps({"version": 1, "capabilities": []}))
        for handler in json.loads(requester_catalog.read_text())["handlers"]:
            activate(e.disclosure.policies, "custom_handler", handler["registration"])
        for directory in (requester_root / "artifacts", requester_root / "staging"):
            directory.mkdir(mode=0o700)
        e.root_settings = e.root_settings.model_copy(
            update={
                "worker_catalog": str(requester_catalog),
                "work_contract_profile": str(requester_contracts),
                "artifact_volume": str(requester_root / "artifacts"),
                "worker_staging_root": str(requester_root / "staging"),
                "peer_authorities": {
                    **e.root_settings.peer_authorities,
                    CHECKSUM_AGENT: settings.public_origin,
                },
            }
        )
        fixture.docker("stop", "--time", "1", base.service_container)
        base.service_container = start_service(
            fixture, e.root_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        work = WorkClient(
            settings.public_origin,
            UUID(CHECKSUM_AGENT),
            UUID(fixture.agent_id),
            e.requester,
            tls=fixture.tls,
        )
        disclosure = DisclosureClient(
            settings.public_origin, UUID(CHECKSUM_AGENT), e.requester, tls=fixture.tls
        )
        clients.extend((work, disclosure))
        yield ReferenceEnvironment(
            e,
            settings,
            operator,
            policies,
            network,
            container,
            work,
            disclosure,
            peer_session,
            alternate,
            requester_catalog,
        )
    finally:
        for client in reversed(clients):
            client.close()
        for resource in (operator, network_operator):
            if resource is not None:
                resource.dispose()
        peer_session.close()
        network_session.close()
