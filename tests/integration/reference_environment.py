"""Provision the exact Q7 providers in the existing local compatibility topology.

There are three agent services and three owners on one host. The checksum owner
controls its own management issuer, PostgreSQL cluster, certificate authority and
artifact volume. The requester and the CSV owner share the other issuer and cluster,
with separate database roles and artifact volumes. All agents get their network and
peer tokens from the issuer of the network. This does not qualify separate hosts or
restricted execution. ``test_two_hosts.py`` puts the checksum owner on another host.
Operator SQL below provisions identities; behavior is observed through services.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

from examples.reference_apps.workflow import write_requester_catalog
from mycelial.capabilities import CapabilityDefinition
from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference
from mycelial.services.database import create_pool
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.policy_client import PolicyClient
from mycelial.services.requester import WorkPeer
from mycelial.services.settings import ServiceSettings
from mycelial.services.work_client import WorkClient
from tests.integration.checksum_owner import (
    CHECKSUM_AGENT,
    CHECKSUM_OWNER,
    CHECKSUM_PRINCIPAL,
    SHARING_RULE,
    ChecksumOwner,
    ReferenceFixture,
    activate,
    checksum_contracts,
    export_credentials,
    install_handlers,
)
from tests.integration.test_work_postgres import (
    PEER_SCOPES,
    WorkEnvironment,
    configure_work_configuration_sources,
    register_peer,
    session,
)
from tools.authority_fixture import PEER_AUDIENCE
from tools.identity_fixture import write_private
from tools.network_fixture import AGENT_SCOPES, NETWORK_AUDIENCE
from tools.service_fixture import start_service

__all__ = ["CHECKSUM_AGENT", "ReferenceEnvironment", "ReferenceFixture", "activate"]


class OwnerSteps(Protocol):
    """The steps of the checksum owner, on this host or on a second host."""

    def authority(self) -> str: ...

    def provision(self, bundle: dict[str, Any]) -> dict[str, str]: ...

    def serve(self) -> None: ...


@dataclass
class ReferencePeers:
    """The requester's view: its own services, and two operator-pinned providers."""

    work: WorkEnvironment
    checksum_settings: ServiceSettings
    checksum_work: WorkClient
    checksum_disclosure: DisclosureClient
    checksum_peer: ServiceTokenClient
    requester_catalog: Path

    def peers(self) -> dict[UUID, WorkPeer]:
        """Return only operator-pinned work/disclosure transports."""
        return {
            UUID(self.work.settings.instance_id): WorkPeer(self.work.client, self.work.preflight),
            UUID(CHECKSUM_AGENT): WorkPeer(self.checksum_work, self.checksum_disclosure),
        }


@dataclass
class ReferenceEnvironment(ReferencePeers):
    checksum_owner: ReferenceFixture
    checksum_operator: Engine
    checksum_policy: PolicyClient
    checksum_network: NetworkClient
    checksum_container: str
    alternate_profile: CapabilityDefinition


@pytest.fixture
def reference_environment(work_environment: WorkEnvironment) -> Iterator[ReferenceEnvironment]:
    # This start gives the checksum owner another issuer, database cluster and authority.
    owner = ChecksumOwner.start()
    try:
        with connect_checksum_owner(work_environment, owner) as peers:
            assert owner.operator is not None
            yield ReferenceEnvironment(
                peers.work,
                owner.settings,
                peers.checksum_work,
                peers.checksum_disclosure,
                peers.checksum_peer,
                peers.requester_catalog,
                owner.fixture,
                owner.operator,
                owner.policies,
                owner.network,
                owner.container,
                checksum_contracts()[1],
            )
    finally:
        owner.close()


@contextmanager
def connect_checksum_owner(e: WorkEnvironment, owner: OwnerSteps) -> Iterator[ReferencePeers]:
    """Enroll the agent of the checksum owner, and let the requester use it as a peer."""
    base = e.disclosure.case[0]
    fixture = base.fixture
    network_session, network_subject = session(e.disclosure, NETWORK_AUDIENCE, AGENT_SCOPES)
    peer_session, peer_subject = session(e.disclosure, PEER_AUDIENCE, PEER_SCOPES)
    network_operator = None
    clients: list[Any] = []
    authorities = fixture.directory / ("authorities-" + uuid4().hex + ".crt")
    try:
        authorities.write_text((fixture.directory / "tls.crt").read_text() + owner.authority())
        fixture.tls.load_verify_locations(cafile=authorities)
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
                    owner=UUID(CHECKSUM_OWNER),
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
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:artifact:manage') "
                    "WHERE kind='owner_service' AND enabled"
                )
            )
        requester_subject = fixture.operator_request(
            "GET", "/clients?clientId=" + e.requester.client_id
        )[0]["id"]
        requester_subject = fixture.operator_request(
            "GET", f"/clients/{requester_subject}/service-account-user"
        )["id"]
        for engine in (base.operator, e.operator):
            register_peer(
                engine,
                e.disclosure,
                CHECKSUM_PRINCIPAL,
                CHECKSUM_AGENT,
                CHECKSUM_OWNER,
                peer_session,
                peer_subject,
            )
        shared = e.settings.trusts[0].model_copy(update={"audiences": [PEER_AUDIENCE]})
        origins = owner.provision(
            {
                "networkId": e.settings.network_id,
                "networkOrigin": base.network_settings.public_origin,
                "issuer": fixture.issuer,
                "authority": (fixture.directory / "tls.crt").read_text(),
                "peerTrust": shared.model_dump(mode="json", exclude={"ca_file"}),
                "requesterAgent": fixture.agent_id,
                "requesterOrigin": e.root_settings.public_origin,
                "credentials": {
                    "network": export_credentials(network_session),
                    "peer": export_credentials(peer_session),
                },
                "peers": [
                    {
                        "principal": CHECKSUM_PRINCIPAL,
                        "agent": CHECKSUM_AGENT,
                        "owner": CHECKSUM_OWNER,
                        "client": peer_session.client_id,
                        "subject": peer_subject,
                    },
                    {
                        "principal": fixture.agent_principal_id,
                        "agent": fixture.agent_id,
                        "owner": fixture.owner_id,
                        "client": e.requester.client_id,
                        "subject": requester_subject,
                    },
                ],
                "limits": [
                    e.policies.read(item["definitionRef"])["body"]
                    for item in e.policies.activations()["items"]
                    if item["kind"] == "limits" and item["state"] == "active"
                ],
            }
        )
        # The requester and the network know only the public addresses of this agent.
        settings = e.settings.model_copy(
            update={
                "instance_id": CHECKSUM_AGENT,
                "owner_id": CHECKSUM_OWNER,
                "public_origin": origins["public"],
                "control_origin": origins["control"],
            }
        )
        configure_work_configuration_sources(
            e.disclosure,
            e.root_settings,
            settings,
            None,
            ca_file=str(authorities),
        )
        owner.serve()
        active = next(
            item
            for item in e.policies.activations()["items"]
            if item["kind"] == "policy" and item["state"] == "active"
        )
        provider_policy = e.policies.read(active["definitionRef"])["body"]
        provider_policy["name"] = "reference-provider-sharing-" + uuid4().hex
        provider_policy["rules"].append(SHARING_RULE)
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
        e.settings = install_handlers(fixture.directory, e.settings, e.policies)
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
                "peer_ca_file": str(authorities),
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
        yield ReferencePeers(e, settings, work, disclosure, peer_session, requester_catalog)
    finally:
        for client in reversed(clients):
            client.close()
        if network_operator is not None:
            network_operator.dispose()
        peer_session.close()
        network_session.close()
