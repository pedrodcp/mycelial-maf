"""Run everything that the checksum owner controls, on this host or on a second host.

The owner has its own management issuer, PostgreSQL cluster, certificate authority and
artifact volume. It gets from the network only public addresses, one certificate
authority and the credentials of its own agent.

``python -m tests.integration.checksum_owner`` serves one test over standard input and
output, one JSON document per line. An operator starts it through an authenticated
channel such as SSH. It opens no control port. It ends when its input closes.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import Engine, text

from examples.reference_apps.catalog import write_catalog
from examples.reference_apps.contracts import load_reference_contracts
from mycelial.capabilities import CapabilityDefinition
from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.network_client import NetworkClient
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceSettings, TrustSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_work_postgres import (
    configuration_publication_rule,
    configure_work_configuration_source,
    realm_session,
    register_agent_principal,
    timestamp,
    write_agent_profile,
)
from tools.authority_fixture import AuthorityFixture
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import ROOT, write_private
from tools.service_fixture import start_service

CHECKSUM_AGENT = "00000000-0000-4000-8000-000000000502"
CHECKSUM_PRINCIPAL = "00000000-0000-4000-8000-000000000314"
CHECKSUM_OWNER = "00000000-0000-4000-8000-000000000704"
OWNER_SCOPES = (
    "owner:records:read",
    "owner:policy:manage",
    "owner:approval:manage",
    "owner:task:manage",
    "owner:artifact:manage",
)
SHARING_RULE = {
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
    directory: Path, settings: ServiceSettings, policies: PolicyClient
) -> ServiceSettings:
    """Use the shipped provider catalog unchanged, selecting this provider's entry."""
    root = directory / ("reference-" + uuid4().hex)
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


def checksum_contracts() -> tuple[CapabilityDefinition, CapabilityDefinition]:
    """Return the two contracts of this owner: checksum, and another CSV profile."""
    publications = load_reference_contracts()
    alternate: dict[str, Any] = dict(publications["profile.csv"]["body"])
    alternate["providerAgentId"] = CHECKSUM_AGENT
    return (
        CapabilityDefinition.from_publication(json.dumps(publications["checksum.bytes"]).encode()),
        CapabilityDefinition.from_body(rfc8785.dumps(alternate)),
    )


def export_credentials(client: ServiceTokenClient) -> dict[str, Any]:
    """Hand the credentials of this owner's agent to the owner that controls it."""
    return {
        "client": client.client_id,
        "endpoint": client.endpoint,
        "assertion": client.assertion_key.as_dict(private=True),
        "proof": client.proof_key.as_dict(private=True),
    }


@dataclass
class ChecksumOwner:
    """Provision one independent owner in three steps around the work of the network."""

    fixture: ReferenceFixture
    manager: ServiceTokenClient
    manager_subject: str
    clients: list[Any] = field(default_factory=list)
    # Set by provision.
    bundle: dict[str, Any] = field(init=False, repr=False)
    settings: ServiceSettings = field(init=False)
    operator: Engine | None = None
    policies: PolicyClient = field(init=False)
    network: NetworkClient = field(init=False)
    container: str = field(init=False)

    @classmethod
    def start(cls) -> ChecksumOwner:
        """Start another issuer, database cluster and certificate authority."""
        fixture = ReferenceFixture.start()
        assert isinstance(fixture, ReferenceFixture)
        try:
            manager, subject = realm_session(fixture, HUMAN_AUDIENCE, OWNER_SCOPES)
        except BaseException:
            fixture.close()
            raise
        return cls(fixture, manager, subject)

    def authority(self) -> str:
        """Return the public certificate authority of this owner."""
        return (self.fixture.directory / "tls.crt").read_text()

    def provision(self, bundle: dict[str, Any]) -> dict[str, str]:
        """Create the agent database and return the two addresses of the agent."""
        self.bundle = bundle
        fixture, network = self.fixture, bundle["networkId"]
        settings, migrator = fixture.provision(
            "reference_checksum_" + uuid4().hex[:8],
            owner=UUID(CHECKSUM_OWNER).int,
            agent=UUID(CHECKSUM_AGENT).int,
            network=UUID(network).int,
        )
        suffix = uuid4().hex
        network_ca = fixture.directory / f"network-{suffix}.crt"
        authorities = fixture.directory / f"authorities-{suffix}.crt"
        network_ca.write_text(bundle["authority"])
        authorities.write_text(bundle["authority"] + self.authority())
        fixture.tls.load_verify_locations(cafile=network_ca)
        # The issuer of the network signs peer tokens only. It can't sign a token for
        # the private management of this owner.
        shared = TrustSettings.model_validate({**bundle["peerTrust"], "ca_file": str(network_ca)})
        self.operator = create_pool(migrator, 1, control=False)
        with self.operator.begin() as connection:
            connection.execute(
                text("DELETE FROM control.principals WHERE kind IN ('owner_human','owner_service')")
            )
            connection.execute(
                text(
                    "INSERT INTO control.principals VALUES "
                    "(:id,:issuer,:subject,:client,'owner_service',:scopes,true,:owner,:agent,:network)"
                ),
                dict(
                    id=uuid4(),
                    issuer=fixture.issuer,
                    subject=self.manager_subject,
                    client=self.manager.client_id,
                    scopes=list(OWNER_SCOPES),
                    owner=UUID(CHECKSUM_OWNER),
                    agent=UUID(CHECKSUM_AGENT),
                    network=UUID(network),
                ),
            )
        for peer in bundle["peers"]:
            register_agent_principal(
                self.operator, issuer=bundle["issuer"], network=network, **peer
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
                        for contract in checksum_contracts()
                    ],
                }
            ),
        )
        sessions = {
            name: ServiceTokenClient(
                value["client"],
                value["endpoint"],
                RSAKey.import_key(value["assertion"]),
                ECKey.import_key(value["proof"]),
                tls=fixture.tls,
            )
            for name, value in bundle["credentials"].items()
        }
        self.clients.extend(sessions.values())
        profiles = {
            name: write_agent_profile(
                fixture.directory, network, CHECKSUM_AGENT, CHECKSUM_PRINCIPAL, session
            )
            for name, session in sessions.items()
        }
        self.network = NetworkClient(
            bundle["networkOrigin"], UUID(network), sessions["network"], tls=fixture.tls
        )
        self.clients.append(self.network)
        self.settings = settings.model_copy(
            update={
                "trusts": [shared, *settings.trusts],
                "network_origin": bundle["networkOrigin"],
                "network_issuer": bundle["issuer"],
                "network_ca_file": str(network_ca),
                "network_agent_profile": profiles["network"],
                "peer_agent_profile": profiles["peer"],
                "peer_issuer": bundle["issuer"],
                "peer_ca_file": str(authorities),
                "peer_authorities": {
                    bundle["requesterAgent"]: bundle["requesterOrigin"],
                    CHECKSUM_AGENT: settings.public_origin,
                },
                "work_contract_profile": str(manifest),
            }
        )
        configure_work_configuration_source(
            self.operator, self.settings, CHECKSUM_PRINCIPAL, bundle["issuer"]
        )
        return {
            "public": self.settings.public_origin,
            "control": self.settings.control_origin,
        }

    def serve(self) -> None:
        """Start the agent, set the owner's rules, and publish the two contracts."""
        fixture, image = self.fixture, os.environ["MYCELIAL_SERVICE_IMAGE"]
        self.container = start_service(fixture, self.settings, image)
        self.policies = PolicyClient(
            self.settings.control_origin, UUID(CHECKSUM_AGENT), self.manager, tls=fixture.tls
        )
        self.clients.append(self.policies)
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=self.settings.owner_id,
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
            configuration_publication_rule(self.settings.network_id),
            SHARING_RULE,
        ]
        activate(self.policies, "policy", policy)
        for limits in self.bundle["limits"]:
            activate(self.policies, "limits", limits)
        contracts = checksum_contracts()
        for contract in contracts:
            self.policies.register(
                "capability", dict(contract.publication()["body"]), command_id=uuid4()
            )
            self.network.publish_capability(contract, command_id=uuid4())
        entry = self.network.directory(filters=DirectoryFilters(agent_id=UUID(CHECKSUM_AGENT)))[
            "entries"
        ][0]
        self.network.publish_endpoint(
            UUID(CHECKSUM_AGENT),
            self.settings.public_origin,
            [contract.publication()["contractRef"] for contract in contracts],
            entry["revision"],
            reported_at=timestamp(datetime.now(UTC)),
            command_id=uuid4(),
        )
        self.settings = install_handlers(fixture.directory, self.settings, self.policies)
        fixture.docker("stop", "--time", "1", self.container)
        self.container = start_service(fixture, self.settings, image)

    def finish(self, task: str) -> dict[str, Any]:
        """Wait for the worker, then send its result to the requester from this host."""
        from tests.integration.reference_flow import ResultRoute, send_result
        from tests.integration.test_artifact_transfer_postgres import wait_result

        assert self.operator is not None
        workers = WorkerClient(
            self.settings.control_origin, UUID(CHECKSUM_AGENT), self.manager, tls=self.fixture.tls
        )
        try:
            finished = wait_result(workers, UUID(task))
            route = ResultRoute(
                self.settings,
                self.operator,
                self.network,
                CHECKSUM_PRINCIPAL,
                self.bundle["issuer"],
                self.bundle["requesterAgent"],
                self.bundle["requesterOrigin"],
                self.fixture.tls,
            )
            manifest = send_result(route, finished, workers)
            return {
                "task": finished,
                "result": json.loads(workers.result(UUID(task))),
                "manifest": manifest,
            }
        finally:
            workers.close()

    def facts(self) -> dict[str, str]:
        """Identify this host and its database cluster, for a comparison only."""
        with self.fixture.connect() as connection:
            row = connection.execute(
                "SELECT system_identifier::text FROM pg_control_system()"
            ).fetchone()
        assert row is not None
        return {**host_facts(), "cluster": str(row[0])}

    def close(self) -> None:
        """Close the clients, then remove what this owner started."""
        for client in reversed(self.clients):
            client.close()
        if self.operator is not None:
            self.operator.dispose()
        self.manager.close()
        self.fixture.close()


def host_facts() -> dict[str, str]:
    """Return the running kernel's own identity, its clock and the tested version.

    Do not print the boot value.
    """
    return {
        "clock": datetime.now(UTC).isoformat(),
        "source": subprocess.run(
            ["git", "rev-parse", "HEAD"],  # noqa: S607 - the operator's own tools
            capture_output=True,
            text=True,
            check=True,
            cwd=ROOT,
        ).stdout.strip(),
        "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "machine": platform.machine(),
        "kernel": platform.release(),
    }


def main() -> None:
    """Answer the requests of one test, then remove this owner."""
    answers = os.fdopen(os.dup(1), "w", encoding="utf-8")
    # Progress lines of the shared test code go to the log, not to the answers.
    os.dup2(2, 1)
    owner: ChecksumOwner | None = None
    try:
        for line in sys.stdin:
            request = json.loads(line)
            name, arguments = request["name"], request["arguments"]
            try:
                if name == "start" and owner is None:
                    owner = ChecksumOwner.start()
                    value: Any = None
                elif owner is not None and name in REMOTE:
                    call: Callable[..., Any] = getattr(owner, name)
                    value = call(*arguments)
                else:
                    raise ValueError("unknown_owner_request")
                answer = {"value": value}
            except Exception as error:
                import traceback

                traceback.print_exc()
                # The cause is in the log of this host. An answer carries no detail.
                answer = {"error": type(error).__name__}
            answers.write(json.dumps(answer) + "\n")
            answers.flush()
    finally:
        if owner is not None:
            owner.close()


REMOTE = frozenset({"authority", "provision", "serve", "finish", "facts"})

if __name__ == "__main__":
    main()
