"""Start the agents, the network service and two issuers for the load test.

Two owners share one host. Each owner has its own issuer, PostgreSQL cluster and
certificate authority. Each agent has its own database, database role, credentials and
service container. The issuer of the first owner is also the issuer of the network.
Operator SQL provisions the identities. All measured work uses the running services.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar
from uuid import UUID, uuid4

import rfc8785
from joserfc.jwk import ECKey
from sqlalchemy import Engine, text

from examples.reference_apps.catalog import TRUSTED_LAUNCH_PROFILE
from mycelial.capabilities import CapabilityDefinition
from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.network_client import NetworkClient
from mycelial.services.operator import register_event_source, register_membership_receiver
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault, ServiceSettings, TrustSettings
from tests.integration.checksum_owner import SHARING_RULE, activate
from tests.integration.test_work_postgres import (
    PEER_SCOPES,
    configuration_publication_rule,
    configure_work_configuration_source,
    realm_session,
    register_agent_principal,
    timestamp,
    write_agent_profile,
)
from tools.authority_fixture import (
    PEER_AUDIENCE,
    PUBLISHER_CLIENT,
    PUBLISHER_SUBJECT,
    AuthorityFixture,
)
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import pinned_image, write_private
from tools.load_profile import EVENT_BYTES, INPUT_BYTES, OUTPUT_BYTES, PLAN_GRAPH, LoadProfile
from tools.network_fixture import AGENT_SCOPES, NETWORK_AUDIENCE, NETWORK_ID, NETWORK_SERVICE_ID
from tools.service_fixture import start_service

EVENT_SOURCE = "load-observer"
EVENT_TYPE = {"name": "observed", "version": "1"}
# A source permits only fixed signals. Each one makes an event of almost 4 KiB.
EVENT_SIGNALS = [{"signal": name, "note": name[0] * (EVENT_BYTES - 512)} for name in ("up", "down")]
CAPABILITY = "load.work"
OWNER_SCOPES = (
    "owner:records:read",
    "owner:policy:manage",
    "owner:goal:manage",
    "owner:task:manage",
    "owner:artifact:manage",
)
EVENT_SCOPES = ("owner:records:read", "owner:event:publish")
# The output depends only on the input. Thus the requester knows the correct result.
WORK_HANDLER = f"""
import hashlib
import time
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
time.sleep(%(seconds)s)
digest = hashlib.sha256(channel.input["message"].encode()).hexdigest()
channel.result({{"digest": digest, "text": (digest * 64)[:{OUTPUT_BYTES - 256}]}})
"""
GOAL_CHECK = """
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
facts = channel.input
done = isinstance(facts, dict) and facts.get("done") is True
channel.result({"outcome": "matched" if done else "not_matched", "reasonCode": "load_check"})
"""


def expected_output(message: str) -> dict[str, str]:
    """Return the one correct output of the work handler."""
    digest = hashlib.sha256(message.encode()).hexdigest()
    return {"digest": digest, "text": (digest * 64)[: OUTPUT_BYTES - 256]}


@dataclass
class LoadFixture(AuthorityFixture):
    """Give the shared database and issuer the recorded size of the profile."""

    profile: ClassVar[LoadProfile]

    @classmethod
    def sized(cls, profile: LoadProfile) -> LoadFixture:
        """Start one owner's issuer and database cluster."""
        # Both owners of a test have the same size.
        cls.profile, cls.issuer_memory = profile, profile.issuer_memory
        fixture = cls.start()
        assert isinstance(fixture, LoadFixture)
        return fixture

    def _run_database(self, name: str) -> None:
        profile = self.profile
        write_private(
            self.directory / "postgres.env",
            f"POSTGRES_USER=fixture_admin\nPOSTGRES_PASSWORD={self.database_password}\n",
        )
        self.docker(
            "run",
            "--detach",
            "--name",
            name,
            "--publish",
            f"127.0.0.1:{self.database_port}:5432",
            "--memory",
            profile.database_memory,
            "--cpus",
            profile.database_cpus,
            "--pids-limit",
            str(profile.database_connections + 64),
            "--shm-size",
            "256m",
            "--env-file",
            str(self.directory / "postgres.env"),
            pinned_image("postgres:17.12-bookworm"),
            "-c",
            f"max_connections={profile.database_connections}",
            "-c",
            f"shared_buffers={profile.database_buffers}",
        )


@dataclass
class Owner:
    """One owner: its own issuer, database cluster, management and event publisher."""

    index: int
    fixture: LoadFixture
    manager: ServiceTokenClient
    manager_subject: str
    publisher: ServiceTokenClient
    publisher_subject: str
    identifier: str = field(default_factory=lambda: str(uuid4()))
    manager_principal: UUID = field(default_factory=uuid4)
    publisher_principal: UUID = field(default_factory=uuid4)


@dataclass
class LoadAgent:
    """One registered agent with its private database and two network identities."""

    name: str
    owner: Owner
    provider: bool
    finite: bool
    network_session: ServiceTokenClient
    network_subject: str
    peer_session: ServiceTokenClient
    peer_subject: str
    settings: ServiceSettings
    operator: Engine
    identifier: str
    principal: str = field(default_factory=lambda: str(uuid4()))
    container: str = ""
    contract: CapabilityDefinition | None = None
    definitions: dict[str, Any] = field(default_factory=dict)

    @property
    def peer_values(self) -> dict[str, str]:
        """Return the public identity that another owner registers."""
        return {
            "principal": self.principal,
            "agent": self.identifier,
            "owner": self.owner.identifier,
            "client": self.peer_session.client_id,
            "subject": self.peer_subject,
        }


def parallel[T](call: Callable[[T], None], items: Iterable[T], workers: int = 4) -> None:
    """Do one setup step for many agents, and show the first failure."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for result in [pool.submit(call, item) for item in items]:
            result.result()


def patient[T](call: Callable[[], T], attempts: int = 10) -> T:
    """Repeat a setup command that a busy service refuses. The command IDs stay the same."""
    import time

    for attempt in range(attempts):
        try:
            return call()
        except ServiceFault as error:
            transient = {"rate_limited", "temporarily_unavailable", "forbidden"}
            if error.code not in transient or attempt == attempts - 1:
                raise
            time.sleep(0.5)
    raise AssertionError("unreachable")


class LoadTopology:
    """Own every container, database and credential of one load test."""

    def __init__(self, profile: LoadProfile, image: str) -> None:
        """Keep only the plan. ``start`` creates the services."""
        self.profile, self.image = profile, image
        self.owners: list[Owner] = []
        self.agents: list[LoadAgent] = []
        self.network_settings: ServiceSettings | None = None
        self.network_operator: Engine | None = None
        self.network_container = ""
        self.closers: list[Callable[[], None]] = []

    @property
    def providers(self) -> list[LoadAgent]:
        """Return the agents that do the work."""
        return [agent for agent in self.agents if agent.provider]

    @property
    def monitors(self) -> list[LoadAgent]:
        """Return the agents that each keep one standing goal."""
        return [agent for agent in self.agents if not agent.provider]

    def start(self) -> None:
        """Create the two owners, then the network, then all agents."""
        for index in range(2):
            fixture = LoadFixture.sized(self.profile)
            self.closers.append(fixture.close)
            manager, subject = realm_session(fixture, HUMAN_AUDIENCE, OWNER_SCOPES)
            publisher, publisher_subject = realm_session(fixture, HUMAN_AUDIENCE, EVENT_SCOPES)
            self.closers += [manager.close, publisher.close]
            self.owners.append(
                Owner(index, fixture, manager, subject, publisher, publisher_subject)
            )
        network = self.owners[0].fixture
        # One file with both public certificate authorities, for the peer connections.
        self.authorities = network.directory / "authorities.crt"
        self.authorities.write_text(
            "".join((owner.fixture.directory / "tls.crt").read_text() for owner in self.owners)
        )
        for owner in self.owners:
            owner.fixture.tls.load_verify_locations(cafile=self.authorities)
        network_settings = network.provision_network()
        self.network_operator = create_pool(
            network.operator_settings().model_copy(update={"name": network_settings.database.name}),
            1,
            control=False,
        )
        self.closers.append(self.network_operator.dispose)
        print("load: issuers, databases and network database are ready", flush=True)
        self._create_agents()
        self._connect_peers()
        self._start_network(network_settings)
        self._enroll()
        parallel(self._serve, self.agents)
        print("load: all agent services are ready", flush=True)
        parallel(self._configure_provider, self.providers)
        parallel(self._configure_monitor, self.monitors)
        print("load: all agents are approved and configured", flush=True)

    def _create_agents(self) -> None:
        profile = self.profile
        plan = [
            (provider, index % 2, not provider and index < profile.finite_goals)
            for provider, count in ((True, profile.providers), (False, profile.monitors))
            for index in range(count)
        ]
        # The issuer and the operator tools make one agent at a time.
        for index, (provider, side, finite) in enumerate(plan):
            self.agents.append(self._create_agent(index, self.owners[side], provider, finite))
        print(f"load: {len(self.agents)} agent databases are ready", flush=True)

    def _create_agent(self, index: int, owner: Owner, provider: bool, finite: bool) -> LoadAgent:
        network = self.owners[0].fixture
        identifier = str(uuid4())
        network_session, network_subject = realm_session(network, NETWORK_AUDIENCE, AGENT_SCOPES)
        peer_session, peer_subject = realm_session(network, PEER_AUDIENCE, PEER_SCOPES)
        self.closers += [network_session.close, peer_session.close]
        settings, migrator = owner.fixture.provision(
            f"load_{index}_{uuid4().hex[:6]}",
            owner=UUID(owner.identifier).int,
            agent=UUID(identifier).int,
            network=UUID(NETWORK_ID).int,
        )
        trust = settings.trusts[0]
        if owner.index == 0:
            trusts = [
                trust.model_copy(
                    update={
                        "audiences": [HUMAN_AUDIENCE, PEER_AUDIENCE],
                        "peer_audience": PEER_AUDIENCE,
                    }
                )
            ]
        else:
            # The network issuer signs only peer tokens for this owner.
            trusts = [
                TrustSettings(
                    issuer=network.issuer,
                    jwks_uri=f"{network.issuer}/protocol/openid-connect/certs",
                    audiences=[PEER_AUDIENCE],
                    peer_audience=PEER_AUDIENCE,
                    ca_file=str(network.directory / "tls.crt"),
                ),
                trust,
            ]
        operator = create_pool(migrator, 1, control=False)
        self.closers.append(operator.dispose)
        agent = LoadAgent(
            f"{'provider' if provider else 'monitor'}-{index}",
            owner,
            provider,
            finite,
            network_session,
            network_subject,
            peer_session,
            peer_subject,
            settings.model_copy(update={"trusts": trusts}),
            operator,
            identifier,
        )
        self._register_owner(agent)
        return agent

    def _register_owner(self, agent: LoadAgent) -> None:
        owner = agent.owner
        with agent.operator.begin() as connection:
            connection.execute(
                text("DELETE FROM control.principals WHERE kind IN ('owner_human','owner_service')")
            )
            for principal, session, subject, scopes in (
                (owner.manager_principal, owner.manager, owner.manager_subject, OWNER_SCOPES),
                (
                    owner.publisher_principal,
                    owner.publisher,
                    owner.publisher_subject,
                    EVENT_SCOPES,
                ),
            ):
                connection.execute(
                    text(
                        "INSERT INTO control.principals(principal_id,issuer,subject,client_id,"
                        "kind,scopes,enabled,owner_id,agent_id,network_id) VALUES (:id,:issuer,"
                        ":subject,:client,'owner_service',:scopes,true,:owner,:agent,:network)"
                    ),
                    {
                        "id": principal,
                        "issuer": owner.fixture.issuer,
                        "subject": subject,
                        "client": session.client_id,
                        "scopes": list(scopes),
                        "owner": UUID(owner.identifier),
                        "agent": UUID(agent.identifier),
                        "network": UUID(NETWORK_ID),
                    },
                )

    def _connect_peers(self) -> None:
        """Let each requester and each provider know the other, and no other agent."""
        issuer = self.owners[0].fixture.issuer
        requesters = [agent for agent in self.monitors if agent.finite]
        for agent in self.agents:
            others = requesters if agent.provider else self.providers if agent.finite else []
            for peer in (agent, *others):
                register_agent_principal(
                    agent.operator, issuer=issuer, network=NETWORK_ID, **peer.peer_values
                )
            agent.settings = agent.settings.model_copy(
                update={
                    "network_issuer": issuer,
                    "network_ca_file": str(self.owners[0].fixture.directory / "tls.crt"),
                    "network_agent_profile": self._profile(agent, agent.network_session),
                    "peer_issuer": issuer,
                    "peer_ca_file": str(self.authorities),
                    "peer_agent_profile": self._profile(agent, agent.peer_session),
                    "peer_authorities": {
                        peer.identifier: peer.settings.public_origin for peer in (agent, *others)
                    },
                }
            )
            if agent.provider:
                agent.settings = agent.settings.model_copy(update=self._install_work(agent))

    @staticmethod
    def _profile(agent: LoadAgent, session: ServiceTokenClient) -> str:
        return write_agent_profile(
            agent.owner.fixture.directory, NETWORK_ID, agent.identifier, agent.principal, session
        )

    def _install_work(self, agent: LoadAgent) -> dict[str, str]:
        """Install the contract and the handler of one provider."""
        body: dict[str, Any] = {
            "providerAgentId": agent.identifier,
            "name": CAPABILITY,
            "version": "1",
            "description": "Synthetic work with a fixed time",
            "lastUpdatedAt": "2026-12-30T00:00:00Z",
            "decisionMetadataSchema": {"type": "object", "additionalProperties": False},
            "inputSchema": {
                "type": "object",
                "properties": {"message": {"type": "string", "maxLength": INPUT_BYTES}},
                "required": ["message"],
                "additionalProperties": False,
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "digest": {"type": "string", "maxLength": 64},
                    "text": {"type": "string", "maxLength": OUTPUT_BYTES},
                },
                "required": ["digest", "text"],
                "additionalProperties": False,
            },
            "supportedConstraints": {"type": "object", "additionalProperties": False},
            "retrySafety": {"mode": "repeat_safe"},
        }
        agent.contract = CapabilityDefinition.from_body(rfc8785.dumps(body))
        publication = agent.contract.publication()
        root = agent.owner.fixture.directory / f"work-{agent.name}"
        root.mkdir(mode=0o700)
        contracts = root / "contracts.json"
        write_private(
            contracts,
            json.dumps(
                {
                    "version": 1,
                    "capabilities": [
                        {
                            "publication": publication,
                            "availability": "available",
                            "suspended": False,
                        }
                    ],
                }
            ),
        )
        script = WORK_HANDLER % {"seconds": self.profile.handler_milliseconds / 1000}
        catalog, registration = install_handler(
            root,
            "work",
            script,
            role="capability",
            schemas=(body["inputSchema"], body["outputSchema"]),
            capability=dict(publication["contractRef"]),
        )
        agent.definitions["handler"] = registration
        for name in ("artifacts", "staging"):
            (root / name).mkdir(mode=0o700)
        return {
            "work_contract_profile": str(contracts),
            "worker_catalog": catalog,
            "artifact_volume": str(root / "artifacts"),
            "worker_staging_root": str(root / "staging"),
        }

    def _start_network(self, settings: ServiceSettings) -> None:
        """Register all agents, and give the network its key for the owners' agents."""
        from mycelial.services.operator import configure_retention

        fixture = self.owners[0].fixture
        assert self.network_operator is not None
        for agent in self.agents:
            configure_work_configuration_source(
                agent.operator, agent.settings, agent.principal, fixture.issuer
            )
        assertion, proof, profile = (
            fixture.directory / f"load-publisher-{name}.json"
            for name in ("key", "proof", "profile")
        )
        write_private(assertion, json.dumps(fixture.publisher_key.as_dict(private=True)))
        write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
        write_private(
            profile,
            json.dumps(
                {
                    "version": 1,
                    "networkId": NETWORK_ID,
                    "principalId": NETWORK_SERVICE_ID,
                    "issuer": fixture.issuer,
                    "clientId": PUBLISHER_CLIENT,
                    "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                    "assertionKeyFile": str(assertion),
                    "proofKeyFile": str(proof),
                    "caFile": str(self.authorities),
                }
            ),
        )
        settings = settings.model_copy(
            update={
                "membership_publisher_profile": str(profile),
                "configuration_retention_seconds": 3600,
            }
        )
        with self.network_operator.begin() as connection:
            configure_retention(connection, settings)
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
            for agent in self.agents:
                connection.execute(
                    text(
                        "INSERT INTO control.principals(principal_id,issuer,subject,client_id,"
                        "kind,scopes,enabled,owner_id,agent_id,network_id) VALUES (:id,:issuer,"
                        ":subject,:client,'agent',:scopes,true,:owner,:agent,:network)"
                    ),
                    {
                        "id": UUID(agent.principal),
                        "issuer": fixture.issuer,
                        "subject": agent.network_subject,
                        "client": agent.network_session.client_id,
                        "scopes": list(AGENT_SCOPES),
                        "owner": UUID(agent.owner.identifier),
                        "agent": UUID(agent.identifier),
                        "network": UUID(NETWORK_ID),
                    },
                )
        for agent in self.agents:
            agent.settings = agent.settings.model_copy(
                update={"network_origin": settings.public_origin}
            )
        self.network_settings = settings
        self.network_container = fixture.run_network(settings, self.image)

    def network_client(self, agent: LoadAgent) -> NetworkClient:
        """Return a new client with the network identity of one agent."""
        assert self.network_settings is not None
        return NetworkClient(
            self.network_settings.public_origin,
            UUID(NETWORK_ID),
            agent.network_session,
            tls=self.owners[0].fixture.tls,
        )

    def _enroll(self) -> None:
        """Each agent asks to join. The network administrator approves each one."""
        fixture = self.owners[0].fixture
        assert self.network_settings is not None and self.network_operator is not None
        for agent in self.agents:
            client = self.network_client(agent)
            try:
                command = uuid4()
                patient(
                    lambda client=client, agent=agent, command=command: client.enroll(  # type: ignore[misc]
                        UUID(agent.identifier),
                        UUID(agent.principal),
                        agent.settings.public_origin,
                        command_id=command,
                    )
                )
            finally:
                client.close()
        with fixture.admin_login() as login:
            administrator = NetworkClient(
                self.network_settings.control_origin, UUID(NETWORK_ID), login, tls=fixture.tls
            )
            try:
                for agent in self.agents:
                    command = uuid4()
                    patient(
                        lambda agent=agent, command=command: administrator.approve(  # type: ignore[misc]
                            UUID(agent.identifier), 1, "load", command_id=command
                        )
                    )
            finally:
                administrator.close()
        print(f"load: {len(self.agents)} agents are approved", flush=True)

    def _serve(self, agent: LoadAgent) -> None:
        agent.container = start_service(agent.owner.fixture, agent.settings, self.image)
        assert self.network_operator is not None
        register_membership_receiver(
            self.network_operator, UUID(agent.identifier), agent.settings.control_origin
        )

    def _policies(self, agent: LoadAgent) -> PolicyClient:
        return PolicyClient(
            agent.settings.control_origin,
            UUID(agent.identifier),
            agent.owner.manager,
            tls=agent.owner.fixture.tls,
        )

    def _set_rules(self, agent: LoadAgent, client: PolicyClient, operation: str) -> None:
        """Activate the limits of the profile and one small policy."""
        activate(client, "limits", self.profile.limits())
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=agent.owner.identifier,
            agentId=agent.identifier,
            name="load-policy",
            allowInlineInput=True,
        )
        policy["rules"] = [
            {
                "ruleId": "load-work",
                "operations": [operation],
                "when": {
                    "fact": "/contract/name",
                    "op": "eq",
                    "valueType": "string",
                    "value": CAPABILITY,
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            },
            SHARING_RULE,
            configuration_publication_rule(NETWORK_ID),
        ]
        activate(client, "policy", policy)

    def _configure_provider(self, agent: LoadAgent) -> None:
        """Set the owner's rules, then publish the contract and the address."""
        contract = agent.contract
        assert contract is not None
        policies, network = self._policies(agent), self.network_client(agent)
        try:
            self._set_rules(agent, policies, "work.accept")
            activate(policies, "custom_handler", agent.definitions["handler"])
            publication = contract.publication()
            policies.register("capability", dict(publication["body"]), command_id=uuid4())
            command = uuid4()
            patient(lambda: network.publish_capability(contract, command_id=command))
            identifier = UUID(agent.identifier)
            entry = patient(
                lambda: network.directory(filters=DirectoryFilters(agent_id=identifier))
            )["entries"][0]
            address = uuid4()
            reported = timestamp(datetime.now(UTC))
            patient(
                lambda: network.publish_endpoint(
                    identifier,
                    agent.settings.public_origin,
                    [publication["contractRef"]],
                    entry["revision"],
                    reported_at=reported,
                    command_id=address,
                )
            )
        finally:
            network.close()
            policies.close()

    def _configure_monitor(self, agent: LoadAgent) -> None:
        """Install the goal check, the goal types and the plan of eight steps."""
        policies = self._policies(agent)
        root = agent.owner.fixture.directory / f"goals-{agent.name}"
        root.mkdir(mode=0o700)
        try:
            self._set_rules(agent, policies, "work.request")
            catalog, registration = install_handler(
                root, "goal-check", GOAL_CHECK, role="goal_check"
            )
            activate(policies, "custom_handler", registration)
            agent.definitions["catalog"] = catalog
            for kind in ("standing", "finite") if agent.finite else ("standing",):
                goal = {
                    "definitionRef": {"name": "load-" + kind, "version": "1", "sha256": "0" * 64},
                    "kind": kind,
                    "inputSchema": {"type": "object"},
                    "satisfactionCheckRefs": [registration["handlerRef"]],
                }
                goal["definitionRef"] = definition_reference(goal)
                activate(policies, "goal_type", goal)
                agent.definitions[kind] = goal["definitionRef"]
            if agent.finite:
                activate(policies, "planning_method", self._plan(agent))
        finally:
            policies.close()
        # One process checks one schema at a time, so a second check can be refused.
        patient(
            lambda: register_event_source(
                agent.operator,
                agent.owner.publisher_principal,
                EVENT_SOURCE,
                EVENT_TYPE["name"],
                EVENT_TYPE["version"],
                {"enum": EVENT_SIGNALS},
            )
        )

    def _plan(self, agent: LoadAgent) -> dict[str, Any]:
        """Give each step one exact provider, so that all providers get the same work."""
        providers = self.providers
        first = [each for each in self.monitors if each.finite].index(agent)
        steps = []
        for index, (name, dependencies) in enumerate(PLAN_GRAPH.items()):
            provider = providers[(first * len(PLAN_GRAPH) + index) % len(providers)]
            assert provider.contract is not None
            steps.append(
                {
                    "stepId": name,
                    "kind": "capability",
                    "capabilityName": CAPABILITY,
                    "selectedContractRef": provider.contract.publication()["contractRef"],
                    "dependencies": [
                        {"stepId": other, "validationRequirement": "application"}
                        for other in dependencies
                    ],
                    "inputBindings": [
                        {"targetPointer": "", "source": {"kind": "goal_input", "pointer": ""}}
                    ],
                }
            )
        method: dict[str, Any] = {
            "definitionRef": {"name": "load-plan", "version": "1", "sha256": "0" * 64},
            "goalTypeRef": agent.definitions["finite"],
            "conditionRefs": [],
            "preference": 0,
            "steps": steps,
        }
        method["definitionRef"] = definition_reference(method)
        return method

    def close(self) -> None:
        """Remove everything that this test started. Continue after a failure."""
        failures = []
        for closer in reversed(self.closers):
            try:
                closer()
            except Exception as error:
                failures.append(type(error).__name__)
        self.closers.clear()
        if failures:
            raise RuntimeError("load_cleanup_failed: " + ",".join(failures))


def install_handler(
    root: Path,
    name: str,
    content: str,
    *,
    role: str,
    schemas: tuple[Any, Any] = ({"type": "object"}, {"type": "object"}),
    capability: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Write one private handler script and its catalog. Return the path and registration."""
    script = root / f"{name}.py"
    write_private(script, content)
    registration: dict[str, Any] = {
        "handlerRef": {"name": f"load-{name}", "version": "1", "sha256": "0" * 64},
        "role": role,
        "imageDigest": "sha256:" + hashlib.sha256(content.encode()).hexdigest(),
        "launchProfileRef": dict(TRUSTED_LAUNCH_PROFILE),
        "entrypointAlias": "main",
        "inputSchema": schemas[0],
        "outputSchema": schemas[1],
        **({"capabilityRef": capability} if capability else {}),
    }
    registration["handlerRef"] = definition_reference(registration)
    catalog = root / f"{name}-catalog.json"
    write_private(
        catalog,
        json.dumps(
            {
                "version": 1,
                "handlers": [{"registration": registration, "script": str(script), "adapters": []}],
            }
        ),
    )
    return str(catalog), registration
