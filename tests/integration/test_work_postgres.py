"""Qualify asynchronous work through independently owned PostgreSQL/TLS runtimes."""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import Engine, text

from mycelial.capabilities import CapabilityDefinition
from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.approval_client import ApprovalClient
from mycelial.services.database import create_pool
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from mycelial.services.wire import PageRequest
from mycelial.services.work_client import WorkClient
from mycelial.services.worker_client import WorkerClient
from mycelial.work import allocation_binding
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    activate_sharing,
    realm_scope,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import environment as _authority_environment
from tools.authority_fixture import PEER_AUDIENCE, AuthorityFixture
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import (
    IdentityFixture,
    client_config,
    real_services_host,
    write_private,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.restore_snapshot_fixture import SnapshotArchive
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A03", "A36", "A40", "A41", "A42", "A43", "A44", "A49", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_WORK_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real asynchronous work qualification",
    ),
]

PEER_SCOPES = (
    "peer:event:publish",
    "peer:disclosure:request",
    "peer:disclosure:read",
    "peer:disclosure:claim",
    "peer:message:deliver",
    "peer:work:request",
    "peer:task:input",
    "peer:task:read",
    "peer:task:report",
    "peer:task:cancel",
    "peer:budget:allocate",
    "peer:budget:claim",
    "peer:artifact:transfer",
)


def timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def session(
    e: DisclosureEnvironment, audience: str, roles: tuple[str, ...]
) -> tuple[ServiceTokenClient, str]:
    return realm_session(e.case[0].fixture, audience, roles)


def realm_session(
    fixture: IdentityFixture, audience: str, roles: tuple[str, ...]
) -> tuple[ServiceTokenClient, str]:
    """Register one more service client in the realm of this fixture."""
    key = RSAKey.generate_key(2048, parameters={"kid": uuid4().hex})
    name = "work-" + uuid4().hex
    scope_ids = {role: realm_scope(fixture, role) for role in roles}
    configuration = client_config(name, key, framework=True)
    configuration["id"] = str(uuid4())
    defaults = list(roles[:3]) if audience != HUMAN_AUDIENCE else ["owner:records:read"]
    configuration["defaultClientScopes"] = defaults
    for mapper in configuration["protocolMappers"]:
        if mapper["protocolMapper"] == "oidc-audience-mapper":
            mapper["config"]["included.custom.audience"] = audience
    fixture.operator_request("POST", "/clients", configuration)
    for role in roles:
        if role not in defaults:
            fixture.operator_request(
                "PUT", f"/clients/{configuration['id']}/optional-client-scopes/{scope_ids[role]}"
            )
    account = fixture.operator_request(
        "GET", f"/clients/{configuration['id']}/service-account-user"
    )
    return ServiceTokenClient(
        name,
        f"{fixture.issuer}/protocol/openid-connect/token",
        key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    ), str(account["id"])


def profile(
    e: DisclosureEnvironment, agent: str, principal: str, credentials: ServiceTokenClient
) -> str:
    base = e.case[0]
    return write_agent_profile(
        base.fixture.directory, base.agent_settings.network_id, agent, principal, credentials
    )


def write_agent_profile(
    directory: Path, network: str, agent: str, principal: str, credentials: ServiceTokenClient
) -> str:
    """Write one agent profile and its two private keys for a service of this owner."""
    name = uuid4().hex
    assertion, proof, document = (
        directory / f"work-{name}-{suffix}"
        for suffix in ("assertion.json", "proof.json", "profile.json")
    )
    write_private(assertion, json.dumps(credentials.assertion_key.as_dict(private=True)))
    write_private(proof, json.dumps(credentials.proof_key.as_dict(private=True)))
    write_private(
        document,
        json.dumps(
            {
                "version": 1,
                "networkId": network,
                "agentId": agent,
                "principalId": principal,
                "clientId": credentials.client_id,
                "tokenEndpoint": credentials.endpoint,
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
            }
        ),
    )
    return str(document)


def register_peer(
    engine: Engine,
    e: DisclosureEnvironment,
    principal: str,
    agent: str,
    owner: str,
    credentials: ServiceTokenClient,
    subject: str,
) -> None:
    base = e.case[0]
    register_agent_principal(
        engine,
        issuer=base.fixture.issuer,
        network=base.agent_settings.network_id,
        principal=principal,
        agent=agent,
        owner=owner,
        client=credentials.client_id,
        subject=subject,
    )


def register_agent_principal(
    engine: Engine,
    *,
    issuer: str,
    network: str,
    principal: str,
    agent: str,
    owner: str,
    client: str,
    subject: str,
) -> None:
    """Register one agent of the network as a known peer in an owner's database."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,owner_id,agent_id,network_id) "
                "VALUES (:id,:issuer,:subject,:client,'agent',:scopes,true,:owner,:agent,:network) "
                "ON CONFLICT(principal_id) DO UPDATE SET subject=EXCLUDED.subject,"
                "client_id=EXCLUDED.client_id,"
                "scopes=EXCLUDED.scopes,owner_id=EXCLUDED.owner_id,agent_id=EXCLUDED.agent_id,network_id=EXCLUDED.network_id,enabled=true"
            ),
            {
                "id": UUID(principal),
                "issuer": issuer,
                "subject": subject,
                "client": client,
                "scopes": list(PEER_SCOPES),
                "owner": UUID(owner),
                "agent": UUID(agent),
                "network": UUID(network),
            },
        )


def configure_work_configuration_source(
    engine: Engine, source: ServiceSettings, agent_principal: str, issuer: str
) -> None:
    """Let the network service claim the configuration of one owner database."""
    from mycelial.services.operator import configure_retention, register_membership_publisher
    from tools.authority_fixture import PUBLISHER_CLIENT, PUBLISHER_SUBJECT
    from tools.network_fixture import NETWORK_SERVICE_ID

    network = UUID(source.network_id)
    with engine.begin() as connection:
        configure_retention(connection, source)
        principal = (
            connection.execute(
                text("SELECT * FROM control.principals WHERE principal_id=:id"),
                {"id": UUID(NETWORK_SERVICE_ID)},
            )
            .mappings()
            .one_or_none()
        )
        if principal is None:
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,network_id) VALUES (:id,:issuer,:subject,:client,"
                    "'network_service',ARRAY['network:membership:publish',"
                    "'network:configuration:claim'],true,:network)"
                ),
                {
                    "id": UUID(NETWORK_SERVICE_ID),
                    "issuer": issuer,
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                    "network": network,
                },
            )
        else:
            if (
                principal["issuer"] != issuer
                or principal["subject"] != PUBLISHER_SUBJECT
                or principal["client_id"] != PUBLISHER_CLIENT
                or principal["kind"] != "network_service"
                or not principal["enabled"]
                or principal["network_id"] != network
                or principal["owner_id"] is not None
                or principal["agent_id"] is not None
            ):
                raise AssertionError("unexpected_fixture_network_principal")
            if "network:configuration:claim" not in principal["scopes"]:
                connection.execute(
                    text(
                        "UPDATE control.principals SET scopes=array_append(scopes,"
                        "'network:configuration:claim') WHERE principal_id=:id"
                    ),
                    {"id": UUID(NETWORK_SERVICE_ID)},
                )
        anchor = connection.execute(
            text(
                "SELECT principal_id,agent_principal_id FROM control.membership_publishers "
                "WHERE network_id=:network"
            ),
            {"network": network},
        ).one_or_none()
    if anchor is None:
        register_membership_publisher(
            engine, network, UUID(NETWORK_SERVICE_ID), UUID(agent_principal)
        )
    elif anchor.principal_id != UUID(NETWORK_SERVICE_ID) or anchor.agent_principal_id != UUID(
        agent_principal
    ):
        raise AssertionError("unexpected_fixture_membership_publisher")


def configure_work_configuration_sources(
    e: DisclosureEnvironment,
    root: ServiceSettings,
    provider: ServiceSettings,
    operator: Engine | None,
    *,
    provider_principal: str | None = None,
    ca_file: str | None = None,
) -> None:
    """Opt existing owner databases into the real network configuration exchange.

    Owner data and first-collection clocks stay in their existing databases. The
    separately keyed network service receives only its explicit configuration
    claim scope at each source; it never borrows a requesting agent's identity.
    Without ``operator`` the provider's owner configures its own database.
    """
    from mycelial.services.operator import configure_retention, register_membership_receiver
    from tools.authority_fixture import PUBLISHER_CLIENT, PUBLISHER_SUBJECT
    from tools.network_fixture import NETWORK_SERVICE_ID

    base, fixture = e.case[0], e.case[0].fixture
    network = UUID(root.network_id)
    for source, engine, agent_principal in (
        (root, base.operator, fixture.agent_principal_id),
        (provider, operator, provider_principal or fixture.second_principal_id),
    ):
        if engine is not None:
            configure_work_configuration_source(engine, source, agent_principal, fixture.issuer)

    suffix = uuid4().hex
    assertion = fixture.directory / f"work-network-publisher-key-{suffix}.json"
    proof = fixture.directory / f"work-network-publisher-proof-{suffix}.json"
    profile_file = fixture.directory / f"work-network-publisher-profile-{suffix}.json"
    write_private(assertion, json.dumps(fixture.publisher_key.as_dict(private=True)))
    write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    write_private(
        profile_file,
        json.dumps(
            {
                "version": 1,
                "networkId": str(network),
                "principalId": NETWORK_SERVICE_ID,
                "issuer": fixture.issuer,
                "clientId": PUBLISHER_CLIENT,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
                "caFile": ca_file or str(fixture.directory / "tls.crt"),
            }
        ),
    )
    configured = base.network_settings.model_copy(
        update={
            "membership_publisher_profile": str(profile_file),
            "configuration_retention_seconds": 3600,
        }
    )
    network_operator = create_pool(
        fixture.operator_settings().model_copy(update={"name": configured.database.name}),
        1,
        control=False,
    )
    try:
        with network_operator.begin() as connection:
            configure_retention(connection, configured)
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client,"
                    "scopes=CASE WHEN 'network:configuration:claim'=ANY(scopes) THEN scopes "
                    "ELSE array_append(scopes,'network:configuration:claim') END "
                    "WHERE principal_id=:id"
                ),
                {
                    "id": UUID(NETWORK_SERVICE_ID),
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                },
            )
        for source in (root, provider):
            with network_operator.begin() as connection:
                origin = connection.execute(
                    text(
                        "SELECT control_origin FROM control.membership_receivers WHERE agent_id=:id"
                    ),
                    {"id": UUID(source.instance_id)},
                ).scalar_one_or_none()
            if origin is None:
                register_membership_receiver(
                    network_operator, UUID(source.instance_id), source.control_origin
                )
            elif origin != source.control_origin:
                # Each synthetic provider database owns a fresh contract version.
                # Repoint its trusted endpoint without changing any earlier
                # copy, body or first clock; old references are now unavailable.
                with network_operator.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE control.membership_receivers SET control_origin=:origin "
                            "WHERE agent_id=:id"
                        ),
                        {"origin": source.control_origin, "id": UUID(source.instance_id)},
                    )
        fixture.docker("stop", "--time", "1", base.network_container)
        base.network_container = start_service(
            fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        base.network_settings = configured
    finally:
        network_operator.dispose()


def configuration_publication_rule(network_id: str) -> dict[str, Any]:
    """Keep configuration permission explicit and separate from sharing or work rules."""
    return {
        "ruleId": "publish-owner-configuration",
        "operations": ["configuration.publish"],
        "when": {
            "fact": "/recipient/networkId",
            "op": "eq",
            "valueType": "string",
            "value": network_id,
        },
        "effect": "allow",
        "reasonCode": "owner_policy",
    }


@dataclass
class WorkEnvironment:
    disclosure: DisclosureEnvironment
    settings: ServiceSettings
    operator: Engine
    policies: PolicyClient
    approvals: ApprovalClient
    contract: CapabilityDefinition
    network: NetworkClient
    requester: ServiceTokenClient
    provider: ServiceTokenClient
    source: DisclosureClient
    preflight: DisclosureClient
    units: AllocationClient
    client: WorkClient
    container: str
    source_policy: dict[str, Any]
    root_settings: ServiceSettings
    acceptance_seconds: int = 15
    candidate_limit: int = 3
    recovery_journal: RecoveryJournalFixture | None = None
    provider_journal: RecoveryJournalFixture | None = None
    provider_archive: tuple[SnapshotArchive, DatabaseSettings] | None = None


def capture_work_service(
    request: pytest.FixtureRequest,
    fixture: AuthorityFixture,
    settings: ServiceSettings,
    scopes: list[str],
) -> RecoveryJournalFixture:
    """Register one actual service UID and release only its mounted custody after teardown."""
    configuration = getattr(request, "param", None)
    # Every retained record holds an open ``record_removal_planned`` intent until
    # its removal, and each open intent reserves one terminal frame
    # (TERMINAL_RESERVE, about 1.06 MiB). With the ``deletion`` scope registered
    # below, 16 MiB admits only about 14 retained records, which an ordinary
    # approval/acceptance flow exceeds. 64 MiB matches the other multi-scope
    # custody fixtures; it changes no product limit or assertion.
    custody_bytes = (
        configuration.get("custody_bytes", 67108864)
        if isinstance(configuration, dict)
        else 67108864
    )
    journal = RecoveryJournalFixture.start(
        authority_id=settings.instance_id, total_bytes=custody_bytes
    )

    def close_capture() -> None:
        try:
            for container in tuple(fixture.containers):
                mounts = json.loads(
                    fixture.docker("inspect", "--format", "{{json .Mounts}}", container)
                )
                if any(mount.get("Name") == journal.volumes[3] for mount in mounts):
                    fixture.docker("rm", "--force", "--volumes", container)
                    fixture.containers.remove(container)
        finally:
            journal.close()

    request.addfinalizer(close_capture)
    registry = journal.read_registry()
    registry["registryRevision"] = 2
    # Ticket 48: a journal-profile agent captures every inbox receipt, its
    # processing and every outbox enqueue and send as ``delivery`` records whose
    # queue facts also carry ``accounting``. A registry without both scopes
    # refuses those intents, so every captured work service registers them.
    for producer in registry["authorities"][0]["sources"]:
        producer["scopes"] = sorted(set(scopes) | {"accounting", "deletion", "delivery"})
    journal.replace_registry(registry)
    journal.start_custodian()
    return journal


@pytest.fixture
def work_environment(
    disclosure_environment: DisclosureEnvironment, request: pytest.FixtureRequest
) -> Iterator[WorkEnvironment]:
    e = disclosure_environment
    base = e.case[0]
    fixture = base.fixture
    configuration = getattr(request, "param", 15)
    journal = None
    requester, requester_subject = session(e, PEER_AUDIENCE, PEER_SCOPES)
    provider, provider_subject = session(e, PEER_AUDIENCE, PEER_SCOPES)
    owner, owner_subject = session(
        e,
        HUMAN_AUDIENCE,
        ("owner:records:read", "owner:policy:manage", "owner:approval:manage", "owner:task:manage"),
    )
    settings, migrator = fixture.provision(
        "workprovider_" + uuid4().hex[:8],
        owner=UUID(fixture.second_owner_id).int,
        agent=UUID(fixture.second_agent_id).int,
        network=UUID(base.agent_settings.network_id).int,
    )
    settings = settings.model_copy(update={"trusts": base.agent_settings.trusts})
    provider_archive = None
    if isinstance(configuration, dict) and configuration.get("capture_provider_backup"):
        # Capture a real empty control archive before this fixture registers
        # application definitions. It grants no configuration-body copy.
        import secrets

        from mycelial.services.backup_exporter_operator import provision_backup_exporter
        from tools.restore_snapshot_fixture import create_snapshot_archive

        password = fixture.directory / ("provider-exporter-" + uuid4().hex + ".password")
        write_private(password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "provider_exporter_" + uuid4().hex[:8], "password_file": str(password)}
        )
        provision_backup_exporter(
            fixture.operator_settings().model_copy(update={"name": settings.database.name}),
            exporter,
        )
        provider_archive = (
            create_snapshot_archive(
                settings, exporter, fixture.directory / ("archive-" + uuid4().hex)
            ),
            exporter,
        )
    operator = create_pool(migrator, 1, control=False)
    for engine in (base.operator, operator):
        register_peer(
            engine,
            e,
            fixture.agent_principal_id,
            fixture.agent_id,
            fixture.owner_id,
            requester,
            requester_subject,
        )
        register_peer(
            engine,
            e,
            fixture.second_principal_id,
            fixture.second_agent_id,
            fixture.second_owner_id,
            provider,
            provider_subject,
        )
    with operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET enabled=false WHERE "
                "kind IN ('owner_human','owner_service')"
            )
        )
        connection.execute(
            text(
                "INSERT INTO control.principals VALUES (:id,:issuer,:subject,:client,"
                "'owner_service',:scopes,true,:owner,:agent,:network)"
            ),
            {
                "id": uuid4(),
                "issuer": fixture.issuer,
                "subject": owner_subject,
                "client": owner.client_id,
                "scopes": [
                    "owner:records:read",
                    "owner:policy:manage",
                    "owner:approval:manage",
                    "owner:task:manage",
                ],
                "owner": UUID(fixture.second_owner_id),
                "agent": UUID(fixture.second_agent_id),
                "network": UUID(base.agent_settings.network_id),
            },
        )
    case_version = "1-" + uuid4().hex
    contract = CapabilityDefinition.from_body(
        rfc8785.dumps(
            {
                "providerAgentId": fixture.second_agent_id,
                "name": "echo",
                "version": case_version,
                "description": "Synthetic general-purpose echo",
                "lastUpdatedAt": "2026-11-07T00:00:00Z",
                "decisionMetadataSchema": {
                    "type": "object",
                    "properties": {
                        "format": {"const": "json"},
                        "size": {"type": "integer", "minimum": 0},
                    },
                    "required": ["format", "size"],
                    "additionalProperties": False,
                },
                "inputSchema": {
                    "type": "object",
                    "properties": {"message": {"type": "string", "maxLength": 128}},
                    "required": ["message"],
                    "additionalProperties": False,
                },
                "outputSchema": {"type": "object"},
                "supportedConstraints": {"type": "object", "additionalProperties": False},
                "retrySafety": {"mode": "repeat_safe"},
            }
        )
    )
    configuration = getattr(request, "param", 15)
    if isinstance(configuration, dict) and configuration.get("reference_contract"):
        from examples.reference_apps.contracts import load_reference_contracts

        contract = CapabilityDefinition.from_publication(
            json.dumps(load_reference_contracts()[configuration["reference_contract"]]).encode()
        )
    if isinstance(configuration, dict) and configuration.get("wide_metadata"):
        wide: dict[str, Any] = dict(contract.publication()["body"])
        wide["version"] = "metadata-bound-" + case_version
        wide["decisionMetadataSchema"]["properties"]["note"] = {
            "type": "string",
            "maxLength": 200000,
        }
        contract = CapabilityDefinition.from_body(rfc8785.dumps(wide))
    if isinstance(configuration, dict) and configuration.get("wide_input"):
        wide_input: dict[str, Any] = dict(contract.publication()["body"])
        wide_input["version"] = "input-bound-" + case_version
        wide_input["inputSchema"]["properties"]["message"]["maxLength"] = 200000
        contract = CapabilityDefinition.from_body(rfc8785.dumps(wide_input))
    if isinstance(configuration, dict) and configuration.get("artifact_input"):
        if configuration["artifact_input"] is True:
            artifact_contract: dict[str, Any] = dict(contract.publication()["body"])
            artifact_contract["inputSchema"] = {
                "type": "object",
                "properties": {"artifactRef": {"type": "object"}},
                "required": ["artifactRef"],
                "additionalProperties": False,
            }
            artifact_contract["supportedConstraints"] = {
                "type": "object",
                "properties": {
                    "maxInputBytes": {"type": "integer", "minimum": 0, "maximum": 65536}
                },
                "additionalProperties": False,
            }
            contract = CapabilityDefinition.from_body(rfc8785.dumps(artifact_contract))
        else:
            # Ticket 58: an artifact-input contract shaped like the reference
            # checksum.bytes contract, published by this harness's provider.
            reference = next(
                item["body"]
                for item in json.loads(
                    Path("docs/contracts/v1/reference-applications.json").read_text()
                )["capabilities"]
                if item["contractRef"]["name"] == "checksum.bytes"
            )
            artifact_body: dict[str, Any] = {
                **reference,
                "providerAgentId": fixture.second_agent_id,
                "version": "artifact-" + case_version,
            }
            contract = CapabilityDefinition.from_body(rfc8785.dumps(artifact_body))
    if isinstance(configuration, dict) and "retry_safety" in configuration:
        retry_contract: dict[str, Any] = dict(contract.publication()["body"])
        retry_contract["retrySafety"] = configuration["retry_safety"]
        retry_contract["version"] = (
            "recovery-" + configuration["retry_safety"]["mode"] + "-" + case_version
        )
        contract = CapabilityDefinition.from_body(rfc8785.dumps(retry_contract))
    manifest = fixture.directory / ("work-contracts-" + uuid4().hex + ".json")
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
                ],
            }
        ),
    )
    provider_network_session = ServiceTokenClient(
        "agent-b",
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.other_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    assert isinstance(base.agent.session, ServiceTokenClient)
    common = {
        "network_origin": base.network_settings.public_origin,
        "network_issuer": fixture.issuer,
        "network_ca_file": str(fixture.directory / "tls.crt"),
        "peer_issuer": fixture.issuer,
        "peer_ca_file": str(fixture.directory / "tls.crt"),
    }
    root_settings = base.agent_settings.model_copy(
        update={
            **common,
            "network_agent_profile": profile(
                e, fixture.agent_id, fixture.agent_principal_id, base.agent.session
            ),
            "peer_agent_profile": profile(
                e, fixture.agent_id, fixture.agent_principal_id, requester
            ),
            "peer_authorities": {
                fixture.agent_id: base.agent_settings.public_origin,
                fixture.second_agent_id: settings.public_origin,
            },
        }
    )
    settings = settings.model_copy(
        update={
            **common,
            "network_agent_profile": profile(
                e, fixture.second_agent_id, fixture.second_principal_id, provider_network_session
            ),
            "peer_agent_profile": profile(
                e, fixture.second_agent_id, fixture.second_principal_id, provider
            ),
            "peer_authorities": {fixture.agent_id: base.agent_settings.public_origin},
            "work_contract_profile": str(manifest),
        }
    )
    if isinstance(configuration, dict) and configuration.get("peer_event_source"):
        from mycelial.services.operator import register_event_source

        register_event_source(
            operator,
            UUID(fixture.agent_principal_id),
            "peer-history-source",
            "changed",
            "1",
            {"const": "operator-selected-signal"},
        )
    capture_root_action = isinstance(configuration, dict) and configuration.get(
        "capture_root_action"
    )
    if isinstance(configuration, dict) and configuration.get("capture_root"):
        # Ticket 46: an agent with a recovery journal profile captures its
        # requester/goal-work child changes (``child``); a root registry without
        # it refuses those appends as ``journal_forbidden``, so
        # ``capture_root_child`` is implied by ``capture_root``. Ticket 45's
        # action capsule alone records an approval consumption, so ``action`` is
        # registered only for an action journal (``capture_root_action``).
        root_scopes = ["accounting", "child", "fencing"]
        if capture_root_action:
            root_scopes.append("action")
        journal = capture_work_service(request, fixture, root_settings, root_scopes)
    provider_journal = None
    if isinstance(configuration, dict) and configuration.get("capture_provider"):
        provider_scopes = ["child", "fencing"]
        if configuration.get("capture_provider_accounting") or configuration.get(
            "capture_provider_worker"
        ):
            provider_scopes.append("accounting")
        if configuration.get("capture_provider_approval"):
            provider_scopes.append("action")
        if configuration.get("capture_provider_worker"):
            provider_scopes.append("session")
        if configuration.get("capture_provider_checkpoint"):
            provider_scopes.append("deletion")
        provider_scopes.sort()
        provider_journal = capture_work_service(request, fixture, settings, provider_scopes)
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture,
        root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        action_journal=journal if capture_root_action else None,
    )
    container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=provider_journal,
        accounting_journal=provider_journal
        if isinstance(configuration, dict) and configuration.get("capture_provider_accounting")
        else None,
        work_acceptance_fault=configuration.get("provider_acceptance_fault")
        if isinstance(configuration, dict)
        else None,
    )
    policies = PolicyClient(
        settings.control_origin, UUID(settings.instance_id), owner, tls=fixture.tls
    )
    approvals = ApprovalClient(
        settings.control_origin, UUID(settings.instance_id), owner, tls=fixture.tls
    )
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy.update(
        ownerId=settings.owner_id, agentId=settings.instance_id, name="work-" + uuid4().hex
    )
    policy["rules"] = [
        {
            "ruleId": "accept-echo",
            "operations": ["work.accept"],
            "when": {
                "fact": "/contract/name",
                "op": "eq",
                "valueType": "string",
                "value": contract.publication()["contractRef"]["name"],
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    policy["rules"].append(configuration_publication_rule(settings.network_id))
    policies.register("policy", policy, command_id=uuid4())
    policies.change("policy", definition_reference(policy), 0, command_id=uuid4())
    source_policy = activate_sharing(e)
    shared_policy = e.policies.read(source_policy["definitionRef"])["body"]
    shared_policy["name"] = "sharing-configuration-" + uuid4().hex
    shared_policy["rules"].append(configuration_publication_rule(settings.network_id))
    e.policies.register("policy", shared_policy, command_id=uuid4())
    source_policy = e.policies.change(
        "policy",
        definition_reference(shared_policy),
        source_policy["revision"],
        command_id=uuid4(),
    )
    configure_work_configuration_sources(e, root_settings, settings, operator)
    capability_body: dict[str, Any] = dict(contract.publication()["body"])
    policies.register("capability", capability_body, command_id=uuid4())
    network = NetworkClient(
        base.network_settings.public_origin,
        UUID(settings.network_id),
        provider_network_session,
        tls=fixture.tls,
    )
    command = uuid4()
    for attempt in range(3):
        try:
            network.publish_capability(contract, command_id=command)
            break
        except ServiceFault as error:
            # The source refuses with 403 when its membership check changes, or becomes
            # older than five seconds, before its commit. The same command may run again.
            if error.code != "forbidden" or attempt == 2:
                raise
    advertised = network.directory(filters=DirectoryFilters(agent_id=UUID(settings.instance_id)))[
        "entries"
    ][0]
    network.publish_endpoint(
        UUID(settings.instance_id),
        settings.public_origin,
        [contract.publication()["contractRef"]],
        advertised["revision"],
        reported_at=timestamp(datetime.now(UTC)),
        command_id=uuid4(),
    )
    source = DisclosureClient(
        base.agent_settings.public_origin, UUID(fixture.agent_id), requester, tls=fixture.tls
    )
    preflight = DisclosureClient(
        settings.public_origin, UUID(fixture.second_agent_id), requester, tls=fixture.tls
    )
    units = AllocationClient(
        base.agent_settings.public_origin, UUID(fixture.agent_id), requester, tls=fixture.tls
    )
    client = WorkClient(
        settings.public_origin,
        UUID(fixture.second_agent_id),
        UUID(fixture.agent_id),
        requester,
        tls=fixture.tls,
    )
    original_case = e.case
    long_goal: dict[str, Any] | None = None
    restore_limits: dict[str, str] | None = None
    long_limit_revision: int | None = None
    acceptance_seconds: int = (
        configuration["acceptance"] if isinstance(configuration, dict) else configuration
    )
    candidate_limit: int = (
        configuration.get("candidates", 3) if isinstance(configuration, dict) else 3
    )
    try:
        if acceptance_seconds != 15:
            from mycelial.limits import reference_limits

            # Explicit owner profiles are fixed before creating a NEW inherited
            # goal. The default-window cases remain at 15 seconds. Composite
            # broker/race cases use 60 seconds on the small compatibility host;
            # neither a retry nor a policy change extends an existing goal/request.
            with base.operator.begin() as connection:
                active = connection.execute(
                    text(
                        "SELECT a.record FROM control.activation_slots s JOIN "
                        "control.definition_activations a USING(activation_id) "
                        "WHERE s.slot='limits'"
                    )
                ).scalar_one_or_none()
            if active is not None:
                restore_limits = active["definitionRef"]
            else:
                defaults = reference_limits()
                defaults["name"] = "restore-defaults-" + uuid4().hex
                e.policies.register("limits", defaults, command_id=uuid4())
                restore_limits = definition_reference(defaults)
            limits = reference_limits()
            limits.update(
                name="composite-work-" + uuid4().hex,
                acceptanceSeconds=acceptance_seconds,
                inputDeliverySeconds=acceptance_seconds + 30,
                completionSeconds=(
                    configuration.get("completion", acceptance_seconds + 120)
                    if isinstance(configuration, dict)
                    else acceptance_seconds + 120
                ),
                candidateProviderLimit=candidate_limit,
                plannerSeconds=(
                    configuration.get("planner", 2) if isinstance(configuration, dict) else 2
                ),
                rootOutstandingLimit=(
                    configuration.get("outstanding", 4) if isinstance(configuration, dict) else 4
                ),
            )
            e.policies.register("limits", limits, command_id=uuid4())
            activation = e.policies.change(
                "limits",
                definition_reference(limits),
                active["revision"] if active is not None else 0,
                command_id=uuid4(),
            )
            long_limit_revision = activation["revision"]
            provider_limits = dict(limits)
            if isinstance(configuration, dict) and "provider_acceptance_seconds" in configuration:
                provider_limits["acceptanceSeconds"] = configuration["provider_acceptance_seconds"]
            policies.register("limits", provider_limits, command_id=uuid4())
            policies.change("limits", definition_reference(provider_limits), 0, command_id=uuid4())
            _, goals, original_owner, original_peer, original_provider, original_goal = (
                original_case
            )
            goal_submission = {
                "commandId": str(uuid4()),
                "goalId": str(uuid4()),
                "goalTypeRef": original_goal["goalTypeRef"],
                "requestLimit": configuration.get("requests", 5)
                if isinstance(configuration, dict)
                else 5,
            }
            if journal is not None:
                from tools.recovery_requester_fixture import requester_call

                long_goal = requester_call(
                    fixture,
                    base.service_container,
                    {
                        "operation": "goal_submit",
                        "principalId": str(original_owner.principal_id),
                        "body": goal_submission,
                    },
                )
                if "error" in long_goal:
                    raise AssertionError(long_goal)
            else:
                long_goal = goals.submit(original_owner, rfc8785.dumps(goal_submission))
            e.case = (base, goals, original_owner, original_peer, original_provider, long_goal)
        yield WorkEnvironment(
            e,
            settings,
            operator,
            policies,
            approvals,
            contract,
            network,
            requester,
            provider,
            source,
            preflight,
            units,
            client,
            container,
            source_policy,
            root_settings,
            acceptance_seconds,
            candidate_limit,
            journal,
            provider_journal,
            provider_archive,
        )
    finally:
        source_lost = getattr(fixture, "_database_volume_destroyed", False)
        if journal is not None and not source_lost:
            from tools.recovery_requester_fixture import requester_call

            for cleanup_goal in (long_goal, original_case[5]):
                if cleanup_goal is not None:
                    cancelled = requester_call(
                        fixture,
                        base.service_container,
                        {
                            "operation": "goal_cancel",
                            "principalId": str(original_case[2].principal_id),
                            "goalId": cleanup_goal["goalRef"]["goalId"],
                        },
                    )
                    if cancelled.get("error") == "journal_capture_pending":
                        # A case that deliberately left a durable capture gap
                        # (custody outage during a mandatory restriction) keeps
                        # the agent fail-closed, so the safety-lane cancel commits
                        # but cannot acknowledge. Cleanup still requires the
                        # committed terminal lifecycle before it continues.
                        with base.operator.begin() as connection:
                            lifecycle = connection.execute(
                                text(
                                    "SELECT record->>'lifecycle' FROM control.goals "
                                    "WHERE goal_id=:goal"
                                ),
                                {"goal": UUID(cleanup_goal["goalRef"]["goalId"])},
                            ).scalar_one()
                        if lifecycle != "cancelled":
                            raise AssertionError(cancelled)
                    elif "error" in cancelled:
                        raise AssertionError(cancelled)
        elif long_goal is not None and not source_lost:
            _, goals, original_owner, _, _, _ = original_case
            current = goals.read(original_owner, UUID(long_goal["goalRef"]["goalId"]))
            try:
                goals.change(
                    original_owner,
                    UUID(long_goal["goalRef"]["goalId"]),
                    rfc8785.dumps(
                        {
                            "commandId": str(uuid4()),
                            "goalId": long_goal["goalRef"]["goalId"],
                            "expectedRevision": current["revision"],
                            "command": "cancel",
                        }
                    ),
                )
            except ServiceFault as error:
                # As above: the cancel commits but cannot acknowledge when the case
                # enrolled this source and its custody is closed.
                if error.code != "journal_capture_pending":
                    raise
                with base.operator.begin() as connection:
                    lifecycle = connection.execute(
                        text("SELECT record->>'lifecycle' FROM control.goals WHERE goal_id=:goal"),
                        {"goal": UUID(long_goal["goalRef"]["goalId"])},
                    ).scalar_one()
                if lifecycle != "cancelled":
                    raise
        e.case = original_case
        if (
            journal is None
            and not source_lost
            and restore_limits is not None
            and long_limit_revision is not None
        ):
            with base.operator.begin() as connection:
                enrolled = connection.execute(
                    text(
                        "SELECT EXISTS(SELECT FROM control.recovery_accounting_enrollment) "
                        "OR EXISTS(SELECT FROM control.recovery_retention_enrollment)"
                    )
                ).scalar_one()
            # A case that enrolled this source has closed its custody by now, so the
            # source refuses each new activation. No later case can use its database.
            if not enrolled:
                e.policies.change("limits", restore_limits, long_limit_revision, command_id=uuid4())
        for sdk in (policies, approvals, network, source, preflight, units, client):
            sdk.close()
        for credentials in (requester, provider, owner, provider_network_session):
            credentials.close()
        operator.dispose()
        if container in fixture.containers:
            fixture.docker("stop", "--time", "1", container)


def wait_available[T](call: Callable[[], T], seconds: float = 20) -> T:
    """Repeat one unchanged call while the service answers only "try again later" (503)."""
    until = time.monotonic() + seconds
    while True:
        try:
            return call()
        except ServiceFault as error:
            if error.status != 503 or time.monotonic() >= until:
                raise
        time.sleep(0.2)


def _register_disclosed_origin(
    e: WorkEnvironment, body: dict[str, Any]
) -> tuple[dict[str, Any], str]:
    """Use the installed source profile when its retained policy requires custody."""
    base, _, owner, _, _, _ = e.disclosure.case
    identifier = uuid4()
    delete_by = datetime.now(UTC) + timedelta(minutes=10)
    if e.recovery_journal is not None:
        from tools.recovery_requester_fixture import requester_call

        registered = requester_call(
            base.fixture,
            base.service_container,
            {
                "operation": "register",
                "principalId": str(owner.principal_id),
                "contentId": str(identifier),
                "deleteBy": timestamp(delete_by),
                "body": body,
                "disclosureMetadata": True,
            },
        )
        assert registered.get("registered") is True, registered
        assert registered["contentId"] == str(identifier)
        return registered["originRef"], registered["deleteBy"]
    content = e.disclosure.origins.register_original(
        owner,
        identifier,
        rfc8785.dumps(body),
        classification="internal",
        delete_by=delete_by,
        allow_minimal_control=True,
    )
    return content.origin_ref, content.retention["deleteBy"]


def request_with_disclosure(
    e: WorkEnvironment,
    *,
    accept_seconds: int = 15,
    input_seconds: int = 60,
    complete_seconds: int = 120,
    inline: bool = False,
    capability_ref: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
    inline_input: dict[str, Any] | None = None,
    constraints: dict[str, Any] | None = None,
    patient: bool = False,
) -> tuple[dict[str, Any], UUID]:
    base, _, _, _, _, goal = e.disclosure.case
    protected: dict[str, Any] = {
        "decisionMetadata": metadata if metadata is not None else {"format": "json", "size": 10},
        "inputDelivery": {"mode": "deferred", "inputRequired": True},
        "constraints": {} if constraints is None else constraints,
    }
    if inline:
        protected["inputDelivery"] = {
            "mode": "inline",
            "input": inline_input if inline_input is not None else {"message": "hello"},
        }
    origin, delete_by = _register_disclosed_origin(e, protected)
    now = datetime.now(UTC)
    request: dict[str, Any] = {
        **protected,
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "rootGoalRef": goal["goalRef"],
        "capabilityRef": capability_ref
        if capability_ref is not None
        else e.contract.publication()["contractRef"],
        "acceptBy": timestamp(now + timedelta(seconds=accept_seconds)),
        "inputDueBy": timestamp(now + timedelta(seconds=input_seconds)),
        "completeBy": timestamp(now + timedelta(seconds=complete_seconds)),
    }
    if inline:
        request.pop("inputDueBy")
    message: dict[str, Any] = {
        "protocolVersion": "1",
        "kind": "work.request",
        "messageId": str(uuid4()),
        "sentAt": timestamp(now),
        "networkId": e.settings.network_id,
        "senderAgentId": base.fixture.agent_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": request,
    }
    unit = e.units.allocate(allocation_binding(message))
    request["requestUnitRef"] = {
        "authorityAgentId": base.fixture.agent_id,
        "goalId": goal["goalRef"]["goalId"],
        "allocationId": unit["allocationId"],
    }
    disclosure = {
        "transferId": message["messageId"],
        "actionId": str(uuid4()),
        "originRef": origin,
        "senderAgentId": message["senderAgentId"],
        "recipientAgentId": message["recipientAgentId"],
        "context": {
            "kind": "request",
            "rootGoalRef": goal["goalRef"],
            "requestId": request["requestId"],
            "operationId": request["operationId"],
        },
        "dataSha256": origin["sha256"],
        "purpose": "work.request.inline" if inline else "work.request.metadata",
        "deleteBy": delete_by,
        "completeBy": request["acceptBy"],
    }
    if patient:
        decision = wait_available(lambda: e.source.request(disclosure))
    else:
        decision = e.source.request(disclosure)
    binding = {key: value for key, value in disclosure.items() if key != "originRef"}
    binding["originRefs"] = [origin]
    receipt = e.preflight.offer(
        {
            "binding": binding,
            "decisions": [
                {
                    "originRef": origin,
                    "disclosureId": decision["disclosureId"],
                    "requestSha256": decision["requestSha256"],
                }
            ],
        }
    )
    return message, UUID(receipt["receiptId"])


def decided(e: WorkEnvironment, request: UUID, *, seconds: float = 40) -> dict[str, Any]:
    """Wait for the provider's asynchronous answer; it ends within the request's own window.

    An idle host answers in about 3 s and a loaded one in about 6 s. A restarted service
    first waits for the end of the old ten-second lease, and one failed peer call adds its
    bounded time and one more poll.
    """
    until = time.monotonic() + seconds
    while True:
        result = e.client.request(request)
        if result["decision"] != "pending" or time.monotonic() >= until:
            return result
        time.sleep(0.1)


# The installed path between choosing ``acceptBy`` and delivery (root allocation,
# source disclosure decision, recipient preflight, delivery) spends about 11-12 s
# of fresh authority round trips on the compatibility host, and asynchronous
# acceptance needs about 3.5 s more. A 15 s window therefore left a margin of
# about 0.2 s, and the provider correctly expired or declined the late request
# (``deadline_elapsed``/``invalid_request``/``policy_denied``). These cases test
# discovery and the inline exception, not the window, so they use the composite
# 60 s profile like the other multi-step cases.
@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_discovered_exact_contract_acceptance_is_durable_and_waits_without_input(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    reference = e.contract.publication()["contractRef"]
    discovered = e.disclosure.case[0].agent.capability(reference)
    assert discovered.publication()["contractRef"] == reference
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    assert receipt["state"] == "recorded" and "taskRef" not in receipt
    deadline = time.monotonic() + 10
    while True:
        decision = e.client.request(UUID(message["payload"]["requestId"]))
        if decision["decision"] != "pending" or time.monotonic() >= deadline:
            break
        time.sleep(0.1)
    assert decision["decision"] == "accepted"
    assert decision["acceptedTerms"]["capabilityRef"] == reference
    assert (
        decision["acceptedTerms"]["requestSha256"]
        == hashlib.sha256(rfc8785.dumps(message["payload"])).hexdigest()
    )
    task = e.client.task(UUID(decision["taskRef"]["taskId"]))
    assert task["lifecycle"] == "open" and task["progress"] == "waiting"
    assert (
        "input_missing" in task["waitReasons"]
        and task["executionObservation"]["state"] == "not_started"
    )
    assert e.client.deliver(message, disclosure_receipt=permission) == receipt
    assert e.client.request(UUID(message["payload"]["requestId"]))["taskRef"] == decision["taskRef"]
    root = e.disclosure.case[1].read(
        e.disclosure.case[2], UUID(message["payload"]["rootGoalRef"]["goalId"])
    )
    assert root["workBudget"]["requestsUsed"] == 1


def input_with_disclosure(
    e: WorkEnvironment, task: dict[str, Any], *, value: dict[str, Any] | None = None
) -> tuple[dict[str, Any], UUID]:
    base = e.disclosure.case[0]
    delivery: dict[str, Any] = {
        "kind": "inline",
        "input": {"message": "hello"} if value is None else value,
    }
    origin, delete_by = _register_disclosed_origin(e, delivery)
    terms = task["acceptedTerms"]
    context = {
        "kind": "task",
        "taskRef": task["taskRef"],
        **{key: terms[key] for key in ("rootGoalRef", "requestId", "operationId", "completeBy")},
    }
    message: dict[str, Any] = {
        "protocolVersion": "1",
        "kind": "task.input",
        "messageId": str(uuid4()),
        "sentAt": timestamp(datetime.now(UTC)),
        "networkId": e.settings.network_id,
        "senderAgentId": base.fixture.agent_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": {"taskRef": task["taskRef"], "delivery": delivery},
    }
    request = {
        "transferId": message["messageId"],
        "actionId": str(uuid4()),
        "originRef": origin,
        "senderAgentId": message["senderAgentId"],
        "recipientAgentId": message["recipientAgentId"],
        "context": context,
        "dataSha256": origin["sha256"],
        "purpose": "task.input",
        "deleteBy": delete_by,
        "completeBy": terms["inputDueBy"],
    }
    record = e.source.request(request)
    binding = {key: value for key, value in request.items() if key != "originRef"}
    binding["originRefs"] = [origin]
    receipt = e.preflight.offer(
        {
            "binding": binding,
            "decisions": [
                {
                    "originRef": origin,
                    "disclosureId": record["disclosureId"],
                    "requestSha256": record["requestSha256"],
                }
            ],
        }
    )
    return message, UUID(receipt["receiptId"])


@pytest.mark.parametrize("late", [False, True])
def test_input_has_separate_disclosure_and_deadline_without_resetting_accepted_work(
    work_environment: WorkEnvironment,
    late: bool,
) -> None:
    e = work_environment
    message, permission = request_with_disclosure(
        e, accept_seconds=15, input_seconds=40, complete_seconds=60
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task_id = UUID(decision["taskRef"]["taskId"])
    task = e.client.task(task_id)
    input_message, input_permission = input_with_disclosure(e, task)
    # Acceptance-window expiry is not task expiry. Waiting keeps the original
    # input/completion bounds and cannot release input without separate authority.
    boundary = datetime.fromisoformat(
        message["payload"]["inputDueBy"] if late else message["payload"]["acceptBy"]
    )
    time.sleep(max(0, (boundary - datetime.now(UTC)).total_seconds()) + 0.04)
    if late:
        with pytest.raises(ServiceFault, match="content_expired"):
            e.client.deliver(input_message, disclosure_receipt=input_permission)
        expired = e.client.task(task_id)
        assert expired["lifecycle"] == "expired" and expired["outcomeReason"] == "input_missing"
        assert expired["executionObservation"]["state"] == "not_started"
    else:
        still_waiting = e.client.task(task_id)
        assert (
            still_waiting["lifecycle"] == "open" and "input_missing" in still_waiting["waitReasons"]
        )
        with pytest.raises(ServiceFault, match="invalid_request"):
            e.client.deliver(input_message)
        receipt = e.client.deliver(input_message, disclosure_receipt=input_permission)
        supplied = e.client.task(task_id)
        assert supplied["lifecycle"] == "open" and supplied["progress"] == "waiting"
        assert "input_missing" not in supplied["waitReasons"] and set(supplied["waitReasons"]) <= {
            "capacity",
            "authority_unavailable",
        }
        assert supplied["acceptedTerms"] == task["acceptedTerms"]
        assert supplied["executionObservation"]["state"] == "not_started"
        assert e.client.deliver(input_message, disclosure_receipt=input_permission) == receipt


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_initial_inline_input_requires_explicit_original_owner_exception(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    with pytest.raises(ServiceFault, match="forbidden"):
        request_with_disclosure(e, inline=True, accept_seconds=60, complete_seconds=180)
    current = e.source_policy
    registration = e.disclosure.policies.read(current["definitionRef"])
    policy = registration["body"]
    policy.update(name="inline-" + uuid4().hex, allowInlineInput=True)
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )
    message, permission = request_with_disclosure(
        e, inline=True, accept_seconds=60, complete_seconds=180
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task = e.client.task(UUID(decision["taskRef"]["taskId"]))
    assert task["acceptedTerms"]["inputMode"] == "inline"
    assert task["waitReasons"] in (["capacity"], ["authority_unavailable"])
    assert task["executionObservation"]["state"] == "not_started"


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_receiving_owner_approval_reserves_pending_until_exact_single_grant(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    current = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(current["definitionRef"])["body"]
    policy.update(name="approve-" + uuid4().hex)
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )
    # Two owner decisions and two acceptance passes happen before this deadline.
    message, permission = request_with_disclosure(e, accept_seconds=60)
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    request_id = UUID(message["payload"]["requestId"])
    pending = e.client.request(request_id)
    assert pending["decision"] == "pending" and "taskRef" not in pending
    until = time.monotonic() + 10
    proposals: list[dict[str, Any]] = []
    while not proposals and time.monotonic() < until:
        proposals = [
            item
            for item in e.approvals.approvals()["items"]
            if item["binding"]["operationKind"] == "work.accept"
        ]
        if not proposals:
            time.sleep(0.1)
    assert proposals, "pending acceptance must expose an exact owner proposal"
    proposal = proposals[0]
    assert (
        proposal["binding"]["parametersSha256"]
        == hashlib.sha256(rfc8785.dumps(message["payload"])).hexdigest()
    )
    assert proposal["binding"]["authorityEndsAt"] <= message["payload"]["acceptBy"]
    approval_id = UUID(proposal["approvalId"])
    e.approvals.change(
        approval_id,
        proposal["revision"],
        command="grant",
        command_id=uuid4(),
        expires_at=proposal["binding"]["authorityEndsAt"],
    )
    until = time.monotonic() + 10
    while True:
        decision = e.client.request(request_id)
        if decision["decision"] != "pending" or time.monotonic() >= until:
            break
        time.sleep(0.1)
    assert decision["decision"] == "accepted"
    assert e.approvals.read(approval_id)["state"] == "consumed"
    assert e.client.deliver(message, disclosure_receipt=permission) == receipt
    assert e.client.request(request_id)["taskRef"] == decision["taskRef"]


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_requester_reads_its_receipt_and_owner_pages_through_its_tasks(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    from tests.integration.owner_commands import owner_commands

    e = work_environment
    provider = UUID(e.settings.instance_id)
    tls = e.disclosure.case[0].fixture.tls
    owner = WorkerClient(e.settings.control_origin, provider, e.policies.session, tls=tls)
    deliveries = DeliveryClient(e.settings.control_origin, provider, e.policies.session, tls=tls)
    # The other member of the network: the provider's own agent identity.
    other = WorkClient(e.settings.public_origin, provider, provider, e.provider, tls=tls)
    try:
        assert owner.tasks() == {"items": []}
        accepted = []
        for _ in range(2):
            message, permission = request_with_disclosure(
                e, accept_seconds=60, input_seconds=90, complete_seconds=180
            )
            receipt = e.client.deliver(message, disclosure_receipt=permission)
            # The status path that the receipt names gives the same receipt again.
            assert e.client.receipt(UUID(message["messageId"])) == receipt
            assert deliveries.read_receipt(UUID(message["messageId"])) == receipt
            decision = decided(e, UUID(message["payload"]["requestId"]))
            accepted.append(decision["taskRef"]["taskId"])
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.receipt(uuid4())
        # Another member gets the same answer as for an unknown message.
        with pytest.raises(ServiceFault, match="not_found"):
            other.receipt(UUID(message["messageId"]))

        assert [item["taskRef"]["taskId"] for item in owner.tasks()["items"]] == sorted(accepted)
        first = owner.tasks(PageRequest(1))
        second = owner.tasks(PageRequest(1, first["nextCursor"]))
        assert [
            item["taskRef"]["taskId"] for page in (first, second) for item in page["items"]
        ] == sorted(accepted)
        assert "nextCursor" not in second
        assert first["items"][0] == owner.task(UUID(sorted(accepted)[0]))
        with pytest.raises(ServiceFault, match="invalid_request"):
            owner.tasks(PageRequest(1, "x" * 40))

        # A person who signs in with the installed command sees the same, and can stop a task.
        with owner_commands(
            e.disclosure.case[0].fixture,
            e.operator,
            e.settings,
            tmp_path,
            "owner:records:read",
            "owner:task:manage",
        ) as person:
            assert person.run("receipt", "--command-id", message["messageId"]) == receipt
            listed = person.run("task list", "--limit", "1")
            assert [item["taskRef"] for item in listed["items"]] == [first["items"][0]["taskRef"]]
            stopped = person.run(
                "task cancel",
                *("--task-id", accepted[0], "--command-id", uuid4()),
                *("--expected-revision", owner.task(UUID(accepted[0]))["revision"]),
            )
            assert stopped["cancellation"]["reason"] == "owner_cancelled"
    finally:
        deliveries.close()
        other.close()
        owner.close()


def test_verified_token_needs_kind_scope_even_when_registry_grant_is_broader(
    work_environment: WorkEnvironment,
) -> None:
    import httpx2

    from mycelial.identity import create_dpop_proof

    e = work_environment
    message, permission = request_with_disclosure(e)
    uri = e.settings.public_origin + f"v1/agents/{e.settings.instance_id}/messages"
    token = e.requester.fetch_token("peer:message:deliver")
    with httpx2.Client(
        verify=e.disclosure.case[0].fixture.tls, trust_env=False, timeout=10
    ) as http:
        response = http.post(
            uri,
            content=rfc8785.dumps(message),
            headers={
                "Authorization": "DPoP " + token.value,
                "DPoP": create_dpop_proof(
                    e.requester.proof_key, "POST", uri, access_token=token.value
                ),
                "Content-Type": "application/json",
                "Mycelial-Disclosure-Receipt": str(permission),
            },
        )
    assert response.status_code == 403
    with pytest.raises(ServiceFault, match="not_found"):
        e.client.request(UUID(message["payload"]["requestId"]))
    e.client.deliver(message, disclosure_receipt=permission)
    assert decided(e, UUID(message["payload"]["requestId"]))["decision"] == "accepted"


def test_changed_content_contract_and_application_schema_have_safe_denials(
    work_environment: WorkEnvironment,
) -> None:
    import copy

    e = work_environment
    message, permission = request_with_disclosure(e)
    changed = copy.deepcopy(message)
    changed["payload"]["decisionMetadata"]["size"] = 11
    with pytest.raises(ServiceFault, match="forbidden"):
        e.client.deliver(changed, disclosure_receipt=permission)
    with pytest.raises(ServiceFault, match="not_found"):
        e.client.request(UUID(message["payload"]["requestId"]))
    e.client.deliver(message, disclosure_receipt=permission)
    assert decided(e, UUID(message["payload"]["requestId"]))["decision"] == "accepted"
    reference = dict(e.contract.publication()["contractRef"])
    reference["sha256"] = "e" * 64
    mismatch, permit = request_with_disclosure(e, capability_ref=reference)
    e.client.deliver(mismatch, disclosure_receipt=permit)
    declined = decided(e, UUID(mismatch["payload"]["requestId"]))
    assert declined["decision"] == "declined" and declined["decline"] == {
        "code": "contract_unavailable"
    }
    assert "taskRef" not in declined
    invalid, permit = request_with_disclosure(e, metadata={"format": "csv", "size": 10})
    e.client.deliver(invalid, disclosure_receipt=permit)
    declined = decided(e, UUID(invalid["payload"]["requestId"]))
    assert declined["decision"] == "declined" and declined["decline"] == {"code": "invalid_request"}
    assert "taskRef" not in declined


@pytest.mark.parametrize("work_environment", [60], indirect=True)
@pytest.mark.parametrize("effect", ["allow", "require_approval"])
@pytest.mark.parametrize("with_parent", [False, True])
def test_requester_separates_own_work_permission_and_restores_same_acceptance(
    work_environment: WorkEnvironment,
    effect: str,
    with_parent: bool,
) -> None:
    from mycelial.services.requester import WorkPeer, WorkRequester, WorkSearchScope

    e = work_environment
    base, goals, owner, identity, _, goal = e.disclosure.case
    private_content = rfc8785.dumps(
        {
            "decisionMetadata": {"format": "json", "size": 10},
            "inputDelivery": {"mode": "deferred", "inputRequired": True},
            "constraints": {},
        }
    )
    parent = None
    if with_parent:
        parent = e.disclosure.origins.register_original(
            owner,
            uuid4(),
            b'{"seed":1}',
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=False,
        )
        content = e.disclosure.origins.register_derived(
            owner,
            uuid4(),
            private_content,
            sources=(parent.artifact_id,),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )
    else:
        content = e.disclosure.origins.register_original(
            owner,
            uuid4(),
            private_content,
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )
    opaque = object()
    now = datetime.now(UTC)
    scope = WorkSearchScope(
        scope_id=uuid4(),
        identity=identity,
        goal_id=UUID(goal["goalRef"]["goalId"]),
        operation_id=uuid4(),
        artifact_ids=frozenset({content.artifact_id}),
        started_at=now,
        accept_by=now + timedelta(seconds=e.acceptance_seconds),
        input_due_by=now + timedelta(seconds=e.acceptance_seconds + 30),
        complete_by=now + timedelta(seconds=e.acceptance_seconds + 120),
    )

    def context(connection: Any, session: object) -> WorkSearchScope:
        if session is not opaque:
            raise ServiceFault("context_unavailable", 403)
        return scope

    def restore() -> WorkRequester:
        return WorkRequester(
            base.authority.store,
            network=base.agent,
            peers={UUID(e.settings.instance_id): WorkPeer(e.client, e.preflight)},
            units={UUID(base.agent_settings.instance_id): e.units},
            originals={UUID(base.agent_settings.instance_id): e.source},
            authority=base.gate,
            context_authority=context,
            compatibility_only=True,
        )

    requester = restore()
    # Sharing permission and a root allowance do not authorize a work request.
    with pytest.raises(ServiceFault, match="policy_denied"):
        requester.start(opaque, content.artifact_id, "echo")
    assert goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == 0
    policy = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="send-work-" + uuid4().hex)
    policy["rules"].append(
        {
            "ruleId": "request-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": effect,
            "reasonCode": "owner_policy",
        }
    )
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    if parent is not None:
        # Every original must permit minimal bookkeeping before retaining a
        # request intent, proposing work approval or spending a root unit.
        with pytest.raises(ServiceFault, match="forbidden"):
            requester.start(opaque, content.artifact_id, "echo")
        assert goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == 0
        assert not any(
            item["binding"]["operationKind"] == "work.request"
            and item["binding"]["context"]["operationId"] == str(scope.operation_id)
            for item in e.disclosure.approvals.approvals()["items"]
        )
        e.disclosure.origins.set_consent(
            owner, parent.artifact_id, expected_revision=1, allowed=True
        )
    prepared = requester.start(opaque, content.artifact_id, "echo")
    approval_id = None
    if effect == "require_approval":
        assert prepared["state"] == "approval_required"
        proposal = next(
            item
            for item in e.disclosure.approvals.approvals()["items"]
            if item["binding"]["operationKind"] == "work.request"
            and item["binding"]["context"]["operationId"] == str(scope.operation_id)
        )
        assert proposal["binding"]["dataSha256"] == hashlib.sha256(content.data).hexdigest()
        assert proposal["binding"]["authorityEndsAt"] == timestamp(scope.accept_by)
        request_id = UUID(proposal["binding"]["context"]["requestId"])
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(request_id)
        approval_id = UUID(proposal["approvalId"])
        e.disclosure.approvals.change(
            approval_id,
            proposal["revision"],
            command="grant",
            command_id=uuid4(),
            expires_at=proposal["binding"]["authorityEndsAt"],
        )
        # An owner grant changes authority, not delivery or acceptance.
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(request_id)
    until = time.monotonic() + 30
    while True:
        result = requester.advance(opaque)
        if result["state"] == "accepted" or time.monotonic() >= until:
            break
        time.sleep(0.2)
    assert result["state"] == "accepted", result
    assert result["candidateCount"] == 1
    assert result["requestCount"] == 1 and result["attemptsUsed"] == 1
    if approval_id is not None:
        assert e.disclosure.approvals.read(approval_id)["state"] == "consumed"
    resumed = restore().advance(opaque)
    assert resumed["taskRef"] == result["taskRef"]
    assert resumed["requestCount"] == 1 and resumed["completeBy"] == timestamp(scope.complete_by)
    assert goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == 1


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_lost_delivery_reply_and_provider_restart_preserve_one_accepted_task(
    work_environment: WorkEnvironment,
) -> None:
    import httpx2

    from tools.service_fixture import wait_for_service_ready

    e = work_environment
    message, permission = request_with_disclosure(e)
    recorded: list[dict[str, Any]] = []

    def lose_reply(request: httpx2.Request) -> httpx2.Response:
        with httpx2.Client(
            verify=e.disclosure.case[0].fixture.tls, trust_env=False, timeout=10
        ) as http:
            response = http.request(
                request.method,
                str(request.url),
                content=request.content,
                headers=dict(request.headers),
            )
        assert response.status_code == 202
        recorded.append(response.json())
        raise httpx2.ReadTimeout("synthetic reply loss after real durable delivery")

    lossy = WorkClient(
        e.settings.public_origin,
        UUID(e.settings.instance_id),
        UUID(message["senderAgentId"]),
        e.requester,
        tls=e.disclosure.case[0].fixture.tls,
        transport=httpx2.MockTransport(lose_reply),
    )
    try:
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            lossy.deliver(message, disclosure_receipt=permission)
    finally:
        lossy.close()
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    fixture = e.disclosure.case[0].fixture
    fixture.docker("restart", "--time", "1", e.container)
    wait_for_service_ready(fixture, e.settings, e.container)
    assert e.client.deliver(message, disclosure_receipt=permission) == recorded[0]
    restored = e.client.request(UUID(message["payload"]["requestId"]))
    assert restored["taskRef"] == decision["taskRef"]
    task = e.client.task(UUID(restored["taskRef"]["taskId"]))
    assert task["executionObservation"]["state"] == "not_started"
    assert task["acceptedTerms"] == decision["acceptedTerms"]
    assert (
        e.disclosure.case[1].read(
            e.disclosure.case[2], UUID(message["payload"]["rootGoalRef"]["goalId"])
        )["workBudget"]["requestsUsed"]
        == 1
    )


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_concurrent_admission_counts_input_waits_against_pending_capacity(
    work_environment: WorkEnvironment,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from mycelial.limits import reference_limits

    e = work_environment
    limits = reference_limits()
    limits.update(
        name="pending-one-" + uuid4().hex,
        pendingTaskLimit=1,
        runningTaskLimit=1,
        acceptanceSeconds=e.acceptance_seconds,
        inputDeliverySeconds=e.acceptance_seconds + 30,
        completionSeconds=e.acceptance_seconds + 120,
    )
    current_limits = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "limits" and item["state"] == "active"
    )
    e.policies.register("limits", limits, command_id=uuid4())
    e.policies.change(
        "limits", definition_reference(limits), current_limits["revision"], command_id=uuid4()
    )
    requests = [
        request_with_disclosure(
            e,
            accept_seconds=e.acceptance_seconds,
            input_seconds=e.acceptance_seconds + 30,
            complete_seconds=e.acceptance_seconds + 120,
        )
        for _ in range(2)
    ]
    barrier = Barrier(2)

    def deliver(item: tuple[dict[str, Any], UUID]) -> dict[str, Any]:
        barrier.wait(timeout=10)
        for retry in range(3):
            try:
                return e.client.deliver(item[0], disclosure_receipt=item[1])
            except ServiceFault as error:
                delay = 2**retry
                if (
                    error.status != 429
                    or retry == 2
                    or (
                        datetime.now(UTC) + timedelta(seconds=delay)
                        >= datetime.fromisoformat(item[0]["payload"]["acceptBy"])
                    )
                ):
                    raise
                # Ingress overload permits a bounded transport retry of this
                # exact message/unit, never a replacement business request.
                time.sleep(delay)
        raise AssertionError("bounded delivery loop did not terminate")

    with ThreadPoolExecutor(max_workers=2) as pool:
        receipts = list(pool.map(deliver, requests))
    assert all(receipt["state"] == "recorded" for receipt in receipts)
    decisions = [decided(e, UUID(message["payload"]["requestId"])) for message, _ in requests]
    assert sorted(result["decision"] for result in decisions) == ["accepted", "declined"]
    refused = next(result for result in decisions if result["decision"] == "declined")
    assert refused["decline"] == {"code": "busy"} and "taskRef" not in refused
    accepted = next(result for result in decisions if result["decision"] == "accepted")
    task = e.client.task(UUID(accepted["taskRef"]["taskId"]))
    assert task["waitReasons"] == ["input_missing"]
    assert task["executionObservation"]["state"] == "not_started"


@pytest.mark.parametrize(
    "work_environment",
    [
        {"acceptance": 60, "candidates": 1},
        {"acceptance": 60, "candidates": 3},
    ],
    indirect=True,
)
def test_explicit_decline_seeks_next_exact_provider_with_durable_operation_bound(
    work_environment: WorkEnvironment,
) -> None:
    from mycelial.services.requester import WorkPeer, WorkRequester, WorkSearchScope

    e = work_environment
    base, goals, owner, identity, _, goal = e.disclosure.case
    body: dict[str, Any] = dict(e.contract.publication()["body"])
    body["providerAgentId"] = base.fixture.agent_id
    local_contract = CapabilityDefinition.from_body(rfc8785.dumps(body))
    manifest = base.fixture.directory / ("fallback-contract-" + uuid4().hex + ".json")
    write_private(
        manifest,
        json.dumps(
            {
                "version": 1,
                "capabilities": [
                    {
                        "publication": local_contract.publication(),
                        "availability": "available",
                        "suspended": False,
                    }
                ],
            }
        ),
    )
    settings = e.root_settings.model_copy(update={"work_contract_profile": str(manifest)})
    base.fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        base.fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    # The alternate provider keeps this case's exact semantic version while
    # registering its own canonical body and original collection clock.
    local_body: dict[str, Any] = dict(local_contract.publication()["body"])
    e.disclosure.policies.register("capability", local_body, command_id=uuid4())
    base.agent.publish_capability(local_contract, command_id=uuid4())
    advertised = base.agent.directory(
        filters=DirectoryFilters(agent_id=UUID(settings.instance_id))
    )["entries"][0]
    base.agent.publish_endpoint(
        UUID(settings.instance_id),
        settings.public_origin,
        [local_contract.publication()["contractRef"]],
        advertised["revision"],
        reported_at=timestamp(datetime.now(UTC)),
        command_id=uuid4(),
    )
    policy = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="fallback-work-" + uuid4().hex)
    policy["rules"].append(
        {
            "ruleId": "request-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    )
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    content = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        rfc8785.dumps(
            {
                "decisionMetadata": {"format": "json", "size": 10},
                "inputDelivery": {"mode": "deferred", "inputRequired": True},
                "constraints": {},
            }
        ),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    opaque = object()
    now = datetime.now(UTC)
    scope = WorkSearchScope(
        uuid4(),
        identity,
        UUID(goal["goalRef"]["goalId"]),
        uuid4(),
        frozenset({content.artifact_id}),
        now,
        now + timedelta(seconds=60),
        now + timedelta(seconds=90),
        now + timedelta(seconds=180),
    )

    def context(connection: Any, supplied: object) -> WorkSearchScope:
        if supplied is not opaque:
            raise ServiceFault("context_unavailable", 403)
        return scope

    local = WorkClient(
        settings.public_origin,
        UUID(settings.instance_id),
        UUID(settings.instance_id),
        e.requester,
        tls=base.fixture.tls,
    )
    peers = {
        UUID(settings.instance_id): WorkPeer(local, e.source),
        UUID(e.settings.instance_id): WorkPeer(e.client, e.preflight),
    }

    def restore() -> WorkRequester:
        return WorkRequester(
            base.authority.store,
            network=base.agent,
            peers=peers,
            units={UUID(settings.instance_id): e.units},
            originals={UUID(settings.instance_id): e.source},
            authority=base.gate,
            context_authority=context,
            compatibility_only=True,
        )

    try:
        from mycelial.services.performance import PerformanceStore

        # This shared fixture may retain a cursor from an earlier operation.
        # Establish that the other provider was last used, so the local declining
        # provider is the next candidate in both bounded fallback scenarios.
        performance = PerformanceStore(base.authority.store)
        with base.authority.store.pools.ordinary.begin() as connection:
            cursor, _ = performance.rotation(connection, "echo")
            performance.used(connection, "echo", UUID(e.settings.instance_id), expected=cursor)
        requester = restore()
        requester.start(opaque, content.artifact_id, "echo")
        # The answer of the second provider can come until the end of the acceptance time.
        until = time.monotonic() + 60
        while True:
            result = requester.advance(opaque)
            if result["state"] in {"accepted", "unfulfilled"} or time.monotonic() >= until:
                break
            time.sleep(0.2)
        # The first configured exact provider is this local agent. Its sending
        # rule permits work.request, while its independent work.accept rule denies.
        # The other owner's provider may accept only if this operation has capacity.
        if e.candidate_limit == 1:
            assert result["state"] == "unfulfilled" and result["reason"] == "candidate_limit", (
                result
            )
            assert result["candidateCount"] == result["requestCount"] == 1
        else:
            assert result["state"] == "accepted", result
            assert result["taskRef"]["agentId"] == e.settings.instance_id
            assert result["candidateCount"] == result["requestCount"] == 2
        with base.authority.store.pools.ordinary.begin() as connection:
            cursor, _ = performance.rotation(connection, "echo")
        assert str(cursor) == (
            e.settings.instance_id if e.candidate_limit > 1 else settings.instance_id
        )
        resumed = restore().advance(opaque)
        assert resumed == result
        assert restore().start(opaque, content.artifact_id, "echo") == result
        assert (
            goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == result["requestCount"]
        )
        assert result["completeBy"] == timestamp(scope.complete_by)
    finally:
        local.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 120, "candidates": 3, "outstanding": 8}], indirect=True
)
def test_approval_backlog_does_not_starve_later_pending_acceptance(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    current = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(current["definitionRef"])["body"]
    policy.update(name="approval-backlog-" + uuid4().hex)
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )
    messages = []
    for _ in range(5):
        message, permission = request_with_disclosure(
            e, accept_seconds=120, input_seconds=150, complete_seconds=240
        )
        e.client.deliver(message, disclosure_receipt=permission)
        messages.append(message)
    target = messages[-1]
    until = time.monotonic() + 30
    proposal = None
    while proposal is None and time.monotonic() < until:
        proposal = next(
            (
                item
                for item in e.approvals.approvals()["items"]
                if item["binding"]["actionId"] == target["messageId"]
            ),
            None,
        )
        if proposal is None:
            time.sleep(0.5)
    assert proposal is not None, "earlier approval waits must not hide a later request"
    e.approvals.change(
        UUID(proposal["approvalId"]),
        proposal["revision"],
        command="grant",
        command_id=uuid4(),
        expires_at=proposal["binding"]["authorityEndsAt"],
    )
    until = time.monotonic() + 20
    while True:
        decision = e.client.request(UUID(target["payload"]["requestId"]))
        if decision["decision"] != "pending" or time.monotonic() >= until:
            break
        time.sleep(0.5)
    assert decision["decision"] == "accepted"
    assert all(
        e.client.request(UUID(message["payload"]["requestId"]))["decision"] == "pending"
        for message in messages[:-1]
    )


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_contract_draining_after_receipt_declines_even_while_owner_approval_waits(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    current = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(current["definitionRef"])["body"]
    policy.update(name="drain-pending-" + uuid4().hex)
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    until = time.monotonic() + 20
    while True:
        proposals = [
            item
            for item in e.approvals.approvals()["items"]
            if item["binding"]["actionId"] == message["messageId"]
        ]
        if proposals or time.monotonic() >= until:
            break
        time.sleep(0.5)
    assert (
        proposals
        and e.client.request(UUID(message["payload"]["requestId"]))["decision"] == "pending"
    )
    profile = Path(str(e.settings.work_contract_profile))
    installed = json.loads(profile.read_text())
    installed["capabilities"][0]["availability"] = "draining"
    e.disclosure.case[0].fixture.docker("stop", "--time", "1", e.container)
    replacement = profile.with_name("draining-" + uuid4().hex + ".json")
    write_private(replacement, json.dumps(installed))
    e.settings = e.settings.model_copy(update={"work_contract_profile": str(replacement)})
    e.container = start_service(
        e.disclosure.case[0].fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "declined" and decision["decline"] == {
        "code": "contract_unavailable"
    }
    assert "taskRef" not in decision
    assert e.client.deliver(message, disclosure_receipt=permission) == receipt


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "wide_metadata": True}], indirect=True
)
def test_schema_valid_metadata_still_obeys_the_owner_byte_limit(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    message, permission = request_with_disclosure(
        e,
        accept_seconds=60,
        input_seconds=90,
        complete_seconds=180,
        metadata={"format": "json", "size": 10, "note": "m" * 65536},
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "declined" and decision["decline"] == {"code": "invalid_request"}
    assert "taskRef" not in decision


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_requester_rejects_malformed_delivery_before_intent_or_request_charge(
    work_environment: WorkEnvironment,
) -> None:
    from mycelial.services.requester import WorkPeer, WorkRequester, WorkSearchScope

    e = work_environment
    base, goals, owner, identity, _, goal = e.disclosure.case
    policy = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="validate-request-" + uuid4().hex)
    policy["rules"].append(
        {
            "ruleId": "request-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    )
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    deliveries: list[Any] = [
        {"mode": "deferred", "inputRequired": True, "extra": "untrusted"},
        {},
        None,
        {"mode": "unknown"},
        {"mode": "deferred", "inputRequired": "true"},
        {"mode": "deferred", "inputRequired": True},
    ]
    artifacts = [
        e.disclosure.origins.register_original(
            owner,
            uuid4(),
            rfc8785.dumps(
                {
                    "decisionMetadata": {"format": "json", "size": 10},
                    "inputDelivery": delivery,
                    "constraints": {},
                }
            ),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )
        for delivery in deliveries
    ]
    opaque = object()
    now = datetime.now(UTC)
    scope = WorkSearchScope(
        uuid4(),
        identity,
        UUID(goal["goalRef"]["goalId"]),
        uuid4(),
        frozenset(item.artifact_id for item in artifacts),
        now,
        now + timedelta(seconds=60),
        now + timedelta(seconds=90),
        now + timedelta(seconds=180),
    )

    def context(connection: Any, supplied: object) -> WorkSearchScope:
        if supplied is not opaque:
            raise ServiceFault("context_unavailable", 403)
        return scope

    requester = WorkRequester(
        base.authority.store,
        network=base.agent,
        peers={UUID(e.settings.instance_id): WorkPeer(e.client, e.preflight)},
        units={UUID(base.agent_settings.instance_id): e.units},
        originals={UUID(base.agent_settings.instance_id): e.source},
        authority=base.gate,
        context_authority=context,
        compatibility_only=True,
    )
    for artifact in artifacts[:-1]:
        with pytest.raises(ServiceFault, match="invalid_request"):
            requester.start(opaque, artifact.artifact_id, "echo")
        assert goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == 0
    # A rejected bundle did not occupy this durable operation with malformed intent.
    result = requester.start(opaque, artifacts[-1].artifact_id, "echo")
    until = time.monotonic() + 20
    while result["state"] != "accepted" and time.monotonic() < until:
        result = requester.advance(opaque)
        time.sleep(0.5)
    assert result["state"] == "accepted" and result["requestCount"] == 1
    assert goals.read(owner, scope.goal_id)["workBudget"]["requestsUsed"] == 1


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "wide_input": True}], indirect=True
)
def test_inline_task_copy_cannot_cross_payload_quota_during_acceptance(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    source = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    source.update(name="large-inline-" + uuid4().hex, allowInlineInput=True)
    e.disclosure.policies.register("policy", source, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(source), e.source_policy["revision"], command_id=uuid4()
    )
    current = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(current["definitionRef"])["body"]
    policy.update(name="quota-approval-" + uuid4().hex)
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )
    message, permission = request_with_disclosure(
        e,
        inline=True,
        inline_input={"message": "m" * 131072},
        accept_seconds=60,
        input_seconds=90,
        complete_seconds=180,
    )
    e.client.deliver(message, disclosure_receipt=permission)
    until = time.monotonic() + 20
    proposal = None
    while proposal is None and time.monotonic() < until:
        proposal = next(
            (
                item
                for item in e.approvals.approvals()["items"]
                if item["binding"]["actionId"] == message["messageId"]
            ),
            None,
        )
        if proposal is None:
            time.sleep(0.5)
    assert proposal is not None
    # Operator-only fixture pressure includes all copies retained before acceptance.
    # Behavioral assertions stay at the authenticated owner/request/task surfaces.
    with e.operator.begin() as connection:
        retained = connection.execute(
            text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.storage_usage SET payload_bytes=:used WHERE singleton"),
            {"used": 252 * 1048576 - 98304},
        )
    try:
        e.approvals.change(
            UUID(proposal["approvalId"]),
            proposal["revision"],
            command="grant",
            command_id=uuid4(),
            expires_at=proposal["binding"]["authorityEndsAt"],
        )
        until = time.monotonic() + 10
        while time.monotonic() < until:
            decision = e.client.request(UUID(message["payload"]["requestId"]))
            assert decision["decision"] == "pending" and "taskRef" not in decision
            time.sleep(0.5)
        assert e.approvals.read(UUID(proposal["approvalId"]))["state"] == "granted"
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET payload_bytes=:used WHERE singleton"),
                {"used": retained},
            )
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    assert e.approvals.read(UUID(proposal["approvalId"]))["state"] == "consumed"
    assert (
        e.client.task(UUID(decision["taskRef"]["taskId"]))["executionObservation"]["state"]
        == "not_started"
    )
