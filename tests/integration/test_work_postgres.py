"""Qualify asynchronous work through independently owned PostgreSQL/TLS runtimes."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from collections.abc import Iterator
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
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceSettings
from mycelial.services.work_client import WorkClient
from mycelial.work import allocation_binding
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    activate_sharing,
    scope_id,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import environment as _authority_environment
from tools.authority_fixture import PEER_AUDIENCE
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import client_config, write_private
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A03", "A36", "A40", "A41", "A42", "A43", "A44", "A49", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_WORK_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real asynchronous work qualification",
    ),
]

PEER_SCOPES = (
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
)


def timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def session(
    e: DisclosureEnvironment, audience: str, roles: tuple[str, ...]
) -> tuple[ServiceTokenClient, str]:
    base = e.case[0]
    key = RSAKey.generate_key(2048, parameters={"kid": uuid4().hex})
    name = "work-" + uuid4().hex
    scope_ids = {role: scope_id(base, role) for role in roles}
    configuration = client_config(name, key, framework=True)
    configuration["id"] = str(uuid4())
    defaults = list(roles[:3]) if audience == PEER_AUDIENCE else ["owner:records:read"]
    configuration["defaultClientScopes"] = defaults
    for mapper in configuration["protocolMappers"]:
        if mapper["protocolMapper"] == "oidc-audience-mapper":
            mapper["config"]["included.custom.audience"] = audience
    base.fixture.operator_request("POST", "/clients", configuration)
    for role in roles:
        if role not in defaults:
            base.fixture.operator_request(
                "PUT", f"/clients/{configuration['id']}/optional-client-scopes/{scope_ids[role]}"
            )
    account = base.fixture.operator_request(
        "GET", f"/clients/{configuration['id']}/service-account-user"
    )
    return ServiceTokenClient(
        name,
        f"{base.fixture.issuer}/protocol/openid-connect/token",
        key,
        ECKey.generate_key("P-256"),
        tls=base.fixture.tls,
    ), str(account["id"])


def profile(
    e: DisclosureEnvironment, agent: str, principal: str, credentials: ServiceTokenClient
) -> str:
    directory = e.case[0].fixture.directory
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
                "networkId": e.case[0].agent_settings.network_id,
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
                "issuer": e.case[0].fixture.issuer,
                "subject": subject,
                "client": credentials.client_id,
                "scopes": list(PEER_SCOPES),
                "owner": UUID(owner),
                "agent": UUID(agent),
                "network": UUID(e.case[0].agent_settings.network_id),
            },
        )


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


@pytest.fixture
def work_environment(disclosure_environment: DisclosureEnvironment) -> Iterator[WorkEnvironment]:
    e = disclosure_environment
    base = e.case[0]
    fixture = base.fixture
    requester, requester_subject = session(e, PEER_AUDIENCE, PEER_SCOPES)
    provider, provider_subject = session(e, PEER_AUDIENCE, PEER_SCOPES)
    owner, owner_subject = session(
        e, HUMAN_AUDIENCE, ("owner:records:read", "owner:policy:manage", "owner:approval:manage")
    )
    settings, migrator = fixture.provision(
        "workprovider_" + uuid4().hex[:8],
        owner=UUID(fixture.second_owner_id).int,
        agent=UUID(fixture.second_agent_id).int,
        network=UUID(base.agent_settings.network_id).int,
    )
    settings = settings.model_copy(update={"trusts": base.agent_settings.trusts})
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
                "scopes": ["owner:records:read", "owner:policy:manage", "owner:approval:manage"],
                "owner": UUID(fixture.second_owner_id),
                "agent": UUID(fixture.second_agent_id),
                "network": UUID(base.agent_settings.network_id),
            },
        )
    contract = CapabilityDefinition.from_body(
        rfc8785.dumps(
            {
                "providerAgentId": fixture.second_agent_id,
                "name": "echo",
                "version": "1",
                "description": "Synthetic general-purpose echo",
                "lastUpdatedAt": timestamp(datetime.now(UTC)),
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
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture, root_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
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
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    policies.register("policy", policy, command_id=uuid4())
    policies.change("policy", definition_reference(policy), 0, command_id=uuid4())
    activate_sharing(e)
    network = NetworkClient(
        base.network_settings.public_origin,
        UUID(settings.network_id),
        provider_network_session,
        tls=fixture.tls,
    )
    network.publish_capability(contract)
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
    try:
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
        )
    finally:
        for sdk in (policies, approvals, network, source, preflight, units, client):
            sdk.close()
        for credentials in (requester, provider, owner, provider_network_session):
            credentials.close()
        operator.dispose()
        fixture.docker("stop", "--time", "1", container)


def request_with_disclosure(e: WorkEnvironment) -> tuple[dict[str, Any], UUID]:
    base, _, owner, _, _, goal = e.disclosure.case
    protected: dict[str, Any] = {
        "decisionMetadata": {"format": "json", "size": 10},
        "inputDelivery": {"mode": "deferred", "inputRequired": True},
        "constraints": {},
    }
    content = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        rfc8785.dumps(protected),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    now = datetime.now(UTC)
    request: dict[str, Any] = {
        **protected,
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "rootGoalRef": goal["goalRef"],
        "capabilityRef": e.contract.publication()["contractRef"],
        "acceptBy": timestamp(now + timedelta(seconds=15)),
        "inputDueBy": timestamp(now + timedelta(seconds=60)),
        "completeBy": timestamp(now + timedelta(seconds=120)),
    }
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
        "originRef": content.origin_ref,
        "senderAgentId": message["senderAgentId"],
        "recipientAgentId": message["recipientAgentId"],
        "context": {
            "kind": "request",
            "rootGoalRef": goal["goalRef"],
            "requestId": request["requestId"],
            "operationId": request["operationId"],
        },
        "dataSha256": hashlib.sha256(content.data).hexdigest(),
        "purpose": "work.request.metadata",
        "deleteBy": content.retention["deleteBy"],
        "completeBy": request["acceptBy"],
    }
    decision = e.source.request(disclosure)
    binding = {key: value for key, value in disclosure.items() if key != "originRef"}
    binding["originRefs"] = [content.origin_ref]
    receipt = e.preflight.offer(
        {
            "binding": binding,
            "decisions": [
                {
                    "originRef": content.origin_ref,
                    "disclosureId": decision["disclosureId"],
                    "requestSha256": decision["requestSha256"],
                }
            ],
        }
    )
    return message, UUID(receipt["receiptId"])


def test_discovered_exact_contract_acceptance_is_durable_and_waits_without_input(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    reference = e.contract.publication()["contractRef"]
    discovered = e.disclosure.case[0].agent.capability(reference)
    assert discovered.publication()["contractRef"] == reference
    message, permission = request_with_disclosure(e)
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
