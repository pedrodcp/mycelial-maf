"""Qualify explicit source-owner registration of a separate narrow backup identity."""

from __future__ import annotations

import json
import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import text

from mycelial.identity import IdentityDenied, ServiceTokenClient, create_dpop_proof
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.configuration_claim_client import ConfigurationClaimClient
from mycelial.services.configuration_claims import ConfigurationClaimStore
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault, ServiceSettings
from tests.integration.test_configuration_claims_postgres import (
    ConfigurationCase,
    configuration_case,
    environment,
)
from tests.integration.test_live_authority import membership_event
from tools.authority_fixture import PEER_AUDIENCE
from tools.identity_fixture import CLIENT_ID, client_config, write_private
from tools.service_fixture import start_service

__all__ = ["configuration_case", "environment"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed original-owner network backup identity qualification",
    ),
]


def test_owner_registers_separate_backup_identity_without_publication_or_membership_authority(
    configuration_case: ConfigurationCase,
) -> None:
    case = configuration_case
    e = case.environment
    network, receiver, backup_id = (
        UUID(e.agent_settings.network_id),
        UUID(e.agent_settings.instance_id),
        uuid4(),
    )
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,network_id) VALUES (:principal,:issuer,:subject,:client,"
                "'network_service',ARRAY['network:configuration:claim'],true,:network)"
            ),
            {
                "principal": backup_id,
                "issuer": e.fixture.issuer,
                "subject": "configuration-backup-" + backup_id.hex,
                "client": "configuration-backup-" + backup_id.hex,
                "network": network,
            },
        )
    backup = AuthenticatedIdentity(backup_id, receiver, "explicit-harness", "fresh")
    # Even a policy permitting both operations cannot supply missing recipient
    # registration or turn the publication service into the backup service.
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="separate-configuration-backup-" + uuid4().hex,
        ownerId=e.agent_settings.owner_id,
        agentId=e.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": "configuration-in-this-network",
            "operations": ["configuration.publish", "configuration.backup"],
            "when": {
                "fact": "/recipient/networkId",
                "op": "eq",
                "valueType": "string",
                "value": str(network),
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    policies = PolicyStore(e.authority.store)
    reference = definition_reference(body)
    policies.register(
        case.owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    )
    with e.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one()
    policies.change(
        case.owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision,
                "kind": "policy",
                "definitionRef": reference,
                "command": "activate",
            }
        ),
    )
    claims = ConfigurationClaimStore(e.authority.store, e.gate)
    publication = {**case.request, "actionId": str(uuid4())}
    backup_request = {
        **case.request,
        "actionId": str(uuid4()),
        "operation": "configuration.backup",
        "backupId": str(uuid4()),
    }
    assert claims.claim(case.publisher, rfc8785.dumps(publication))["state"] == "claimed"
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(backup, rfc8785.dumps(backup_request))

    from mycelial.services.operator import register_configuration_recipient

    register_configuration_recipient(e.operator, network, backup_id)
    result = claims.claim(backup, rfc8785.dumps(backup_request))
    assert result["state"] == "claimed"
    assert result["recipientPrincipalId"] == str(backup_id)
    assert result["operation"] == "configuration.backup"
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(backup, rfc8785.dumps({**publication, "actionId": str(uuid4())}))
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(case.publisher, rfc8785.dumps({**backup_request, "actionId": str(uuid4())}))
    # An already registered backup principal cannot gain membership or directory
    # powers through a later broadening of its credential registration.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'network:membership:publish') WHERE principal_id=:principal"
            ),
            {"principal": backup_id},
        )
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(backup, rfc8785.dumps({**backup_request, "actionId": str(uuid4())}))
    with pytest.raises(ServiceFault, match="invalid_configuration_recipient"):
        register_configuration_recipient(e.operator, network, backup_id)


@dataclass
class BackupOidcCase:
    """Expose genuine separate backup credentials to later installed export tracers."""

    configuration: ConfigurationCase
    principal_id: UUID
    session: ServiceTokenClient
    client: ConfigurationClaimClient
    settings: ServiceSettings
    profile_file: Path


@pytest.fixture
def backup_oidc_case(
    configuration_case: ConfigurationCase,
) -> Iterator[BackupOidcCase]:
    """Provision real OIDC credentials and exact source-owner backup registration."""
    from mycelial.services.operator import register_configuration_recipient

    case = configuration_case
    e = case.environment
    backup_id = uuid4()
    name = "configuration-backup-" + backup_id.hex
    # These keys are unrelated to the network publisher's and the agent's keys.
    assertion_key = RSAKey.generate_key(2048, parameters={"kid": "backup-" + backup_id.hex})
    proof_key = ECKey.generate_key("P-256")
    registration = client_config(name, assertion_key, framework=True)
    registration["id"] = str(uuid4())
    registration["defaultClientScopes"] = ["network:configuration:claim"]
    registration["optionalClientScopes"] = []
    for mapper in registration["protocolMappers"]:
        if mapper["protocolMapper"] == "oidc-audience-mapper":
            mapper["config"]["included.custom.audience"] = PEER_AUDIENCE
    e.fixture.operator_request("POST", "/clients", registration)
    account = e.fixture.operator_request(
        "GET", f"/clients/{registration['id']}/service-account-user"
    )
    network = UUID(e.agent_settings.network_id)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,network_id) VALUES (:principal,:issuer,:subject,:client,"
                "'network_service',ARRAY['network:configuration:claim'],true,:network)"
            ),
            {
                "principal": backup_id,
                "issuer": e.fixture.issuer,
                "subject": account["id"],
                "client": name,
                "network": network,
            },
        )
    register_configuration_recipient(e.operator, network, backup_id)
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="oidc-configuration-backup-" + uuid4().hex,
        ownerId=e.agent_settings.owner_id,
        agentId=e.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": "this-backup-service-only",
            "operations": ["configuration.backup"],
            "when": {
                "all": [
                    {
                        "fact": "/recipient/networkId",
                        "op": "eq",
                        "valueType": "string",
                        "value": str(network),
                    },
                    {
                        "fact": "/recipient/principalId",
                        "op": "eq",
                        "valueType": "string",
                        "value": str(backup_id),
                    },
                ]
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    policy = PolicyStore(e.authority.store)
    reference = definition_reference(body)
    policy.register(
        case.owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    )
    with e.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one()
    policy.change(
        case.owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision,
                "kind": "policy",
                "definitionRef": reference,
                "command": "activate",
            }
        ),
    )
    # The source's ordinary agent identity continues to perform its own live
    # membership checks. Its key is never supplied to the separate backup client.
    suffix = uuid4().hex
    assertion_file = e.fixture.directory / f"backup-source-agent-key-{suffix}.json"
    proof_file = e.fixture.directory / f"backup-source-agent-proof-{suffix}.json"
    profile_file = e.fixture.directory / f"backup-source-agent-profile-{suffix}.json"
    write_private(assertion_file, json.dumps(e.fixture.service_key.as_dict(private=True)))
    write_private(proof_file, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    write_private(
        profile_file,
        json.dumps(
            {
                "version": 1,
                "networkId": e.agent_settings.network_id,
                "agentId": e.fixture.agent_id,
                "principalId": e.fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion_file),
                "proofKeyFile": str(proof_file),
            }
        ),
    )
    configured = e.agent_settings.model_copy(
        update={
            "network_origin": e.network_settings.public_origin,
            "network_issuer": e.fixture.issuer,
            "network_agent_profile": str(profile_file),
            "network_ca_file": str(e.fixture.directory / "tls.crt"),
        }
    )
    e.fixture.docker("stop", "--time", "1", e.service_container)
    e.service_container = start_service(e.fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"])
    backup_assertion = e.fixture.directory / f"backup-recipient-key-{suffix}.json"
    backup_proof = e.fixture.directory / f"backup-recipient-proof-{suffix}.json"
    backup_profile = e.fixture.directory / f"backup-recipient-profile-{suffix}.json"
    write_private(backup_assertion, json.dumps(assertion_key.as_dict(private=True)))
    write_private(backup_proof, json.dumps(proof_key.as_dict(private=True)))
    write_private(
        backup_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": configured.network_id,
                "principalId": str(backup_id),
                "issuer": e.fixture.issuer,
                "clientId": name,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(backup_assertion),
                "proofKeyFile": str(backup_proof),
                "caFile": str(e.fixture.directory / "tls.crt"),
            }
        ),
    )
    session = ServiceTokenClient(
        name,
        f"{e.fixture.issuer}/protocol/openid-connect/token",
        assertion_key,
        proof_key,
        tls=e.fixture.tls,
    )
    client = ConfigurationClaimClient(
        configured.control_origin, UUID(configured.instance_id), session, tls=e.fixture.tls
    )
    try:
        yield BackupOidcCase(case, backup_id, session, client, configured, backup_profile)
    finally:
        client.close()
        session.close()


def test_separate_backup_oidc_client_claims_only_backup_and_cannot_publish_membership(
    backup_oidc_case: BackupOidcCase,
) -> None:
    backup = backup_oidc_case
    case, e = backup.configuration, backup.configuration.environment
    client, session, configured = backup.client, backup.session, backup.settings
    result = client.claim(
        {
            **case.request,
            "actionId": str(uuid4()),
            "operation": "configuration.backup",
            "backupId": str(uuid4()),
        }
    )
    assert result["state"] == "claimed"
    assert result["recipientPrincipalId"] == str(backup.principal_id)
    assert result["configurationRef"] == case.request["configurationRef"]
    with pytest.raises(ServiceFault, match="forbidden"):
        client.claim({**case.request, "actionId": str(uuid4())})
    with pytest.raises(IdentityDenied, match="invalid_scope"):
        session.fetch_token("network:membership:publish")
    token = session.fetch_token("network:configuration:claim")
    uri = configured.control_origin + f"v1/agents/{configured.instance_id}/events"
    proof = create_dpop_proof(session.proof_key, "POST", uri, access_token=token.value)
    with httpx2.Client(verify=e.fixture.tls, trust_env=False, timeout=10) as http:
        response = http.post(
            uri,
            content=membership_event(e, "approved", 2),
            headers={
                "Authorization": "DPoP " + token.value,
                "DPoP": proof,
                "Content-Type": "application/json",
            },
        )
    assert response.status_code in {401, 403}


def test_owner_backup_approval_is_single_use_for_one_exact_oidc_copy_action(
    backup_oidc_case: BackupOidcCase,
) -> None:
    from mycelial.services.approvals import ApprovalStore

    backup = backup_oidc_case
    case, e = backup.configuration, backup.configuration.environment
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="approved-configuration-backup-" + uuid4().hex,
        ownerId=e.agent_settings.owner_id,
        agentId=e.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": "approve-this-backup-copy",
            "operations": ["configuration.backup"],
            "when": {
                "fact": "/recipient/principalId",
                "op": "eq",
                "valueType": "string",
                "value": str(backup.principal_id),
            },
            "effect": "require_approval",
            "reasonCode": "owner_policy",
        }
    ]
    policies = PolicyStore(e.authority.store)
    reference = definition_reference(body)
    policies.register(
        case.owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    )
    with e.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one()
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:approval:manage') WHERE principal_id=:owner"
            ),
            {"owner": case.owner.principal_id},
        )
    policies.change(
        case.owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision,
                "kind": "policy",
                "definitionRef": reference,
                "command": "activate",
            }
        ),
    )
    request = {
        **case.request,
        "actionId": str(uuid4()),
        "operation": "configuration.backup",
        "backupId": str(uuid4()),
    }
    pending = backup.client.claim(request)
    assert pending["state"] == "pending"
    approval_id = UUID(pending["approvalId"])
    approvals = ApprovalStore(e.authority.store)
    proposed = approvals.read(case.owner, approval_id)
    assert proposed["state"] == "pending"
    assert proposed["binding"]["actionId"] == request["actionId"]
    assert proposed["binding"]["operationKind"] == "configuration.backup"
    assert proposed["binding"]["dataSha256"] == request["configurationRef"]["sha256"]
    assert proposed["binding"]["context"] == {
        "kind": "configuration",
        "authorityAgentId": e.agent_settings.instance_id,
        "networkId": case.request["networkId"],
        "configurationRef": case.request["configurationRef"],
        "backupId": request["backupId"],
    }
    approvals.change(
        case.owner,
        approval_id,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "approvalId": str(approval_id),
                "expectedRevision": 1,
                "command": "grant",
            }
        ),
    )
    claimed = backup.client.claim(request)
    assert claimed["state"] == "claimed"
    assert claimed["claimId"] == pending["claimId"]
    consumed = approvals.read(case.owner, approval_id)
    assert consumed["state"] == "consumed"
    assert consumed["actionIntentId"] == request["actionId"]
    # Retrying the same copy is idempotent. A different copy needs a fresh owner
    # decision even though content, network and authenticated service are equal.
    repeated = backup.client.claim(request)
    assert repeated["state"] == "claimed" and repeated["claimId"] == claimed["claimId"]
    following = backup.client.claim({**request, "actionId": str(uuid4()), "backupId": str(uuid4())})
    assert following["state"] == "pending"
    assert following["approvalId"] != str(approval_id)
    assert approvals.read(case.owner, approval_id)["state"] == "consumed"
    with pytest.raises(ServiceFault, match="conflict"):
        approvals.change(
            case.owner,
            approval_id,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "approvalId": str(approval_id),
                    "expectedRevision": consumed["revision"],
                    "command": "grant",
                }
            ),
        )
