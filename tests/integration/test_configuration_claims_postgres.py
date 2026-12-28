"""Qualify owner-authorised network configuration claims with real live membership."""

from __future__ import annotations

import json
import os
import platform
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import ECKey
from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.operator import configure_retention
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault, ServiceSettings
from tests.integration.test_live_authority import Environment, environment
from tools.identity_fixture import CLIENT_ID, write_private
from tools.network_fixture import NETWORK_SERVICE_ID
from tools.recovery_action_publication_fixture import release_action_publication
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.service_fixture import start_service

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed original-owner and live network qualification",
    ),
]


@dataclass
class ConfigurationCase:
    """Share real owner registration with direct-store and actual HTTP tracers."""

    environment: Environment
    owner: AuthenticatedIdentity
    publisher: AuthenticatedIdentity
    peer: AuthenticatedIdentity
    request: dict[str, Any]


@pytest.fixture
def configuration_case(
    environment: Environment,
    request: pytest.FixtureRequest,
) -> ConfigurationCase:
    """Register exact owner content and a policy without replacing network authority."""
    e = environment
    owner_id, peer_id = uuid4(), uuid4()
    receiver = UUID(e.agent_settings.instance_id)
    network = UUID(e.agent_settings.network_id)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,owner_id,agent_id,network_id) VALUES (:owner,:issuer,"
                ":owner_subject,:owner_subject,'owner_human',"
                "ARRAY['owner:policy:manage','owner:records:read','owner:approval:manage'],"
                "true,:owner_id,:agent,:network)"
            ),
            {
                "owner": owner_id,
                "owner_subject": "configuration-owner-" + owner_id.hex,
                "issuer": e.fixture.issuer,
                "owner_id": UUID(e.agent_settings.owner_id),
                "agent": receiver,
                "network": network,
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,agent_id,network_id) VALUES (:peer,:issuer,"
                ":peer_subject,:peer_subject,'agent',"
                "ARRAY['network:configuration:claim'],true,:agent,:network)"
            ),
            {
                "peer": peer_id,
                "peer_subject": "configuration-peer-" + peer_id.hex,
                "issuer": e.fixture.issuer,
                "agent": uuid4(),
                "network": network,
            },
        )
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'network:configuration:claim') WHERE principal_id=:network_service"
            ),
            {"network_service": UUID(NETWORK_SERVICE_ID)},
        )
    owner = AuthenticatedIdentity(owner_id, receiver, "explicit-harness", "fresh")
    publisher = AuthenticatedIdentity(
        UUID(NETWORK_SERVICE_ID), receiver, "explicit-harness", "fresh"
    )
    policies = PolicyStore(e.authority.store)
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy.update(
        ownerId=e.agent_settings.owner_id,
        agentId=e.agent_settings.instance_id,
        name="configuration-publication-" + uuid4().hex,
    )
    policy["rules"] = [
        {
            "ruleId": "publish-to-this-network",
            "operations": ["configuration.publish"],
            "when": {
                "fact": "/recipient/networkId",
                "op": "eq",
                "valueType": "string",
                "value": str(network),
            },
            "effect": getattr(request, "param", "allow"),
            "reasonCode": "owner_policy",
        }
    ]
    policy_ref = definition_reference(policy)
    policies.register(
        owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": policy})
    )
    with e.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    policies.change(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision or 0,
                "kind": "policy",
                "definitionRef": policy_ref,
                "command": "activate",
            }
        ),
    )
    capability: dict[str, Any] = {
        "providerAgentId": str(receiver),
        "name": "network-configuration-claim-" + uuid4().hex,
        "version": "1",
        "description": "Synthetic owner-registered capability",
        "lastUpdatedAt": "2026-11-12T00:00:00Z",
        "decisionMetadataSchema": False,
        "inputSchema": False,
        "outputSchema": False,
        "supportedConstraints": False,
        "retrySafety": {"mode": "no_automatic_repeat"},
    }
    reference = definition_reference(capability)
    policies.register(
        owner,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "capability", "body": capability}),
    )
    claim: dict[str, Any] = {
        "actionId": str(uuid4()),
        "operation": "configuration.publish",
        "networkId": str(network),
        "configurationRef": reference,
    }
    peer = AuthenticatedIdentity(peer_id, receiver, "explicit-harness", "fresh")
    return ConfigurationCase(e, owner, publisher, peer, claim)


def test_network_claim_requires_owning_policy_exact_content_and_distinct_network_actor(
    configuration_case: ConfigurationCase,
) -> None:
    # This established compatibility seam supplies authenticated identities;
    # membership still uses the genuine network HTTP service and its OIDC client.
    from mycelial.services.configuration_claims import ConfigurationClaimStore

    case = configuration_case
    e, publisher, request = case.environment, case.publisher, case.request
    receiver = UUID(e.agent_settings.instance_id)
    reference = request["configurationRef"]
    claims = ConfigurationClaimStore(e.authority.store, e.gate)
    result = claims.claim(publisher, rfc8785.dumps(request))
    assert result["state"] == "claimed"
    assert result["authorityAgentId"] == str(receiver)
    assert result["originalOwnerId"] == e.agent_settings.owner_id
    assert result["recipientPrincipalId"] == NETWORK_SERVICE_ID
    assert result["configurationRef"] == reference
    assert "body" not in result
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(
            publisher,
            rfc8785.dumps({**request, "actionId": str(uuid4()), "networkId": str(uuid4())}),
        )
    with pytest.raises(ServiceFault, match="forbidden"):
        claims.claim(case.peer, rfc8785.dumps({**request, "actionId": str(uuid4())}))


def _network_connected_source(e: Environment) -> ServiceSettings:
    """Install the fixture network client keys for a restarted source service."""
    suffix = uuid4().hex
    assertion = e.fixture.directory / f"configuration-network-key-{suffix}.json"
    proof = e.fixture.directory / f"configuration-network-proof-{suffix}.json"
    profile = e.fixture.directory / f"configuration-network-profile-{suffix}.json"
    write_private(assertion, json.dumps(e.fixture.service_key.as_dict(private=True)))
    write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    write_private(
        profile,
        json.dumps(
            {
                "version": 1,
                "networkId": e.agent_settings.network_id,
                "agentId": e.fixture.agent_id,
                "principalId": e.fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
            }
        ),
    )
    return e.agent_settings.model_copy(
        update={
            "network_origin": e.network_settings.public_origin,
            "network_issuer": e.fixture.issuer,
            "network_agent_profile": str(profile),
            "network_ca_file": str(e.fixture.directory / "tls.crt"),
        }
    )


def test_network_claim_sdk_uses_real_network_service_oidc_and_rejects_substitution(
    configuration_case: ConfigurationCase,
) -> None:
    from mycelial.services.configuration_claim_client import ConfigurationClaimClient

    case = configuration_case
    e = case.environment
    configured = _network_connected_source(e)
    e.fixture.docker("stop", "--time", "1", e.service_container)
    e.service_container = start_service(e.fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = ConfigurationClaimClient(
        configured.control_origin,
        UUID(configured.instance_id),
        e.publisher_session,
        tls=e.fixture.tls,
    )
    try:
        result = client.claim(case.request)
        assert result["state"] == "claimed"
        assert result["recipientPrincipalId"] == NETWORK_SERVICE_ID
        assert result["configurationRef"] == case.request["configurationRef"]
        assert result["authorityAgentId"] == configured.instance_id
        assert "body" not in result
        retention = client.retention(
            {
                "networkId": case.request["networkId"],
                "configurationRef": case.request["configurationRef"],
            }
        )
        assert retention["state"] == "active"
        assert retention["originalCollectedAt"] == result["originalCollectedAt"]
        assert retention["originalDeleteBy"] == result["originalDeleteBy"]
        assert retention["deleteBy"] <= result["deleteBy"]
        assert "claimId" not in retention and "body" not in retention
        with pytest.raises(ServiceFault, match="forbidden"):
            client.claim({**case.request, "actionId": str(uuid4()), "networkId": str(uuid4())})
        with pytest.raises(ServiceFault, match="not_found"):
            client.claim(
                {
                    **case.request,
                    "actionId": str(uuid4()),
                    "configurationRef": {**case.request["configurationRef"], "sha256": "f" * 64},
                }
            )
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.claim({**case.request, "actionId": str(uuid4()), "recipientKind": "agent"})
    finally:
        client.close()


def test_retention_metadata_survives_owner_shortening_and_body_cleanup_without_copy_permission(
    configuration_case: ConfigurationCase,
) -> None:
    from mycelial.services.configuration_claims import ConfigurationClaimStore

    case = configuration_case
    e = case.environment
    claims = ConfigurationClaimStore(e.authority.store, e.gate)
    copied = claims.claim(case.publisher, rfc8785.dumps(case.request))
    lookup = {
        "networkId": case.request["networkId"],
        "configurationRef": case.request["configurationRef"],
    }
    # A denial or a stopped live-membership connection must not prevent learning
    # an authenticated deletion bound. This path never grants another copy.
    metadata = ConfigurationClaimStore(e.authority.store, None)
    initial = metadata.retention(case.publisher, rfc8785.dumps(lookup))
    assert initial["state"] == "active"
    assert initial["originalCollectedAt"] == copied["originalCollectedAt"]
    assert initial["originalDeleteBy"] == copied["originalDeleteBy"]
    shorter = e.agent_settings.model_copy(update={"configuration_retention_seconds": 1})
    try:
        with e.operator.begin() as connection:
            configure_retention(connection, shorter)
        time.sleep(1.1)
        with e.pools.ordinary.begin() as connection:
            removed = list(
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_configurations(64)")
                ).mappings()
            )
            assert any(row["removed"] for row in removed)
        expired = metadata.retention(case.publisher, rfc8785.dumps(lookup))
        assert expired["state"] == "expired"
        assert expired["authorityAgentId"] == e.agent_settings.instance_id
        assert expired["originalOwnerId"] == e.agent_settings.owner_id
        assert expired["recipientPrincipalId"] == NETWORK_SERVICE_ID
        assert expired["networkId"] == lookup["networkId"]
        assert expired["configurationRef"] == lookup["configurationRef"]
        assert expired["originalCollectedAt"] == copied["originalCollectedAt"]
        assert expired["originalDeleteBy"] == copied["originalDeleteBy"]
        assert expired["deleteBy"] < copied["deleteBy"]
        assert "body" not in expired
        with pytest.raises(ServiceFault, match="forbidden"):
            metadata.retention(case.publisher, rfc8785.dumps({**lookup, "networkId": str(uuid4())}))
        with pytest.raises(ServiceFault, match="forbidden"):
            metadata.retention(case.peer, rfc8785.dumps(lookup))
        with pytest.raises(ServiceFault, match="configuration_authority_unavailable"):
            metadata.claim(
                case.publisher, rfc8785.dumps({**case.request, "actionId": str(uuid4())})
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.agent_settings)


@pytest.mark.parametrize("configuration_case", ["require_approval"], indirect=True)
@pytest.mark.skipif(
    os.environ.get("MYCELIAL_RECOVERY_ACTION_LIFECYCLE_INTEGRATION") != "1",
    reason="requires independent action journal custody",
)
def test_copy_claim_waits_for_atomic_approval_terminal(
    configuration_case: ConfigurationCase,
) -> None:
    """Return the same approved copy claim only after its atomic proof publishes."""
    from mycelial.services.configuration_claim_client import ConfigurationClaimClient

    case = configuration_case
    e = case.environment
    settings = _network_connected_source(e)
    journal = RecoveryJournalFixture.start(authority_id=settings.instance_id)
    client = None
    captured_source = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        e.fixture.docker("stop", "--time", "1", e.service_container)
        captured_source = start_service(
            e.fixture,
            settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            action_journal=journal,
            action_publication_fault="configuration_approval_claimed",
        )
        client = ConfigurationClaimClient(
            settings.control_origin,
            UUID(settings.instance_id),
            e.publisher_session,
            tls=e.fixture.tls,
        )
        pending = client.claim(case.request)
        assert pending["state"] == "pending"
        approval = pending["approvalId"]
        with source_profile(journal, settings) as owner_volume:
            grant = collection_call(
                journal,
                owner_volume,
                {
                    "operation": "change_approval",
                    "captureAction": True,
                    "actionOnly": True,
                    "principalId": str(case.owner.principal_id),
                    "approvalId": approval,
                    "command": {
                        "commandId": str(uuid4()),
                        "approvalId": approval,
                        "expectedRevision": 1,
                        "command": "grant",
                    },
                },
            )
        assert grant.get("state") == "granted", grant
        with pytest.raises(ServiceFault) as blocked:
            client.claim(case.request)
        assert blocked.value.status == 503
        with e.operator.begin() as connection:
            claim, consumed, spent = connection.execute(
                text("""
                    SELECT c.record,a.record,a.consumed_claim_id
                    FROM control.configuration_claims c JOIN control.approvals a USING(approval_id)
                    WHERE c.claim_id=:claim
                """),
                {"claim": UUID(pending["claimId"])},
            ).one()
        assert claim["state"] == "claimed"
        assert consumed["state"] == "consumed" and str(spent) == pending["claimId"]
        assert consumed["revision"] == grant["revision"] + 1
        with pytest.raises(ServiceFault) as retry:
            client.claim(case.request)
        assert retry.value.status == 503
        release_action_publication(e.fixture, captured_source)
        accepted = client.claim(case.request)
        assert accepted == claim and client.claim(case.request) == accepted
        records = read_record_page(journal, after_sequence=0, limit=32)["records"]
        terminal = [
            record["data"]
            for entry in records
            if (record := entry["record"])["phase"] == "commit"
            and record["data"].get("plan", {}).get("operation") == "configuration_approval_claimed"
        ]
        assert len(terminal) == 1
        assert terminal[0]["approval"]["approvalId"] == approval
        assert terminal[0]["approval"]["consumedAt"] == consumed["consumedAt"]
        assert case.request["configurationRef"]["name"].encode() not in rfc8785.dumps(records)
    finally:
        if client is not None:
            client.close()
        if captured_source is not None:
            e.fixture.docker("rm", "--force", "--volumes", captured_source)
        journal.close()
