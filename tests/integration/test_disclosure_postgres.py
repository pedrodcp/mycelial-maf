"""Qualify original-content ownership and online disclosure with real authority state."""

from __future__ import annotations

import hashlib
import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from joserfc.jwk import ECKey
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.approval_client import ApprovalClient
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault, ServiceSettings
from tests.integration.test_goals_postgres import AllocationCase
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import Environment as AuthorityEnvironment
from tests.integration.test_live_authority import environment as _authority_environment
from tests.integration.test_policy_postgres import Environment as PolicyEnvironment
from tests.integration.test_policy_postgres import activate, policy
from tests.integration.test_policy_postgres import environment as _policy_environment
from tools.authority_fixture import PEER_AUDIENCE
from tools.human_fixture import AUTOMATION_SUBJECT
from tools.identity_fixture import CLIENT_ID, IdentityFixture, client_config, write_private
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = _authority_environment


policy_environment = _policy_environment

pytestmark = [
    pytest.mark.acceptance("A09", "A19", "A41", "A73"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DISCLOSURE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real original-authority disclosure qualification",
    ),
]


def test_owner_registers_exact_content_and_control_retention_consent_is_separate(
    policy_environment: PolicyEnvironment,
) -> None:
    e = policy_environment
    activate(e, policy(e))
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    origins = OriginStore(e.store.store)
    artifact = uuid4()
    data = b'{"count":4}'
    delete_by = datetime.now(UTC) + timedelta(minutes=10)
    first = origins.register_original(
        e.identity, artifact, data, classification="internal", delete_by=delete_by
    )
    assert first.origin_ref == {
        "authorityAgentId": e.settings.instance_id,
        "artifactId": str(artifact),
        "sha256": hashlib.sha256(data).hexdigest(),
        "originalOwnerId": e.settings.owner_id,
    }
    assert not first.control_retention_allowed
    assert origins.read(e.identity, artifact).data == data
    assert (
        origins.register_original(
            e.identity, artifact, data, classification="internal", delete_by=delete_by
        ).origin_ref
        == first.origin_ref
    )
    with pytest.raises(ServiceFault, match="conflict"):
        origins.register_original(
            e.identity, artifact, b'{"count":5}', classification="internal", delete_by=delete_by
        )
    consent = origins.set_consent(e.identity, artifact, expected_revision=1, allowed=True)
    assert consent["revision"] == 2 and consent["allowed"] is True
    assert origins.read(e.identity, artifact).control_retention_allowed
    with pytest.raises(ServiceFault, match="conflict"):
        origins.set_consent(e.identity, artifact, expected_revision=1, allowed=False)
    revoked = origins.set_consent(e.identity, artifact, expected_revision=2, allowed=False)
    assert (
        revoked["revision"] == 3
        and not origins.read(e.identity, artifact).control_retention_allowed
    )


@dataclass
class DisclosureEnvironment:
    case: AllocationCase
    sender: DisclosureClient
    recipient: DisclosureClient
    approvals: ApprovalClient
    policies: PolicyClient
    origins: OriginStore
    sessions: list[ServiceTokenClient]
    settings: ServiceSettings


def scope_id(e: AuthorityEnvironment, name: str) -> str:
    return realm_scope(e.fixture, name)


def realm_scope(fixture: IdentityFixture, name: str) -> str:
    scopes = fixture.operator_request("GET", "/client-scopes")
    existing = next((scope for scope in scopes if scope["name"] == name), None)
    if existing is not None:
        return str(existing["id"])
    identifier = str(uuid4())
    fixture.operator_request(
        "POST",
        "/client-scopes",
        {
            "id": identifier,
            "name": name,
            "protocol": "openid-connect",
            "attributes": {"include.in.token.scope": "true"},
        },
    )
    return identifier


def peer_runtime(
    e: AuthorityEnvironment, case: AllocationCase
) -> tuple[list[ServiceTokenClient], ServiceSettings]:
    import json

    _, _, _, peer, provider, _ = case
    scopes = ["peer:disclosure:request", "peer:disclosure:claim", "peer:disclosure:read"]
    for name in scopes:
        scope_id(e, name)
    sessions = []
    for suffix, key, identity in (
        ("sender", e.fixture.service_key, peer),
        ("recipient", e.fixture.other_key, provider),
    ):
        name = f"disclosure-{suffix}-{uuid4().hex[:8]}"
        configuration = client_config(name, key, framework=True)
        configuration["id"] = str(uuid4())
        configuration["defaultClientScopes"] = scopes
        for mapper in configuration["protocolMappers"]:
            if mapper["protocolMapper"] == "oidc-audience-mapper":
                mapper["config"]["included.custom.audience"] = PEER_AUDIENCE
        e.fixture.operator_request("POST", "/clients", configuration)
        account = e.fixture.operator_request(
            "GET", f"/clients/{configuration['id']}/service-account-user"
        )
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client,"
                    "scopes=array_cat(scopes,:scopes) WHERE principal_id=:id"
                ),
                {
                    "subject": account["id"],
                    "client": name,
                    "scopes": scopes,
                    "id": identity.principal_id,
                },
            )
        sessions.append(
            ServiceTokenClient(
                name,
                f"{e.fixture.issuer}/protocol/openid-connect/token",
                key,
                ECKey.generate_key("P-256"),
                tls=e.fixture.tls,
            )
        )
    suffix = uuid4().hex[:8]
    assertion = e.fixture.directory / f"disclosure-network-key-{suffix}.json"
    proof = e.fixture.directory / f"disclosure-network-proof-{suffix}.json"
    profile = e.fixture.directory / f"disclosure-network-profile-{suffix}.json"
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
    peer_assertion = e.fixture.directory / f"disclosure-peer-key-{suffix}.json"
    peer_proof = e.fixture.directory / f"disclosure-peer-proof-{suffix}.json"
    peer_profile = e.fixture.directory / f"disclosure-peer-profile-{suffix}.json"
    write_private(peer_assertion, json.dumps(sessions[0].assertion_key.as_dict(private=True)))
    write_private(peer_proof, json.dumps(sessions[0].proof_key.as_dict(private=True)))
    write_private(
        peer_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": e.agent_settings.network_id,
                "agentId": e.fixture.agent_id,
                "principalId": str(peer.principal_id),
                "clientId": sessions[0].client_id,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(peer_assertion),
                "proofKeyFile": str(peer_proof),
            }
        ),
    )
    configured = e.agent_settings.model_copy(
        update={
            "peer_agent_profile": str(peer_profile),
            "peer_issuer": e.fixture.issuer,
            "peer_authorities": {e.fixture.agent_id: e.agent_settings.public_origin},
            "peer_ca_file": str(e.fixture.directory / "tls.crt"),
            "network_origin": e.network_settings.public_origin,
            "network_issuer": e.fixture.issuer,
            "network_agent_profile": str(profile),
            "network_ca_file": str(e.fixture.directory / "tls.crt"),
        }
    )
    e.fixture.docker("stop", "--time", "1", e.service_container)
    e.service_container = start_service(e.fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"])
    return sessions, configured


@pytest.fixture
def disclosure_environment(allocation_case: AllocationCase) -> Iterator[DisclosureEnvironment]:
    e, _, owner, _, _, _ = allocation_case
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id"
            ),
            {"id": owner.principal_id},
        )
        connection.execute(
            text(
                "UPDATE control.principals SET principal_id=:new,scopes=array_cat(scopes,"
                "ARRAY['owner:approval:manage','owner:policy:manage','owner:artifact:manage']) "
                "WHERE principal_id IN (:old,:new)"
            ),
            {"new": UUID(AUTOMATION_SUBJECT), "old": UUID(int=304)},
        )
    owner_client = e.fixture.operator_request("GET", "/clients?clientId=owner-automation")[0]
    for name in ("owner:approval:manage", "owner:policy:manage", "owner:artifact:manage"):
        identifier = scope_id(e, name)
        e.fixture.operator_request(
            "PUT", f"/clients/{owner_client['id']}/optional-client-scopes/{identifier}"
        )
    sessions, settings = peer_runtime(e, allocation_case)
    owner_session = ServiceTokenClient(
        "owner-automation",
        f"{e.fixture.issuer}/protocol/openid-connect/token",
        e.fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=e.fixture.tls,
    )
    sessions.append(owner_session)
    clients = [
        DisclosureClient(
            e.agent_settings.public_origin,
            UUID(e.agent_settings.instance_id),
            session,
            tls=e.fixture.tls,
        )
        for session in sessions[:2]
    ]
    approvals = ApprovalClient(
        e.agent_settings.control_origin,
        UUID(e.agent_settings.instance_id),
        owner_session,
        tls=e.fixture.tls,
    )
    policies = PolicyClient(
        e.agent_settings.control_origin,
        UUID(e.agent_settings.instance_id),
        owner_session,
        tls=e.fixture.tls,
    )
    try:
        yield DisclosureEnvironment(
            allocation_case,
            clients[0],
            clients[1],
            approvals,
            policies,
            OriginStore(e.authority.store),
            sessions,
            settings,
        )
    finally:
        for client in clients:
            client.close()
        approvals.close()
        policies.close()
        for session in sessions:
            session.close()


def activate_sharing(e: DisclosureEnvironment, effect: str = "allow") -> dict[str, Any]:
    from pathlib import Path

    base = e.case[0]
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="sharing-" + uuid4().hex,
        ownerId=base.agent_settings.owner_id,
        agentId=base.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": "share",
            "operations": ["share.input"],
            "when": {
                "fact": "/data/classification",
                "op": "eq",
                "valueType": "string",
                "value": "internal",
            },
            "effect": effect,
            "reasonCode": "owner_policy",
        }
    ]
    e.policies.register("policy", body, command_id=uuid4())
    with base.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    return e.policies.change(
        "policy", definition_reference(body), revision or 0, command_id=uuid4()
    )


def registered(e: DisclosureEnvironment, *, consent: bool = True) -> RegisteredContent:
    return e.origins.register_original(
        e.case[2],
        uuid4(),
        b'{"count":4}',
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=consent,
    )


def disclosure_request(e: DisclosureEnvironment, content: RegisteredContent) -> dict[str, Any]:
    base, _, _, _, _, goal = e.case
    return {
        "transferId": str(uuid4()),
        "actionId": str(uuid4()),
        "originRef": content.origin_ref,
        "senderAgentId": base.fixture.agent_id,
        "recipientAgentId": base.fixture.second_agent_id,
        "context": {"kind": "goal", "goalRef": goal["goalRef"]},
        "dataSha256": hashlib.sha256(content.data).hexdigest(),
        "purpose": "work",
        "deleteBy": content.retention["deleteBy"],
        "completeBy": (datetime.now(UTC) + timedelta(minutes=2)).isoformat().replace("+00:00", "Z"),
    }


def test_public_original_authority_decision_and_recipient_claim_are_exact(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    data = registered(e)
    request = disclosure_request(e, data)
    proposed = e.sender.request(request)
    assert proposed["state"] == "approved" and proposed["claimState"] == "unclaimed"
    with pytest.raises(ServiceFault, match="forbidden"):
        e.sender.claim(UUID(proposed["disclosureId"]), request)
    claimed = e.recipient.claim(UUID(proposed["disclosureId"]), request)
    assert (
        claimed["claimState"] == "claimed"
        and claimed["claimedByAgentId"] == request["recipientAgentId"]
    )
    assert e.recipient.claim(UUID(proposed["disclosureId"]), request) == claimed
    assert e.sender.request(request) == claimed
    with pytest.raises(ServiceFault, match="conflict"):
        e.sender.request({**request, "purpose": "other"})


def test_owner_approval_is_consumed_by_one_exact_origin_claim(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    from mycelial.services.wire import PageRequest

    e = disclosure_environment
    activate_sharing(e, "require_approval")
    request = disclosure_request(e, registered(e))
    pending = e.sender.request(request)
    assert pending["state"] == "pending" and pending["claimState"] == "unclaimed"
    with pytest.raises(ServiceFault, match="forbidden"):
        e.recipient.claim(UUID(pending["disclosureId"]), request)
    approval = next(
        record
        for record in e.approvals.approvals(PageRequest(100))["items"]
        if record["binding"]["actionId"] == request["actionId"]
    )
    granted = e.approvals.change(
        UUID(approval["approvalId"]), approval["revision"], command="grant", command_id=uuid4()
    )
    assert granted["state"] == "granted"
    assert e.sender.read(UUID(pending["disclosureId"]))["claimState"] == "unclaimed"
    claimed = e.recipient.claim(UUID(pending["disclosureId"]), request)
    assert claimed["state"] == "approved" and claimed["claimState"] == "claimed"
    assert e.approvals.read(UUID(approval["approvalId"]))["state"] == "consumed"
    assert e.recipient.claim(UUID(pending["disclosureId"]), request) == claimed
    another = e.sender.request({**request, "actionId": str(uuid4())})
    assert another["state"] == "pending"
    with pytest.raises(ServiceFault, match="forbidden"):
        e.recipient.claim(UUID(another["disclosureId"]), another["request"])


def test_sender_cannot_supply_consent_or_change_original_authority_identity(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    content = registered(e, consent=False)
    request = disclosure_request(e, content)
    with pytest.raises(ServiceFault, match="forbidden"):
        e.sender.request(request)
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=1, allowed=True)
    for field, value in (("originalOwnerId", str(uuid4())), ("sha256", "f" * 64)):
        with pytest.raises(ServiceFault, match="forbidden"):
            e.sender.request({**request, "originRef": {**request["originRef"], field: value}})
    approved = e.sender.request(request)
    assert approved["state"] == "approved"
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=2, allowed=False)
    assert e.sender.read(UUID(approved["disclosureId"]))["state"] == "revoked"
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=3, allowed=True)
    with pytest.raises(ServiceFault, match="forbidden"):
        e.recipient.claim(UUID(approved["disclosureId"]), request)
    assert e.sender.request({**request, "actionId": str(uuid4())})["state"] == "approved"


def test_policy_change_and_expiry_never_refresh_retained_disclosure(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    import time

    e = disclosure_environment
    activate_sharing(e)
    content = registered(e)
    request = disclosure_request(e, content)
    request["completeBy"] = (
        (datetime.now(UTC) + timedelta(seconds=5)).isoformat().replace("+00:00", "Z")
    )
    record = e.sender.request(request)
    expiry = datetime.fromisoformat(record["expiresAt"])
    time.sleep(max(0, (expiry - datetime.now(UTC)).total_seconds()) + 0.03)
    with pytest.raises(ServiceFault, match="content_expired"):
        e.sender.request(request)
    with e.case[0].operator.begin() as connection:
        retained = connection.execute(
            text(
                "SELECT state,expires_at FROM control.disclosure_decisions WHERE disclosure_id=:id"
            ),
            {"id": UUID(record["disclosureId"])},
        ).one()
    assert retained.state == "expired" and retained.expires_at == expiry
    with pytest.raises(ServiceFault, match="content_expired"):
        e.recipient.claim(UUID(record["disclosureId"]), request)
    request = disclosure_request(e, content)
    permitted = e.sender.request(request)
    activate_sharing(e, "deny")
    assert e.sender.read(UUID(permitted["disclosureId"]))["state"] == "revoked"
    denied = e.sender.request({**request, "actionId": str(uuid4())})
    assert denied["state"] == "denied"
    with pytest.raises(ServiceFault, match="forbidden"):
        e.recipient.claim(UUID(denied["disclosureId"]), denied["request"])


def test_derived_content_preserves_all_origins_and_earliest_source_deletion(
    policy_environment: PolicyEnvironment,
) -> None:
    e = policy_environment
    activate(e, policy(e))
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    origins = OriginStore(e.store.store)
    first = origins.register_original(
        e.identity,
        uuid4(),
        b'{"count":4}',
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    second = origins.register_original(
        e.identity,
        uuid4(),
        b'{"count":5}',
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    derived = origins.register_derived(
        e.identity,
        uuid4(),
        b'{"total":9}',
        sources=(first.artifact_id, second.artifact_id),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=20),
        allow_minimal_control=True,
    )
    assert derived.retention["originRefs"] == [
        first.origin_ref,
        second.origin_ref,
        derived.origin_ref,
    ]
    assert derived.retention["deleteBy"] == second.retention["deleteBy"]
    assert len(derived.retention["sourceRefs"]) == len(derived.retention["sourceDeleteBy"]) == 2
    with pytest.raises(ServiceFault, match="not_found"):
        origins.register_derived(
            e.identity,
            uuid4(),
            b'{"total":9}',
            sources=(uuid4(),),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=20),
        )


def test_authenticated_preflight_claims_all_sources_and_binds_later_delivery(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    import rfc8785

    e = disclosure_environment
    activate_sharing(e)
    content = registered(e, consent=False)
    request = disclosure_request(e, content)
    request.update(
        senderAgentId=e.case[0].fixture.second_agent_id, recipientAgentId=e.case[0].fixture.agent_id
    )
    decision = {
        "disclosureId": str(uuid4()),
        "requestSha256": hashlib.sha256(rfc8785.dumps(request)).hexdigest(),
    }
    offer: dict[str, Any] = {
        "binding": {key: value for key, value in request.items() if key != "originRef"},
        "decisions": [
            {
                "originRef": content.origin_ref,
                "disclosureId": decision["disclosureId"],
                "requestSha256": decision["requestSha256"],
            }
        ],
    }
    offer["binding"]["originRefs"] = [content.origin_ref]
    # Unknown decisions and default-denied owner consent must not permanently
    # reserve this action or retain an unauthorized offer. A later authorized
    # exact decision can be offered under the original action identity.
    with pytest.raises(ServiceFault, match="not_found"):
        e.recipient.offer(offer)
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=1, allowed=True)
    decision = e.recipient.request(request)
    offer["decisions"][0].update(
        disclosureId=decision["disclosureId"], requestSha256=decision["requestSha256"]
    )
    receipt = e.recipient.offer(offer)
    assert receipt["dataSha256"] == request["dataSha256"]
    assert receipt["offerSha256"] == hashlib.sha256(rfc8785.dumps(offer)).hexdigest()
    assert e.recipient.offer(offer) == receipt
    assert (
        e.sender.read(UUID(decision["disclosureId"]))["claimedByAgentId"]
        == request["recipientAgentId"]
    )
    changed = {**offer, "binding": {**offer["binding"], "purpose": "other"}}
    with pytest.raises(ServiceFault, match="conflict"):
        e.recipient.offer(changed)
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=2, allowed=False)
    with pytest.raises(ServiceFault, match="forbidden"):
        e.recipient.offer(offer)
