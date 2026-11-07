"""Exercise the public policy SDK and installed decision compatibility boundary."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from mycelial.policy import parse_policy_toml
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A18", "A30", "A64", "A65", "A67", "A70", "A80")


def test_policy_toml_is_strict_and_comments_preserve_semantic_identity() -> None:
    content = Path("docs/contracts/v1/policy-example.toml").read_bytes()
    policy = parse_policy_toml(content)
    assert parse_policy_toml(b"# cosmetic\n" + content) == policy
    assert policy["name"] == "explicit-disclosure"
    for invalid in (
        content + b'\nunknown = "value"',
        content.replace(b"schemaVersion = 1", b"schemaVersion = true"),
        content.replace(b"schemaVersion = 1", b"schemaVersion = 1.0"),
        content.replace(b"schemaVersion = 1", b'schemaVersion = "1"'),
        content.replace(b'"2026-11-05T12:00:00Z"', b"2026-11-05T12:00:00Z"),
        b'name = "a"\nname = "b"',
        content.replace(b'"/data/classification"', b'"/peer/claimed-permission"'),
        content.replace(b'"share.input"', b'"python:eval"'),
        content.replace(b'"internal"', b'"internal"\nhandler = "module.call"'),
        b"x=" + b"[" * 10000 + b"]" * 10000,
    ):
        with pytest.raises(ServiceFault):
            parse_policy_toml(invalid)


def test_installed_evaluator_denies_unknown_negation_and_conflicting_approval() -> None:
    from mycelial.policy import evaluate_policy

    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "restricted"}).effect
        == "deny"
    )
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "internal"}).effect
        == "require_approval"
    )
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "public"}).effect == "deny"
    )
    policy["rules"][0]["when"] = {"not": policy["rules"][0]["when"]}
    policy["rules"][0]["effect"] = "allow"
    assert evaluate_policy(policy, "share.input", {}).effect == "deny"
    assert evaluate_policy(policy, "share.input", {"/data/classification": 1}).effect == "deny"
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "internal"}).effect
        == "require_approval"
    )
    policy["rules"][0]["when"] = policy["rules"][1]["when"]
    policy["rules"][0]["effect"] = "deny"
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "internal"}).effect
        == "deny"
    )
    policy["rules"] = [policy["rules"][0]]
    policy["rules"][0]["effect"] = "allow"
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "internal"}).effect
        == "allow"
    )
    policy["customChecks"] = [{"name": "check", "version": "1", "sha256": "a" * 64}]
    assert (
        evaluate_policy(policy, "share.input", {"/data/classification": "internal"}).effect
        == "deny"
    )


def test_owner_sdk_binds_registration_receipt_and_activation_to_exact_definition() -> None:
    import hashlib
    from uuid import uuid4

    import httpx2
    import rfc8785
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.policy import definition_reference
    from mycelial.services.policy_client import PolicyClient

    agent, owner, command = uuid4(), uuid4(), uuid4()
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy.update(agentId=str(agent), ownerId=str(owner))
    reference = definition_reference(policy)
    proofs: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200,
                json={"access_token": "synthetic-access", "token_type": "DPoP", "expires_in": 300},
            )
        proofs.append(request.headers["DPoP"])
        registration: dict[str, Any] = {"commandId": str(command), "kind": "policy", "body": policy}
        return httpx2.Response(
            201,
            json={
                "receiptId": str(uuid4()),
                "commandId": str(command),
                "bodySha256": hashlib.sha256(rfc8785.dumps(registration)).hexdigest(),
                "recordedAt": "2026-11-06T12:00:00Z",
                "state": "recorded",
                "statusPath": f"/v1/owner/agents/{agent}/definitions/{reference['name']}/"
                f"{reference['version']}/{reference['sha256']}",
            },
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "publisher",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "publisher-1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = PolicyClient("https://agent.test/", agent, session, transport=transport)
    try:
        first = client.register("policy", policy, command_id=command)
        assert first["statusPath"].endswith(reference["sha256"])
        client.register("policy", policy, command_id=command)
        assert proofs[0] != proofs[1]
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.register("policy", {**policy, "schemaVersion": 1.0}, command_id=command)
        from mycelial.limits import reference_limits

        limits = reference_limits()
        limits["goalRequestUnits"] = 20.0
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.register("limits", limits, command_id=command)
        for revision in (0.0, True, "0"):
            with pytest.raises(ServiceFault, match="invalid_request"):
                client.change("policy", reference, revision, command_id=command)  # type: ignore[arg-type]
        assert len(proofs) == 2
        with pytest.raises(ServiceFault, match="invalid_service_response"):
            client.register("policy", policy, command_id=uuid4())
    finally:
        client.close()
        session.close()


def test_registered_time_membership_compares_instants_and_eager_branches_deny_missing() -> None:
    from mycelial.policy import PolicyRegistry, evaluate_policy

    registry = PolicyRegistry(frozenset({"action.execute"}), {"/when": "time", "/count": "number"})
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy["rules"] = [
        {
            "ruleId": "time",
            "operations": ["action.execute"],
            "effect": "allow",
            "reasonCode": "allowed",
            "when": {
                "fact": "/when",
                "op": "in",
                "valueType": "time",
                "value": ["2026-11-06T12:00:00Z"],
            },
        }
    ]
    assert (
        evaluate_policy(
            policy, "action.execute", {"/when": "2026-11-06T12:00:00.000Z"}, registry
        ).effect
        == "allow"
    )
    policy["rules"][0]["when"] = {
        "any": [
            policy["rules"][0]["when"],
            {"fact": "/count", "op": "eq", "valueType": "number", "value": 1},
        ]
    }
    assert (
        evaluate_policy(
            policy, "action.execute", {"/when": "2026-11-06T12:00:00Z"}, registry
        ).effect
        == "deny"
    )
    assert (
        evaluate_policy(
            policy, "action.execute", {"/when": "2026-11-06T12:00:00Z", "/count": True}, registry
        ).effect
        == "deny"
    )


def test_effective_limits_are_field_specific_and_preserve_committed_context() -> None:
    from mycelial.limits import effective_limits, permits_admission, reference_limits

    defaults = reference_limits()
    assert defaults["goalRequestUnits"] == 20
    assert defaults["completionSeconds"] == 600
    assert defaults["controlOperationReserve"] == 4
    context = {
        "goalRequestUnits": 8,
        "pendingTaskLimit": 2,
        "runningTaskLimit": 1,
        "completionSeconds": 100,
        "inputDeliverySeconds": 40,
        "replayRetentionSeconds": 180,
        "priorityDefault": 3,
        "controlOperationReserve": 99,
    }
    combined = effective_limits(defaults, [context])
    assert combined["goalRequestUnits"] == 8
    assert combined["completionSeconds"] == 100
    assert combined["replayRetentionSeconds"] == 180
    assert combined["priorityDefault"] == 1
    assert combined["controlOperationReserve"] == 4
    assert context["pendingTaskLimit"] == 2
    assert defaults["pendingTaskLimit"] == 16
    assert not permits_admission(combined, "pendingTaskLimit", committed=3)
    assert permits_admission(combined, "pendingTaskLimit", committed=1)
    with pytest.raises(ServiceFault):
        effective_limits(defaults, [{"completionSeconds": 1}])
    with pytest.raises(ServiceFault):
        effective_limits(defaults, [{"goalRequestUnits": True}])


def test_registered_definition_verification_rejects_mismatched_restored_body() -> None:
    from uuid import uuid4

    from mycelial.policy import definition_reference, verify_definition

    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    reference = definition_reference(body)
    registration = {"commandId": str(uuid4()), "kind": "policy", "body": body}
    assert verify_definition(registration, reference) == registration
    tampered = {**registration, "body": {**body, "rules": []}}
    with pytest.raises(ServiceFault, match="invalid_service_response"):
        verify_definition(tampered, reference)


def test_integer_limits_reject_float_syntax_before_semantic_canonicalisation() -> None:
    from mycelial.limits import reference_limits, validate_limits

    defaults = reference_limits()
    for name in ("goalRequestUnits", "pendingTaskLimit", "approvalSeconds"):
        with pytest.raises(ServiceFault):
            validate_limits({**defaults, name: float(defaults[name])})


def test_out_of_range_numeric_facts_fail_closed_without_raising() -> None:
    from mycelial.policy import PolicyRegistry, evaluate_policy

    registry = PolicyRegistry(frozenset({"action.execute"}), {"/count": "number"})
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy["rules"] = [
        {
            "ruleId": "count",
            "operations": ["action.execute"],
            "effect": "allow",
            "reasonCode": "allowed",
            "when": {"fact": "/count", "op": "gte", "valueType": "number", "value": 1},
        }
    ]
    for value in (10**400, float("inf"), float("nan")):
        assert (
            evaluate_policy(policy, "action.execute", {"/count": value}, registry).effect == "deny"
        )
