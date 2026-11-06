"""Qualify real Keycloak service tokens against the pinned PostgreSQL replay store."""

from __future__ import annotations

import json
import multiprocessing
import os
import ssl
import time
from collections.abc import Iterator
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import httpx2
import psycopg
import pytest
from joserfc import jwt
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import URL, create_engine

from mycelial.identity import (
    IdentityDenied,
    IssuerProfile,
    PostgresReplayStore,
    PrincipalIdentity,
    ResourceIdentity,
    ServiceTokenClient,
    ServiceVerifier,
    TrustedIssuerKeys,
    create_client_assertion,
    create_dpop_proof,
)
from tools.identity_fixture import (
    AUDIENCE,
    CLIENT_ID,
    CLIENT_UUID,
    SCOPE,
    SUBJECT,
    IdentityFixture,
)

pytestmark = [
    pytest.mark.acceptance("A58", "A59", "A63", "A81"),
    pytest.mark.identity_integration,
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_IDENTITY_INTEGRATION") != "1",
        reason="real Linux Keycloak/PostgreSQL fixture is opt-in",
    ),
]


@pytest.fixture(scope="module")
def issuer_fixture() -> Iterator[IdentityFixture]:
    fixture = IdentityFixture.start()
    yield fixture
    fixture.close()


def test_real_service_tokens_are_sender_bound_and_verified(issuer_fixture: IdentityFixture) -> None:
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{issuer_fixture.issuer}/protocol/openid-connect/token",
        issuer_fixture.service_key,
        proof_key,
        tls=issuer_fixture.tls,
    )
    token = client.fetch_token(SCOPE)
    profile = IssuerProfile(
        issuer_fixture.issuer,
        f"{issuer_fixture.issuer}/protocol/openid-connect/certs",
        frozenset({AUDIENCE}),
    )
    principal = PrincipalIdentity(
        UUID(int=1), profile.issuer, SUBJECT, CLIENT_ID, "agent", frozenset({SCOPE})
    )
    resource = ResourceIdentity(
        UUID(int=2), "https://receiver.example.test/messages", AUDIENCE, SCOPE, frozenset({"agent"})
    )
    keys = TrustedIssuerKeys(profile, tls=issuer_fixture.tls)
    engine = issuer_fixture.replay_engine()
    try:
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))
        proof = create_dpop_proof(
            proof_key, "POST", resource.uri, access_token=token.value, nonce="resource-nonce"
        )
        result = verifier.verify(
            f"DPoP {token.value}", proof, "POST", resource, principal, nonce="resource-nonce"
        )
        assert result.principal_id == UUID(int=1)
        with pytest.raises(IdentityDenied, match="proof_replay"):
            verifier.verify(
                f"DPoP {token.value}", proof, "POST", resource, principal, nonce="resource-nonce"
            )
    finally:
        keys.close()
        client.close()
        engine.dispose()


def records(fixture: IdentityFixture) -> tuple[IssuerProfile, PrincipalIdentity, ResourceIdentity]:
    profile = IssuerProfile(
        fixture.issuer, f"{fixture.issuer}/protocol/openid-connect/certs", frozenset({AUDIENCE})
    )
    principal = PrincipalIdentity(
        UUID(int=1), profile.issuer, SUBJECT, CLIENT_ID, "agent", frozenset({SCOPE})
    )
    resource = ResourceIdentity(
        UUID(int=2), "https://receiver.example.test/messages", AUDIENCE, SCOPE, frozenset({"agent"})
    )
    return profile, principal, resource


def verifier_process(
    queue: Any,
    url: URL,
    ca_file: str,
    profile: IssuerProfile,
    principal: PrincipalIdentity,
    resource: ResourceIdentity,
    token: str,
    proof: str,
) -> None:
    engine = create_engine(
        url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=1,
        connect_args={
            "connect_timeout": 2,
            "options": "-c statement_timeout=1000 -c lock_timeout=1000",
        },
    )
    keys = TrustedIssuerKeys(profile, tls=ssl.create_default_context(cafile=ca_file))
    try:
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))
        verifier.verify(f"DPoP {token}", proof, "POST", resource, principal, nonce="resource-nonce")
        queue.put("allowed")
    except IdentityDenied as error:
        queue.put(str(error))
    finally:
        keys.close()
        engine.dispose()


def test_replay_race_across_verifier_processes_and_restart(issuer_fixture: IdentityFixture) -> None:
    profile, principal, resource = records(issuer_fixture)
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{profile.issuer}/protocol/openid-connect/token",
        issuer_fixture.service_key,
        proof_key,
        tls=issuer_fixture.tls,
    )
    try:
        token = client.fetch_token(SCOPE)
        proof = create_dpop_proof(
            proof_key, "POST", resource.uri, access_token=token.value, nonce="resource-nonce"
        )
        context = multiprocessing.get_context("spawn")
        queue = context.Queue()
        arguments = (
            queue,
            issuer_fixture.replay_url(),
            str(issuer_fixture.directory / "tls.crt"),
            profile,
            principal,
            resource,
            token.value,
            proof,
        )
        processes = [context.Process(target=verifier_process, args=arguments) for _ in range(2)]
        for process in processes:
            process.start()
        for process in processes:
            process.join(20)
            if process.is_alive():
                process.kill()
                process.join(5)
                pytest.fail("verifier_process_timeout")
            assert process.exitcode == 0
        assert sorted([queue.get(timeout=2), queue.get(timeout=2)]) == ["allowed", "proof_replay"]
        restarted = context.Process(target=verifier_process, args=arguments)
        restarted.start()
        restarted.join(20)
        if restarted.is_alive():
            restarted.kill()
            restarted.join(5)
            pytest.fail("restarted_verifier_timeout")
        assert restarted.exitcode == 0
        assert queue.get(timeout=2) == "proof_replay"
        queue.close()
        queue.join_thread()
    finally:
        client.close()


@pytest.mark.parametrize("binding", ["scheme", "method", "uri", "nonce", "token", "key", "role"])
def test_real_token_cannot_cross_its_proof_or_resource_bindings(
    issuer_fixture: IdentityFixture, binding: str
) -> None:
    profile, principal, resource = records(issuer_fixture)
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{profile.issuer}/protocol/openid-connect/token",
        issuer_fixture.service_key,
        proof_key,
        tls=issuer_fixture.tls,
    )
    keys = TrustedIssuerKeys(profile, tls=issuer_fixture.tls)
    engine = issuer_fixture.replay_engine()
    try:
        token = client.fetch_token(SCOPE)
        proof = create_dpop_proof(
            ECKey.generate_key("P-256") if binding == "key" else proof_key,
            "GET" if binding == "method" else "POST",
            "https://other.example.test/messages" if binding == "uri" else resource.uri,
            access_token="another-access-token" if binding == "token" else token.value,
            nonce="wrong-nonce" if binding == "nonce" else "resource-nonce",
        )
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))
        with pytest.raises(IdentityDenied):
            verifier.verify(
                f"{'Bearer' if binding == 'scheme' else 'DPoP'} {token.value}",
                proof,
                "POST",
                replace(resource, allowed_kinds=frozenset({"owner_service"}))
                if binding == "role"
                else resource,
                principal,
                nonce="resource-nonce",
            )
    finally:
        keys.close()
        client.close()
        engine.dispose()


def test_issuer_requires_dpop_and_short_single_use_private_assertions(
    issuer_fixture: IdentityFixture,
) -> None:
    endpoint = f"{issuer_fixture.issuer}/protocol/openid-connect/token"
    key = ECKey.generate_key("P-256")
    assertion = create_client_assertion(CLIENT_ID, endpoint, issuer_fixture.service_key)
    body = {
        "grant_type": "client_credentials",
        "client_id": CLIENT_ID,
        "scope": SCOPE,
        "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        "client_assertion": assertion,
    }
    with httpx2.Client(verify=issuer_fixture.tls, trust_env=False, timeout=5) as client:
        missing_proof = client.post(endpoint, data=body)
        assert missing_proof.status_code == 400
        assert missing_proof.json().get("error") in {"invalid_request", "invalid_dpop_proof"}
        body["client_assertion"] = create_client_assertion(
            CLIENT_ID, endpoint, issuer_fixture.service_key
        )
        first = client.post(
            endpoint, data=body, headers={"DPoP": create_dpop_proof(key, "POST", endpoint)}
        )
        assert first.status_code == 200
        replayed = client.post(
            endpoint, data=body, headers={"DPoP": create_dpop_proof(key, "POST", endpoint)}
        )
        assert replayed.status_code in {400, 401}
        assert replayed.json().get("error") == "invalid_client"
        now = int(time.time())
        body["client_assertion"] = jwt.encode(
            {"alg": "RS256", "kid": "client-a-1"},
            {
                "iss": CLIENT_ID,
                "sub": CLIENT_ID,
                "aud": endpoint,
                "iat": now,
                "exp": now + 301,
                "jti": "too-long-assertion",
            },
            issuer_fixture.service_key,
            algorithms=["RS256"],
        )
        too_long = client.post(
            endpoint, data=body, headers={"DPoP": create_dpop_proof(key, "POST", endpoint)}
        )
        assert too_long.status_code in {400, 401}
        assert too_long.json().get("error") == "invalid_client"


@pytest.mark.parametrize(
    "case",
    [
        "31-second-lifetime",
        "future",
        "expired",
        "missing-iat",
        "empty-jti",
        "wrong-issuer",
        "realm-audience",
        "multiple-audiences",
        "wrong-key",
        "wrong-client",
    ],
)
def test_real_issuer_rejects_invalid_assertion_profiles(
    issuer_fixture: IdentityFixture, case: str
) -> None:
    endpoint = f"{issuer_fixture.issuer}/protocol/openid-connect/token"
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": CLIENT_ID,
        "sub": CLIENT_ID,
        "aud": endpoint,
        "iat": now,
        "exp": now + 30,
        "jti": uuid4().hex,
    }
    changes: dict[str, dict[str, Any]] = {
        "31-second-lifetime": {"exp": now + 31},
        "future": {"iat": now + 30, "exp": now + 60},
        "expired": {"iat": now - 40, "exp": now - 10},
        "empty-jti": {"jti": ""},
        "wrong-issuer": {"iss": "unregistered-client"},
        "realm-audience": {"aud": issuer_fixture.issuer},
        "multiple-audiences": {"aud": [endpoint]},
    }
    claims.update(changes.get(case, {}))
    if case == "missing-iat":
        del claims["iat"]
    signing_key = (
        RSAKey.generate_key(2048, parameters={"kid": "client-a-1"})
        if case == "wrong-key"
        else issuer_fixture.service_key
    )
    assertion = jwt.encode(
        {"alg": "RS256", "kid": "client-a-1"}, claims, signing_key, algorithms=["RS256"]
    )
    with httpx2.Client(verify=issuer_fixture.tls, trust_env=False, timeout=5) as client:
        response = client.post(
            endpoint,
            data={
                "grant_type": "client_credentials",
                "scope": SCOPE,
                "client_id": "fixture-operator" if case == "wrong-client" else CLIENT_ID,
                "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                "client_assertion": assertion,
            },
            headers={"DPoP": create_dpop_proof(ECKey.generate_key("P-256"), "POST", endpoint)},
        )
        assert response.status_code in {400, 401}
        assert response.json().get("error") == "invalid_client"


def test_real_client_and_proof_rotation_preserves_registered_principal(
    issuer_fixture: IdentityFixture,
) -> None:
    profile, principal, resource = records(issuer_fixture)
    old_config = issuer_fixture.operator_request("GET", f"/clients/{CLIENT_UUID}")
    rotated = RSAKey.generate_key(2048, parameters={"kid": "client-a-rotated"})
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{profile.issuer}/protocol/openid-connect/token",
        rotated,
        proof_key,
        tls=issuer_fixture.tls,
    )
    keys = TrustedIssuerKeys(profile, tls=issuer_fixture.tls)
    engine = issuer_fixture.replay_engine()
    try:
        updated = {**old_config, "attributes": {**old_config["attributes"]}}
        updated["attributes"]["jwks.string"] = json.dumps(
            {
                "keys": [
                    issuer_fixture.service_key.as_dict(alg="RS256", use="sig"),
                    rotated.as_dict(alg="RS256", use="sig"),
                ]
            }
        )
        issuer_fixture.operator_request("PUT", f"/clients/{CLIENT_UUID}", updated)
        token = client.fetch_token(SCOPE)
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))
        result = verifier.verify(
            f"DPoP {token.value}",
            create_dpop_proof(
                proof_key, "POST", resource.uri, access_token=token.value, nonce="resource-nonce"
            ),
            "POST",
            resource,
            principal,
            nonce="resource-nonce",
        )
        assert result.principal_id == principal.principal_id
        verifier.revoke_proof_key(proof_key.thumbprint())
        with pytest.raises(IdentityDenied, match="proof_key_revoked"):
            verifier.verify(
                f"DPoP {token.value}",
                create_dpop_proof(
                    proof_key,
                    "POST",
                    resource.uri,
                    access_token=token.value,
                    nonce="resource-nonce",
                ),
                "POST",
                resource,
                principal,
                nonce="resource-nonce",
            )
    finally:
        issuer_fixture.operator_request("PUT", f"/clients/{CLIENT_UUID}", old_config)
        keys.close()
        client.close()
        engine.dispose()


def test_real_issuer_rotation_keeps_overlap_and_honours_compromise(
    issuer_fixture: IdentityFixture,
) -> None:
    profile, principal, resource = records(issuer_fixture)
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{profile.issuer}/protocol/openid-connect/token",
        issuer_fixture.service_key,
        proof_key,
        tls=issuer_fixture.tls,
    )
    clock = [0.0]
    keys = TrustedIssuerKeys(profile, tls=issuer_fixture.tls, clock=lambda: clock[0])
    engine = issuer_fixture.replay_engine()
    component_id = None
    try:
        before = issuer_fixture.operator_request("GET", "/keys")["active"]["RS256"]
        old_token = client.fetch_token(SCOPE)
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))

        def verify(token: str) -> UUID:
            proof = create_dpop_proof(
                proof_key, "POST", resource.uri, access_token=token, nonce="resource-nonce"
            )
            return verifier.verify(
                f"DPoP {token}", proof, "POST", resource, principal, nonce="resource-nonce"
            ).principal_id

        verified_principal = verify(old_token.value)
        assert verified_principal == principal.principal_id
        realm = issuer_fixture.operator_request("GET", "")
        component_name = f"rotation-{uuid4().hex}"
        issuer_fixture.operator_request(
            "POST",
            "/components",
            {
                "name": component_name,
                "parentId": realm["id"],
                "providerId": "rsa-generated",
                "providerType": "org.keycloak.keys.KeyProvider",
                "config": {
                    "priority": ["200"],
                    "enabled": ["true"],
                    "active": ["true"],
                    "algorithm": ["RS256"],
                    "keySize": ["2048"],
                },
            },
        )
        components = issuer_fixture.operator_request("GET", f"/components?name={component_name}")
        component_id = next(item["id"] for item in components if item["name"] == component_name)
        after = issuer_fixture.operator_request("GET", "/keys")["active"]["RS256"]
        assert after != before
        new_token = client.fetch_token(SCOPE)
        # The real issuer rotates; a controllable monotonic cache clock avoids a 60s sleep.
        clock[0] = 60
        verified_principal = verify(new_token.value)
        assert verified_principal == principal.principal_id
        overlap_principal = verify(old_token.value)
        assert overlap_principal == principal.principal_id
        keys.revoke(before)
        with pytest.raises(IdentityDenied, match="issuer_key_revoked"):
            verify(old_token.value)
        uncompromised_principal = verify(new_token.value)
        assert uncompromised_principal == principal.principal_id
    finally:
        if component_id is not None:
            issuer_fixture.operator_request("DELETE", f"/components/{component_id}")
        keys.close()
        client.close()
        engine.dispose()


def test_database_outage_denies_calls_and_restart_preserves_consumption(
    issuer_fixture: IdentityFixture,
) -> None:
    # Run this shared-server fault last: Keycloak's own pool also loses connections.
    # This scenario qualifies replay recovery, not the issuer's reconnect strategy.
    profile, principal, resource = records(issuer_fixture)
    proof_key = ECKey.generate_key("P-256")
    client = ServiceTokenClient(
        CLIENT_ID,
        f"{profile.issuer}/protocol/openid-connect/token",
        issuer_fixture.service_key,
        proof_key,
        tls=issuer_fixture.tls,
    )
    keys = TrustedIssuerKeys(profile, tls=issuer_fixture.tls)
    engine = issuer_fixture.replay_engine()
    database = issuer_fixture.containers[0]
    try:
        token = client.fetch_token(SCOPE)
        verifier = ServiceVerifier(profile, keys, PostgresReplayStore(engine))
        consumed = create_dpop_proof(
            proof_key, "POST", resource.uri, access_token=token.value, nonce="resource-nonce"
        )
        original = verifier.verify(
            f"DPoP {token.value}", consumed, "POST", resource, principal, nonce="resource-nonce"
        )
        issuer_fixture.docker("stop", "--time", "1", database)
        try:
            with pytest.raises(IdentityDenied, match="replay_store_unavailable"):
                verifier.verify(
                    f"DPoP {token.value}",
                    create_dpop_proof(
                        proof_key,
                        "POST",
                        resource.uri,
                        access_token=token.value,
                        nonce="resource-nonce",
                    ),
                    "POST",
                    resource,
                    principal,
                    nonce="resource-nonce",
                )
        finally:
            issuer_fixture.docker("start", database)
        deadline = time.monotonic() + 20
        while True:
            try:
                with issuer_fixture.connect():
                    break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    pytest.fail("restarted_database_not_ready")
                time.sleep(0.2)
        with pytest.raises(IdentityDenied, match="proof_replay"):
            verifier.verify(
                f"DPoP {token.value}", consumed, "POST", resource, principal, nonce="resource-nonce"
            )
        retry = verifier.verify(
            f"DPoP {token.value}",
            create_dpop_proof(
                proof_key, "POST", resource.uri, access_token=token.value, nonce="resource-nonce"
            ),
            "POST",
            resource,
            principal,
            nonce="resource-nonce",
        )
        assert retry.principal_id == original.principal_id
        assert retry.receiver_id == original.receiver_id
        assert retry.token_id == original.token_id
        assert retry.proof_id != original.proof_id
    finally:
        keys.close()
        client.close()
        engine.dispose()
