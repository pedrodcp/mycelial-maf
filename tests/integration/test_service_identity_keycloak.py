"""Qualify real Keycloak service tokens against the pinned PostgreSQL replay store."""

from __future__ import annotations

import os
from collections.abc import Iterator
from uuid import UUID

import pytest
from joserfc.jwk import ECKey

from mycelial.identity import (
    IssuerProfile,
    PostgresReplayStore,
    PrincipalIdentity,
    ResourceIdentity,
    ServiceTokenClient,
    ServiceVerifier,
    TrustedIssuerKeys,
    create_dpop_proof,
)
from tools.identity_fixture import AUDIENCE, CLIENT_ID, SCOPE, SUBJECT, IdentityFixture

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
    finally:
        keys.close()
        client.close()
        engine.dispose()
