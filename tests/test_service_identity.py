"""Exercise the selected service identity protocol through its public boundary."""

from __future__ import annotations

import asyncio
import json
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs
from uuid import UUID

import httpx2
import pytest
from joserfc import jwt
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import create_engine

from mycelial.identity import (
    IdentityDenied,
    IssuerProfile,
    PostgresReplayStore,
    PrincipalIdentity,
    ProofUse,
    ResourceIdentity,
    ServiceTokenClient,
    ServiceVerifier,
    TrustedIssuerKeys,
    create_client_assertion,
    create_dpop_proof,
)
from tools.identity_fixture import create_tls_files

pytestmark = pytest.mark.acceptance("A58", "A59", "A63", "A81")


def test_token_exchange_cannot_reset_an_aggregate_authority_deadline() -> None:
    attempts: list[str] = []

    async def slow_issuer(request: httpx2.Request) -> httpx2.Response:
        attempts.append(request.method)
        await asyncio.sleep(1)
        return httpx2.Response(503, json={"error": "temporarily_unavailable"})

    client = ServiceTokenClient(
        "agent-a",
        "https://issuer.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "client-a-1"}),
        ECKey.generate_key("P-256"),
        transport=httpx2.MockTransport(slow_issuer),
    )
    try:
        started = time.monotonic()
        with pytest.raises(IdentityDenied):
            client.fetch_token("peer:task:read", deadline=started + 0.15)
        assert time.monotonic() - started < 0.8
        assert attempts == ["POST"]
        with pytest.raises(IdentityDenied):
            client.fetch_token("peer:task:read", deadline=started)
        assert attempts == ["POST"]
    finally:
        client.close()


def test_token_exchange_kills_stalled_resolver_within_total_deadline() -> None:
    children: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def stalled_resolver(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        # Model a libc resolver that never returns at the subprocess system boundary.
        process = await spawn(
            sys.executable,
            "-I",
            "-c",
            "import time; time.sleep(60)",
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={},
        )
        children.append(process)
        return process

    client = ServiceTokenClient(
        "agent-a",
        "https://issuer.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "client-a-1"}),
        ECKey.generate_key("P-256"),
    )
    try:
        with patch("asyncio.create_subprocess_exec", stalled_resolver):
            started = time.monotonic()
            with pytest.raises(IdentityDenied):
                client.fetch_token("peer:work:request")
            assert time.monotonic() - started < 5.8
        assert len(children) == 1
        assert children[0].returncode is not None
    finally:
        client.close()


def test_token_exchange_cancels_slow_headers_within_total_deadline(tmp_path: Path) -> None:
    tls = create_tls_files(tmp_path)
    stopped = threading.Event()
    received = threading.Event()

    class SlowHeaders(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_POST(self) -> None:
            self.close_connection = True
            self.rfile.read(int(self.headers["Content-Length"]))
            received.set()
            try:
                self.wfile.write(b"HTTP/1.1 200 OK\r\nX-Slow: ")
                self.wfile.flush()
                for _ in range(17):
                    if stopped.wait(0.4):
                        return
                    self.wfile.write(b"a")
                    self.wfile.flush()
                body = b'{"token_type":"DPoP","expires_in":300,"access_token":"synthetic-token"}'
                self.wfile.write(f"\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
                self.wfile.flush()
            except BrokenPipeError, ConnectionResetError, ssl.SSLError:
                pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHeaders)
    server.daemon_threads = True
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "tls.crt", tmp_path / "tls.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = ServiceTokenClient(
        "agent-a",
        f"https://localhost:{server.server_port}/token",
        RSAKey.generate_key(2048, parameters={"kid": "client-a-1"}),
        ECKey.generate_key("P-256"),
        tls=tls,
    )
    try:
        started = time.monotonic()
        with pytest.raises(IdentityDenied):
            client.fetch_token("peer:work:request")
        assert time.monotonic() - started < 5.8
        assert received.is_set()
    finally:
        stopped.set()
        client.close()
        server.shutdown()
        server.server_close()
        thread.join(2)


@dataclass
class ReplayBoundary:
    used: set[tuple[UUID, str, str]]

    def consume(self, use: ProofUse) -> None:
        identity = (use.receiver_id, use.thumbprint, use.proof_id)
        if identity in self.used:
            raise IdentityDenied("proof_replay")
        self.used.add(identity)


@dataclass
class IdentityCase:
    issuer_key: RSAKey
    proof_key: ECKey
    profile: IssuerProfile
    principal: PrincipalIdentity
    resource: ResourceIdentity
    keys: TrustedIssuerKeys
    verifier: ServiceVerifier

    def access(self, **changes: Any) -> str:
        claims = {
            "iss": self.profile.issuer,
            "sub": self.principal.subject,
            "azp": self.principal.client_id,
            "aud": self.resource.audience,
            "iat": 999,
            "exp": 1299,
            "jti": "access-1",
            "scope": "peer:work:request",
            "mycelial_token_use": "access",
            "cnf": {"jkt": self.proof_key.thumbprint()},
            **changes,
        }
        return jwt.encode(
            {"alg": "RS256", "kid": "issuer-1"}, claims, self.issuer_key, algorithms=["RS256"]
        )

    def proof(self, token: str, **changes: Any) -> str:
        original = create_dpop_proof(
            self.proof_key,
            "POST",
            self.resource.uri,
            access_token=token,
            nonce="resource-only",
            now=1000,
        )
        claims = jwt.decode(original, self.proof_key, algorithms=["ES256"]).claims
        return jwt.encode(
            {"alg": "ES256", "typ": "dpop+jwt", "jwk": self.proof_key.as_dict()},
            {**claims, **changes},
            self.proof_key,
            algorithms=["ES256"],
        )


@pytest.fixture
def identity_case() -> Iterator[IdentityCase]:
    issuer_key = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    proof_key = ECKey.generate_key("P-256")
    profile = IssuerProfile(
        "https://issuer.test/realm",
        "https://issuer.test/realm/certs",
        frozenset({"mycelial:peers:test", "mycelial:network:test"}),
    )
    principal = PrincipalIdentity(
        UUID(int=1),
        profile.issuer,
        "service-account-a",
        "agent-a",
        "agent",
        frozenset({"peer:work:request"}),
    )
    resource = ResourceIdentity(
        UUID(int=2),
        "https://receiver.test/messages",
        "mycelial:peers:test",
        "peer:work:request",
        frozenset({"agent"}),
    )
    transport = httpx2.MockTransport(
        lambda request: httpx2.Response(200, content=json.dumps({"keys": [issuer_key.as_dict()]}))
    )
    keys = TrustedIssuerKeys(profile, transport=transport)
    verifier = ServiceVerifier(profile, keys, ReplayBoundary(set()), clock=lambda: 1000)
    yield IdentityCase(issuer_key, proof_key, profile, principal, resource, keys, verifier)
    keys.close()


def test_client_assertions_are_short_fresh_and_bound_to_registered_client() -> None:
    key = RSAKey.generate_key(2048, parameters={"kid": "client-key-1"})
    first = create_client_assertion("agent-a", "https://issuer.test/token", key, now=1000)
    second = create_client_assertion("agent-a", "https://issuer.test/token", key, now=1000)
    decoded = jwt.decode(first, key, algorithms=["RS256"])
    assert decoded.claims["iss"] == "agent-a"
    assert decoded.claims["sub"] == "agent-a"
    assert decoded.claims["aud"] == "https://issuer.test/token"
    assert decoded.claims["iat"] == 1000
    assert decoded.claims["exp"] == 1030
    assert decoded.header["kid"] == "client-key-1"
    assert decoded.claims["jti"] != jwt.decode(second, key, algorithms=["RS256"]).claims["jti"]


def test_proofs_bind_method_uri_token_nonce_and_public_key() -> None:
    key = ECKey.generate_key("P-256")
    proof = create_dpop_proof(
        key,
        "POST",
        "https://receiver.test:443/messages?cursor=1",
        access_token="access-token",  # noqa: S106 - synthetic hash test vector
        nonce="resource-nonce",
        now=1000,
    )
    decoded = jwt.decode(proof, key, algorithms=["ES256"])
    assert decoded.header["typ"] == "dpop+jwt"
    assert "d" not in decoded.header["jwk"]
    assert decoded.claims["htm"] == "POST"
    assert decoded.claims["htu"] == "https://receiver.test/messages"
    assert decoded.claims["nonce"] == "resource-nonce"
    assert decoded.claims["iat"] == 1000
    assert decoded.claims["ath"] == "Pxa-1wifRlPl7yG_0oJNfzqq7MelmOfonFgOFgapzFI"


def test_service_verification_binds_registered_principal_and_consumes_proof() -> None:
    issuer_key = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    proof_key = ECKey.generate_key("P-256")
    profile = IssuerProfile(
        issuer="https://issuer.test/realm",
        jwks_uri="https://issuer.test/realm/certs",
        audiences=frozenset({"mycelial:peers:test"}),
    )
    principal = PrincipalIdentity(
        principal_id=UUID(int=1),
        issuer=profile.issuer,
        subject="service-account-a",
        client_id="agent-a",
        kind="agent",
        allowed_scopes=frozenset({"peer:work:request"}),
    )
    resource = ResourceIdentity(
        receiver_id=UUID(int=2),
        uri="https://receiver.test/messages",
        audience="mycelial:peers:test",
        required_scope="peer:work:request",
        allowed_kinds=frozenset({"agent"}),
    )
    transport = httpx2.MockTransport(
        lambda request: httpx2.Response(200, content=json.dumps({"keys": [issuer_key.as_dict()]}))
    )
    keys = TrustedIssuerKeys(profile, transport=transport)
    verifier = ServiceVerifier(profile, keys, ReplayBoundary(set()), clock=lambda: 1000)
    token = jwt.encode(
        {"alg": "RS256", "kid": "issuer-1"},
        {
            "iss": profile.issuer,
            "sub": principal.subject,
            "azp": principal.client_id,
            "aud": resource.audience,
            "iat": 999,
            "exp": 1299,
            "jti": "access-1",
            "scope": "peer:work:request",
            "mycelial_token_use": "access",
            "cnf": {"jkt": proof_key.thumbprint()},
        },
        issuer_key,
        algorithms=["RS256"],
    )
    proof = create_dpop_proof(
        proof_key, "POST", resource.uri, access_token=token, nonce="resource-only", now=1000
    )
    verified = verifier.verify(
        f"DPoP {token}", proof, "POST", resource, principal, nonce="resource-only"
    )
    assert verified.principal_id == UUID(int=1)
    assert verified.receiver_id == UUID(int=2)
    with pytest.raises(IdentityDenied, match="proof_replay"):
        verifier.verify(f"DPoP {token}", proof, "POST", resource, principal, nonce="resource-only")
    keys.close()


@pytest.mark.parametrize(
    "changes",
    [
        {"iss": "https://wrong-issuer.test/realm"},
        {"sub": "other-account"},
        {"azp": "other-client"},
        {"aud": "mycelial:network:test"},
        {"aud": ["mycelial:peers:test", "unregistered-api"]},
        {"mycelial_token_use": "id"},
        {"mycelial_token_use": None},
        {"cnf": {"jkt": "A" * 43}},
        {"iat": True},
        {"iat": 1006},
        {"iat": 1000, "exp": 1301},
        {"iat": 900, "exp": 995},
        {"nbf": 1006},
        {"jti": ""},
        {"scope": "owner:policy:manage"},
    ],
)
def test_signed_tokens_with_invalid_profile_claims_are_denied(
    identity_case: IdentityCase,
    changes: dict[str, Any],
) -> None:
    token = identity_case.access(**changes)
    proof = identity_case.proof(token)
    with pytest.raises(IdentityDenied):
        identity_case.verifier.verify(
            f"DPoP {token}",
            proof,
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"htm": "GET"},
        {"htu": "https://receiver.test/other-agent/messages"},
        {"htu": "https://receiver.test/messages?query=1"},
        {"ath": "wrong-hash"},
        {"nonce": "authorization-server-nonce"},
        {"iat": 934},
        {"iat": 1006},
        {"iat": True},
        {"jti": ""},
    ],
)
def test_invalid_proof_bindings_are_denied(
    identity_case: IdentityCase,
    changes: dict[str, Any],
) -> None:
    token = identity_case.access()
    proof = identity_case.proof(token, **changes)
    with pytest.raises(IdentityDenied):
        identity_case.verifier.verify(
            f"DPoP {token}",
            proof,
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )


def test_token_role_claim_cannot_promote_an_agent(identity_case: IdentityCase) -> None:
    token = identity_case.access(role="owner_human", owner="forged-owner")
    owner_resource = ResourceIdentity(
        UUID(int=3),
        "https://receiver.test/messages",
        "mycelial:peers:test",
        "peer:work:request",
        frozenset({"owner_human"}),
    )
    with pytest.raises(IdentityDenied, match="principal_not_authorised"):
        identity_case.verifier.verify(
            f"DPoP {token}",
            identity_case.proof(token),
            "POST",
            owner_resource,
            identity_case.principal,
            nonce="resource-only",
        )


@pytest.mark.parametrize("authorization", ["Bearer token", "DPoP", "Basic token"])
def test_missing_proofs_and_scheme_downgrades_are_denied(
    identity_case: IdentityCase,
    authorization: str,
) -> None:
    with pytest.raises(IdentityDenied):
        identity_case.verifier.verify(
            authorization,
            "",
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )


def test_failed_proof_does_not_consume_valid_retry(identity_case: IdentityCase) -> None:
    token = identity_case.access()
    with pytest.raises(IdentityDenied):
        identity_case.verifier.verify(
            f"DPoP {token}",
            identity_case.proof(token, jti="attempt-1", nonce="wrong"),
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )
    verified = identity_case.verifier.verify(
        f"DPoP {token}",
        identity_case.proof(token, jti="attempt-1"),
        "POST",
        identity_case.resource,
        identity_case.principal,
        nonce="resource-only",
    )
    assert verified.proof_id == "attempt-1"


def test_token_nonce_retry_uses_fresh_assertions_and_proofs() -> None:
    assertion_key = RSAKey.generate_key(2048, parameters={"kid": "registered-client-key"})
    proof_key = ECKey.generate_key("P-256")
    attempts: list[tuple[dict[str, Any], dict[str, Any]]] = []

    def issuer(request: httpx2.Request) -> httpx2.Response:
        body = parse_qs(request.content.decode())
        assertion = jwt.decode(body["client_assertion"][0], assertion_key, algorithms=["RS256"])
        proof = jwt.decode(request.headers["DPoP"], proof_key, algorithms=["ES256"])
        attempts.append((assertion.claims, proof.claims))
        if len(attempts) == 1:
            return httpx2.Response(
                400, json={"error": "use_dpop_nonce"}, headers={"DPoP-Nonce": "as-nonce"}
            )
        return httpx2.Response(
            200, json={"access_token": "access-token", "token_type": "DPoP", "expires_in": 300}
        )

    client = ServiceTokenClient(
        "agent-a",
        "https://issuer.test/token",
        assertion_key,
        proof_key,
        transport=httpx2.MockTransport(issuer),
    )
    token = client.fetch_token("peer:work:request")
    assert token.value == "access-token"
    assert attempts[0][0]["jti"] != attempts[1][0]["jti"]
    assert attempts[0][1]["jti"] != attempts[1][1]["jti"]
    assert attempts[1][1]["nonce"] == "as-nonce"
    assert "ath" not in attempts[1][1]
    client.close()


def test_required_replay_storage_has_no_in_memory_or_sqlite_fallback() -> None:
    engine = create_engine("sqlite://")
    with pytest.raises(ValueError, match="postgresql_replay_storage_required"):
        PostgresReplayStore(engine)
    engine.dispose()


@pytest.mark.parametrize("token_type", [None, 1, [], "Bearer"])
def test_malformed_token_response_and_bearer_downgrade_are_safe_denials(token_type: Any) -> None:
    key = RSAKey.generate_key(2048, parameters={"kid": "client-1"})
    transport = httpx2.MockTransport(
        lambda request: httpx2.Response(
            200,
            json={"access_token": "synthetic-token", "token_type": token_type, "expires_in": 300},
        )
    )
    client = ServiceTokenClient(
        "agent-a",
        "https://issuer.test/token",
        key,
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    try:
        with pytest.raises(IdentityDenied):
            client.fetch_token("peer:work:request")
    finally:
        client.close()


def test_known_proof_compromise_blocks_old_key_but_preserves_rotated_identity(
    identity_case: IdentityCase,
) -> None:
    old_token = identity_case.access()
    identity_case.verifier.revoke_proof_key(identity_case.proof_key.thumbprint())
    with pytest.raises(IdentityDenied, match="proof_key_revoked"):
        identity_case.verifier.verify(
            f"DPoP {old_token}",
            identity_case.proof(old_token),
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )
    identity_case.proof_key = ECKey.generate_key("P-256")
    fresh_token = identity_case.access()
    verified = identity_case.verifier.verify(
        f"DPoP {fresh_token}",
        identity_case.proof(fresh_token),
        "POST",
        identity_case.resource,
        identity_case.principal,
        nonce="resource-only",
    )
    assert verified.principal_id == UUID(int=1)


def test_issuer_refresh_is_bounded_across_unknown_keys_rotation_and_outage() -> None:
    first = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    second = RSAKey.generate_key(2048, parameters={"kid": "issuer-2"})
    clock = [0.0]
    requests: list[str] = []
    published = [first.as_dict()]
    available = [True]

    def source(request: httpx2.Request) -> httpx2.Response:
        requests.append(str(request.url))
        if not available[0]:
            return httpx2.Response(503, json={"error": "unavailable"})
        return httpx2.Response(200, json={"keys": published})

    profile = IssuerProfile(
        "https://issuer.test/realm", "https://issuer.test/realm/certs", frozenset({"api"})
    )
    keys = TrustedIssuerKeys(
        profile, transport=httpx2.MockTransport(source), clock=lambda: clock[0]
    )
    try:
        assert keys.get("issuer-1").thumbprint() == first.thumbprint()
        for index in range(20):
            with pytest.raises(IdentityDenied):
                keys.get(f"unknown-{index}")
        assert requests == ["https://issuer.test/realm/certs"]
        published.append(second.as_dict())
        clock[0] = 60
        assert keys.get("issuer-2").thumbprint() == second.thumbprint()
        keys.revoke("issuer-1")
        with pytest.raises(IdentityDenied, match="issuer_key_revoked"):
            keys.get("issuer-1")
        available[0] = False
        clock[0] = 120
        assert keys.get("issuer-2").thumbprint() == second.thumbprint()
        clock[0] = 360
        with pytest.raises(IdentityDenied):
            keys.get("issuer-2")
        assert len(requests) == 4
    finally:
        keys.close()


def test_keycloak_dpop_confirmation_is_projected_without_granting_other_methods(
    identity_case: IdentityCase,
) -> None:
    token = identity_case.access(
        cnf={"jkt": identity_case.proof_key.thumbprint(), "kc-jkt-type": "DPoP"}
    )
    verified = identity_case.verifier.verify(
        f"DPoP {token}",
        identity_case.proof(token),
        "POST",
        identity_case.resource,
        identity_case.principal,
        nonce="resource-only",
    )
    assert verified.principal_id == UUID(int=1)
    wrong_method = identity_case.access(
        cnf={"jkt": identity_case.proof_key.thumbprint(), "kc-jkt-type": "other"}
    )
    with pytest.raises(IdentityDenied):
        identity_case.verifier.verify(
            f"DPoP {wrong_method}",
            identity_case.proof(wrong_method),
            "POST",
            identity_case.resource,
            identity_case.principal,
            nonce="resource-only",
        )


def test_no_changed_signature_header_or_proof_passes_the_verifier(
    identity_case: IdentityCase,
) -> None:
    """Only one part of a valid sign-in is wrong in each attack."""
    from tools.hostile_tokens import attacks, changed_proof

    case, token = identity_case, identity_case.access()
    passed, refused = [], 0
    for name, build in attacks(
        token,
        case.proof_key,
        case.issuer_key,
        "POST",
        case.resource.uri,
        other_uri="https://another-receiver.test/messages",
        now=1000,
        nonce="resource-only",
    ).items():
        headers = dict(build())
        try:
            case.verifier.verify(
                headers.get("Authorization", ""),
                headers.get("DPoP", ""),
                "POST",
                case.resource,
                case.principal,
                nonce="resource-only",
            )
            passed.append(name)
        except IdentityDenied:
            refused += 1
    assert passed == [] and refused >= 35
    # The unchanged sign-in still passes, so each refusal has the right cause.
    case.verifier.verify(
        f"DPoP {token}",
        changed_proof(case.proof(token), case.proof_key, {}),
        "POST",
        case.resource,
        case.principal,
        nonce="resource-only",
    )
