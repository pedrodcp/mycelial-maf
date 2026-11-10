"""Construct fresh sender-bound credentials using the selected maintained libraries."""

from __future__ import annotations

import re
import ssl
import time
from dataclasses import dataclass, field
from typing import Protocol, cast
from urllib.parse import urlsplit
from uuid import uuid4

import httpx2

# Authlib does not publish typing; narrow this boundary instead of disabling checks.
from authlib.oauth2.rfc7523.assertion import (  # type: ignore[import-untyped]
    private_key_jwt_sign,
)
from joserfc import jwt
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri, token_hash
from mycelial.identity.models import IdentityDenied, IdentityUnavailable


class _AssertionSigner(Protocol):
    def __call__(
        self,
        key: RSAKey,
        *,
        client_id: str,
        token_endpoint: str,
        alg: str,
        claims: dict[str, str | int],
        header: dict[str, str],
    ) -> str: ...


def create_client_assertion(
    client_id: str, token_endpoint: str, key: RSAKey, *, now: int | None = None
) -> str:
    """Sign one RS256 private-key assertion with a fresh ID and at most 30s validity."""
    if (
        not isinstance(key, RSAKey)
        or not key.is_private
        or not 2048 <= key.public_key.key_size <= 4096
    ):
        raise ValueError("client_assertion_requires_typed_private_rsa_key")
    endpoint = urlsplit(token_endpoint)
    if (
        endpoint.scheme != "https"
        or not endpoint.hostname
        or endpoint.username
        or endpoint.fragment
    ):
        raise ValueError("client_assertion_requires_registered_https_endpoint")
    if not client_id or len(client_id) > 256:
        raise ValueError("invalid_registered_client")
    kid = key.get("kid")
    if not isinstance(kid, str) or not kid:
        raise ValueError("client_assertion_requires_registered_key_id")
    issued_at = int(time.time()) if now is None else now
    signer = cast(_AssertionSigner, private_key_jwt_sign)
    return signer(
        key,
        client_id=client_id,
        token_endpoint=token_endpoint,
        alg="RS256",
        claims={"iat": issued_at, "exp": issued_at + 30, "jti": uuid4().hex},
        header={"kid": kid},
    )


def create_dpop_proof(
    key: ECKey,
    method: str,
    uri: str,
    *,
    access_token: str | None = None,
    nonce: str | None = None,
    now: int | None = None,
) -> str:
    """Create a fresh ES256 proof; authorization/resource nonces are supplied separately."""
    if not isinstance(key, ECKey) or not key.is_private or key.as_dict().get("crv") != "P-256":
        raise ValueError("proof_requires_typed_private_p256_key")
    if method not in {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}:
        raise ValueError("invalid_http_method")
    claims: dict[str, str | int] = {
        "jti": uuid4().hex,
        "htm": method,
        "htu": canonical_uri(uri),
        "iat": int(time.time()) if now is None else now,
    }
    if access_token is not None:
        claims["ath"] = token_hash(access_token)
    if nonce is not None:
        if not nonce or len(nonce) > 256 or not nonce.isascii():
            raise ValueError("invalid_nonce")
        claims["nonce"] = nonce
    return jwt.encode(
        {"typ": "dpop+jwt", "alg": "ES256", "jwk": key.as_dict()},
        claims,
        key,
        algorithms=["ES256"],
    )


@dataclass(frozen=True)
class BoundAccessToken:
    """Keep token material out of default representations and logs."""

    value: str = field(repr=False)
    expires_in: int
    thumbprint: str


class ServiceTokenClient:
    """Exchange signed client assertions for DPoP-bound service tokens over verified TLS."""

    def __init__(
        self,
        client_id: str,
        token_endpoint: str,
        assertion_key: RSAKey,
        proof_key: ECKey,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Bind exact registered credentials and a separately owned DPoP key."""
        if canonical_uri(token_endpoint) != token_endpoint:
            raise ValueError("invalid_registered_token_endpoint")
        self.client_id = client_id
        self.endpoint = token_endpoint
        self.assertion_key = assertion_key
        self.proof_key = proof_key
        self._http = IdentityHttp(tls, transport)

    def close(self) -> None:
        """Release the client pool and retain no persisted credential material."""
        self._http.close()

    def fetch_token(self, scope: str, *, deadline: float | None = None) -> BoundAccessToken:
        """Retry only one explicit AS nonce challenge, with fresh credentials each time."""
        if len(scope) > 4096 or not re.fullmatch(r"[A-Za-z0-9:_-]+(?: [A-Za-z0-9:_-]+)*", scope):
            raise ValueError("invalid_requested_scopes")
        nonce = None
        for attempt in range(2):
            response = self._http.request(
                "POST",
                self.endpoint,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.client_id,
                    "scope": scope,
                    "client_assertion_type": (
                        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
                    ),
                    "client_assertion": create_client_assertion(
                        self.client_id, self.endpoint, self.assertion_key
                    ),
                },
                headers={
                    "DPoP": create_dpop_proof(self.proof_key, "POST", self.endpoint, nonce=nonce)
                },
                deadline=deadline,
            )
            if response.status == 400 and response.data.get("error") == "use_dpop_nonce":
                nonce = response.headers.get("dpop-nonce")
                if attempt or not nonce or len(nonce) > 256 or not nonce.isascii():
                    raise IdentityDenied("invalid_authorization_server_nonce")
                continue
            value = response.data.get("access_token")
            expires = response.data.get("expires_in")
            token_type = response.data.get("token_type")
            if response.status != 200:
                if response.status == 429 or response.status >= 500:
                    raise IdentityUnavailable("service_token_endpoint_unavailable")
                error = response.data.get("error")
                known_errors = {
                    "invalid_client",
                    "invalid_grant",
                    "invalid_scope",
                    "invalid_request",
                    "unauthorized_client",
                    "invalid_dpop_proof",
                }
                code = error if isinstance(error, str) and error in known_errors else "unspecified"
                description = response.data.get("error_description")
                reason = "unspecified"
                if isinstance(description, str):
                    for phrase, category in (
                        ("load public key", "public_key_unavailable"),
                        ("signature", "signature_rejected"),
                        ("audience", "audience_rejected"),
                        ("expir", "assertion_expiry_rejected"),
                        ("already used", "assertion_replayed"),
                    ):
                        if phrase in description.lower():
                            reason = category
                            break
                raise IdentityDenied(
                    f"service_token_exchange_denied_{response.status}_{code}_{reason}"
                )
            if not isinstance(token_type, str) or token_type.lower() != "dpop":
                raise IdentityDenied("service_token_scheme_downgrade")
            if type(expires) is not int or not 0 < expires <= 300:
                raise IdentityDenied("service_token_lifetime_invalid")
            if not isinstance(value, str):
                raise IdentityDenied("service_token_value_invalid")
            try:
                token_hash(value)
            except ValueError:
                raise IdentityDenied("invalid_service_token_response") from None
            return BoundAccessToken(value, expires, self.proof_key.thumbprint())
        raise IdentityDenied("service_token_exchange_denied")
