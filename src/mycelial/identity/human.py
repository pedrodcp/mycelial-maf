"""Native browser PKCE login for exactly registered human management principals."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import ssl
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, cast
from urllib.parse import parse_qsl, urlencode, urlsplit

import httpx2
from authlib.oauth2.rfc7636 import create_s256_code_challenge  # type: ignore[import-untyped]
from joserfc.jwk import ECKey

from mycelial.identity._http import IdentityHttp
from mycelial.identity._human_tokens import validate_tokens
from mycelial.identity._wire import canonical_uri, load_object, token_hash
from mycelial.identity.client import BoundAccessToken, create_dpop_proof
from mycelial.identity.keys import TrustedIssuerKeys
from mycelial.identity.models import (
    IdentityDenied,
    IdentityUnavailable,
    IssuerProfile,
    PrincipalIdentity,
)
from mycelial.identity.storage import EphemeralCredentials, NativeCredentials


class _Challenge(Protocol):
    def __call__(self, verifier: str) -> str: ...


@dataclass(frozen=True)
class ManagementProfile:
    """Use operator-provisioned identity and endpoints, never callback discovery."""

    issuer: IssuerProfile
    principal: PrincipalIdentity
    authorization_endpoint: str
    token_endpoint: str
    revocation_endpoint: str
    scopes: frozenset[str]

    def __post_init__(self) -> None:
        """Reject service principals and scope escalation before opening a browser."""
        if (
            self.principal.issuer != self.issuer.issuer
            or self.principal.kind not in {"owner_human", "network_admin"}
            or not self.principal.enabled
            or "openid" not in self.scopes
            or not self.scopes <= self.principal.allowed_scopes
        ):
            raise ValueError("invalid_human_management_profile")
        for endpoint in (
            self.authorization_endpoint,
            self.token_endpoint,
            self.revocation_endpoint,
        ):
            if canonical_uri(endpoint) != endpoint:
                raise ValueError("invalid_management_endpoint")

    @property
    def binding(self) -> str:
        """Return the stable native-credential account for this exact authority profile."""
        value = [
            self.issuer.issuer,
            self.issuer.jwks_uri,
            sorted(self.issuer.audiences),
            str(self.principal.principal_id),
            self.principal.subject,
            self.principal.client_id,
            self.principal.kind,
            self.authorization_endpoint,
            self.token_endpoint,
            self.revocation_endpoint,
            sorted(self.scopes),
        ]
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


@dataclass(repr=False)
class LoginAttempt:
    """Retain one short-lived PKCE transaction; its URL and secrets are never logged."""

    authorization_url: str
    redirect_uri: str
    verifier: str = field(repr=False)
    state: str = field(repr=False)
    nonce: str = field(repr=False)
    proof_key: ECKey = field(repr=False)
    deadline: float
    used: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    owner: object = field(default_factory=object, repr=False)


class HumanLogin:
    """Own a browser transaction and session without collecting IdP passwords."""

    def __init__(
        self,
        profile: ManagementProfile,
        keys: TrustedIssuerKeys,
        credentials: EphemeralCredentials | NativeCredentials,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Require an explicit credential mode and already trusted signing-key source."""
        if type(credentials) not in {EphemeralCredentials, NativeCredentials}:
            raise ValueError("explicit_approved_credential_storage_required")
        self.profile = profile
        self.keys = keys
        self.credentials = credentials
        self._http = IdentityHttp(tls, transport)
        self._owner = object()
        if isinstance(credentials, NativeCredentials) and credentials.account != self.binding:
            self._http.close()
            raise ValueError("credential_account_profile_mismatch")

    def begin(self, redirect_uri: str) -> LoginAttempt:
        """Create independent state, nonce, S256 verifier and a per-session P-256 key."""
        parsed = urlsplit(redirect_uri)
        if (
            parsed.scheme != "http"
            or parsed.hostname != "127.0.0.1"
            or not parsed.port
            or parsed.path != "/callback"
            or parsed.query
            or parsed.fragment
            or parsed.username is not None
        ):
            raise ValueError("registered_ipv4_loopback_redirect_required")
        verifier, state, nonce = (secrets.token_urlsafe(32) for _ in range(3))
        key = ECKey.generate_key("P-256")
        query = urlencode(
            {
                "client_id": self.profile.principal.client_id,
                "redirect_uri": redirect_uri,
                "response_type": "code",
                "response_mode": "query",
                "scope": " ".join(sorted(self.profile.scopes)),
                "state": state,
                "nonce": nonce,
                "code_challenge": cast(_Challenge, create_s256_code_challenge)(verifier),
                "code_challenge_method": "S256",
                "acr_values": "mycelial:mfa",
                "dpop_jkt": key.thumbprint(),
            }
        )
        attempt = LoginAttempt(
            f"{self.profile.authorization_endpoint}?{query}",
            redirect_uri,
            verifier,
            state,
            nonce,
            key,
            time.monotonic() + 180,
        )

        attempt.owner = self._owner
        return attempt

    def complete(self, attempt: LoginAttempt, callback_url: str) -> BoundAccessToken:
        """Consume one matching callback and persist only a fully validated session."""
        with attempt.lock:
            if (
                attempt.owner is not self._owner
                or attempt.used
                or time.monotonic() >= attempt.deadline
            ):
                raise IdentityDenied("login_attempt_expired_or_consumed")
            attempt.used = True
        try:
            if (
                len(callback_url) > 8192
                or not callback_url.isascii()
                or re.search(r"%(?![0-9a-fA-F]{2})", callback_url)
            ):
                raise ValueError
            parsed = urlsplit(callback_url)
            if parsed.fragment or parsed._replace(query="").geturl() != attempt.redirect_uri:
                raise ValueError
            pairs = parse_qsl(
                parsed.query,
                strict_parsing=True,
                max_num_fields=8,
                keep_blank_values=True,
                errors="strict",
            )
            parameters = dict(pairs)
            if (
                len(pairs) != len(parameters)
                or set(parameters) - {"code", "state", "iss", "session_state"}
                or not parameters.get("state", "").isascii()
                or not hmac.compare_digest(parameters.get("state", ""), attempt.state)
                or parameters.get("iss") != self.profile.issuer.issuer
                or not 1 <= len(parameters.get("code", "")) <= 4096
            ):
                raise ValueError
        except ValueError, UnicodeError:
            raise IdentityDenied("login_callback_rejected") from None
        with self.credentials.locked():
            if self.credentials.read() is not None:
                raise IdentityDenied("existing_session_requires_logout")
            data = self._exchange(
                {
                    "grant_type": "authorization_code",
                    "code": parameters["code"],
                    "redirect_uri": attempt.redirect_uri,
                    "code_verifier": attempt.verifier,
                },
                attempt.proof_key,
            )
            token, refresh, authenticated_at = validate_tokens(
                data, self.profile, self.keys, attempt.proof_key, attempt.nonce, initial=True
            )
            self._save(refresh, attempt.proof_key, attempt.nonce, authenticated_at)
            return token

    def _save(self, refresh: str, key: ECKey, nonce: str, authenticated_at: int) -> None:
        self.credentials.write(
            json.dumps(
                {
                    "refresh": refresh,
                    "key": key.as_dict(private=True),
                    "nonce": nonce,
                    "binding": self.binding,
                    "auth_time": authenticated_at,
                }
            )
        )

    def _stored(self) -> tuple[str, ECKey, str, int]:
        value = self.credentials.read()
        if value is None:
            raise IdentityDenied("login_required")
        try:
            record = load_object(value.encode())
            if (
                set(record) != {"refresh", "key", "nonce", "binding", "auth_time"}
                or record["binding"] != self.binding
            ):
                raise ValueError
            refresh, nonce = record["refresh"], record["nonce"]
            if (
                not isinstance(refresh, str)
                or not isinstance(nonce, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{43}", nonce)
            ):
                raise ValueError
            token_hash(refresh)
            key = ECKey.import_key(record["key"])
            if not key.is_private or key.as_dict().get("crv") != "P-256":
                raise ValueError
            authenticated_at = record["auth_time"]
            if (
                type(authenticated_at) is not int
                or not 0 <= authenticated_at <= int(time.time()) + 5
            ):
                raise ValueError
            return refresh, key, nonce, authenticated_at
        except Exception:
            raise IdentityDenied("stored_session_rejected") from None

    def authenticated_at(self) -> int:
        """Return when the person of the stored session gave both factors to the issuer."""
        with self.credentials.locked():
            return self._stored()[3]

    def refresh(self) -> BoundAccessToken:
        """Rotate under the storage lease; uncertain delivery invalidates local resumption.

        Removing the old item before dispatch means a killed process or lost reply
        cannot later reuse a possibly consumed refresh token. Recovery is a fresh
        browser login, never a retry with the old credential.
        """
        with self.credentials.locked():
            refresh, key, nonce, authenticated_at = self._stored()
            self.credentials.delete()
            data = self._exchange({"grant_type": "refresh_token", "refresh_token": refresh}, key)
            token, rotated, authenticated_at = validate_tokens(
                data,
                self.profile,
                self.keys,
                key,
                nonce,
                initial=False,
                authenticated_at=authenticated_at,
            )
            if hmac.compare_digest(rotated, refresh):
                raise IdentityDenied("refresh_rotation_required")
            self._save(rotated, key, nonce, authenticated_at)
            return token

    def proof(
        self, token: BoundAccessToken, method: str, uri: str, *, nonce: str | None = None
    ) -> str:
        """Sign a fresh request proof without exposing the retained session private key."""
        with self.credentials.locked():
            _, key, _, _ = self._stored()
            if key.thumbprint() != token.thumbprint:
                raise IdentityDenied("session_proof_key_changed")
            return create_dpop_proof(key, method, uri, access_token=token.value, nonce=nonce)

    def logout(self) -> Literal["revoked", "remote_revocation_uncertain", "no_session"]:
        """Delete local secrets first and report remote refresh revocation separately.

        This ends the CLI session. Browser SSO and already issued short-lived access
        tokens have their own issuer/API lifetimes; this is not global user logout.
        """
        with self.credentials.locked():
            if self.credentials.read() is None:
                return "no_session"
            try:
                refresh, key, _, _ = self._stored()
            finally:
                self.credentials.delete()
            try:
                response = self._http.request(
                    "POST",
                    self.profile.revocation_endpoint,
                    data={
                        "client_id": self.profile.principal.client_id,
                        "token": refresh,
                        "token_type_hint": "refresh_token",
                    },
                    headers={
                        "DPoP": create_dpop_proof(key, "POST", self.profile.revocation_endpoint)
                    },
                )
                return "revoked" if response.status == 200 else "remote_revocation_uncertain"
            except IdentityDenied:
                return "remote_revocation_uncertain"

    @property
    def binding(self) -> str:
        """Bind retained credentials to the complete operator-selected identity profile."""
        return self.profile.binding

    def _exchange(self, data: dict[str, str], key: ECKey) -> dict[str, Any]:
        nonce = None
        for attempt in range(2):
            response = self._http.request(
                "POST",
                self.profile.token_endpoint,
                data={"client_id": self.profile.principal.client_id, **data},
                headers={
                    "DPoP": create_dpop_proof(key, "POST", self.profile.token_endpoint, nonce=nonce)
                },
            )
            if response.status == 400 and response.data.get("error") == "use_dpop_nonce":
                nonce = response.headers.get("dpop-nonce")
                if attempt or not nonce or len(nonce) > 256 or not nonce.isascii():
                    raise IdentityDenied("invalid_authorization_server_nonce")
                continue
            if response.status >= 500 or response.status == 429:
                raise IdentityUnavailable("human_token_exchange_unavailable")
            if response.status != 200:
                raise IdentityDenied("human_token_exchange_denied")
            return response.data
        raise IdentityDenied("human_token_exchange_denied")

    def close(self) -> None:
        """Release network resources and discard explicitly ephemeral credentials."""
        self._http.close()
        if isinstance(self.credentials, EphemeralCredentials):
            with self.credentials.locked():
                self.credentials.delete()
        else:
            self.credentials.close()
