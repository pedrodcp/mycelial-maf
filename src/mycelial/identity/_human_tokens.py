"""Validate management token responses before any session secret is retained."""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import time
from typing import TYPE_CHECKING, Any

from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import ECKey

from mycelial.identity._wire import inspect_compact, token_hash
from mycelial.identity.client import BoundAccessToken
from mycelial.identity.keys import TrustedIssuerKeys
from mycelial.identity.models import IdentityDenied, IdentityUnavailable

if TYPE_CHECKING:
    from mycelial.identity.human import ManagementProfile


def _signed(value: Any, keys: TrustedIssuerKeys) -> dict[str, Any]:
    if not isinstance(value, str):
        raise IdentityDenied("management_token_missing")
    header = inspect_compact(value)
    if (
        header.get("alg") != "RS256"
        or set(header) - {"typ", "alg", "kid"}
        or not isinstance(header.get("kid"), str)
    ):
        raise IdentityDenied("management_token_header_rejected")
    return jwt.decode(value, keys.get(header["kid"]), algorithms=["RS256"]).claims


def _common(claims: dict[str, Any], profile: ManagementProfile) -> None:
    now = int(time.time())
    issued, expires = claims.get("iat"), claims.get("exp")
    if claims.get("iss") != profile.issuer.issuer or claims.get("sub") != profile.principal.subject:
        raise IdentityDenied("management_identity_rejected")
    if claims.get("acr") != "mycelial:mfa":
        raise IdentityDenied("management_assurance_rejected")
    if (
        type(issued) is not int
        or type(expires) is not int
        or issued < 0
        or issued > now + 5
        or not 0 < expires - issued <= 300
        or now >= expires
    ):
        print(
            "[DEBUG-05-timing]",
            issued if type(issued) is int else "non-integer",
            expires if type(expires) is int else "non-integer",
            now,
        )
        raise IdentityDenied("management_token_not_fresh")
    if "nbf" in claims and (type(claims["nbf"]) is not int or claims["nbf"] > now + 5):
        raise IdentityDenied("management_token_not_yet_valid")


def validate_tokens(
    data: dict[str, Any],
    profile: ManagementProfile,
    keys: TrustedIssuerKeys,
    proof_key: ECKey,
    nonce: str,
    *,
    initial: bool,
    authenticated_at: int | None = None,
) -> tuple[BoundAccessToken, str, int]:
    """Check both purposes, exact principal, assurance, audience, nonce and proof key."""
    try:
        value, refresh = data.get("access_token"), data.get("refresh_token")
        expires, scheme = data.get("expires_in"), data.get("token_type")
        if (
            not isinstance(value, str)
            or not isinstance(refresh, str)
            or not isinstance(scheme, str)
            or scheme.lower() != "dpop"
            or type(expires) is not int
            or not 0 < expires <= 300
        ):
            raise IdentityDenied("management_token_response_rejected")
        token_hash(refresh)
        access = _signed(value, keys)
        try:
            _common(access, profile)
        except IdentityDenied as error:
            raise IdentityDenied(f"access_{error}") from None
        audiences = access.get("aud")
        audiences = [audiences] if isinstance(audiences, str) else audiences
        confirmation = access.get("cnf")
        scope = access.get("scope")
        if (
            access.get("azp") != profile.principal.client_id
            or access.get("mycelial_token_use") != "access"
            or not isinstance(access.get("jti"), str)
            or not 1 <= len(access["jti"]) <= 256
            or not isinstance(audiences, list)
            or not audiences
            or any(not isinstance(audience, str) for audience in audiences)
            or len(audiences) != len(set(audiences))
            or set(audiences) != profile.issuer.audiences
            or not isinstance(confirmation, dict)
            or confirmation.get("jkt") != proof_key.thumbprint()
            or confirmation.get("kc-jkt-type", "DPoP") != "DPoP"
            or set(confirmation) - {"jkt", "kc-jkt-type"}
            or not isinstance(scope, str)
            or len(scope) > 4096
            or not re.fullmatch(r"[A-Za-z0-9:_-]+(?: [A-Za-z0-9:_-]+)*", scope)
            or set(scope.split()) != profile.scopes
            or data.get("scope", scope) != scope
        ):
            raise IdentityDenied("management_access_binding_rejected")
        if initial or "id_token" in data:
            identity = _signed(data.get("id_token"), keys)
            try:
                _common(identity, profile)
            except IdentityDenied as error:
                raise IdentityDenied(f"id_{error}") from None
            if (
                identity.get("aud") != profile.principal.client_id
                or identity.get("azp", profile.principal.client_id) != profile.principal.client_id
                or type(identity.get("auth_time")) is not int
                or not 0 <= identity["auth_time"] <= int(time.time()) + 5
                or "mycelial_token_use" in identity
            ):
                raise IdentityDenied("management_id_token_rejected")
            # OIDC Core 12.2 omits nonce on refresh. If supplied, it must
            # still match the initial login, whose nonce remains mandatory.
            if initial or "nonce" in identity:
                identity_nonce = identity.get("nonce")
                if (
                    not isinstance(identity_nonce, str)
                    or not identity_nonce.isascii()
                    or not hmac.compare_digest(identity_nonce, nonce)
                ):
                    raise IdentityDenied("management_id_token_nonce_rejected")
            if not initial and identity["auth_time"] != authenticated_at:
                raise IdentityDenied("management_authentication_time_changed")
            authenticated_at = identity["auth_time"]
            # OIDC RS256 at_hash is the left half of SHA-256, base64url encoded.
            if "at_hash" in identity:
                expected = (
                    base64.urlsafe_b64encode(hashlib.sha256(value.encode()).digest()[:16])
                    .rstrip(b"=")
                    .decode()
                )
                if identity["at_hash"] != expected:
                    raise IdentityDenied("management_id_token_access_hash_rejected")
        lifetime = min(expires, access["exp"] - int(time.time()))
        if lifetime <= 0:
            raise IdentityDenied("management_access_expired")
        if authenticated_at is None:
            raise IdentityDenied("management_authentication_time_missing")
        return BoundAccessToken(value, lifetime, proof_key.thumbprint()), refresh, authenticated_at
    except IdentityDenied as error:
        phase = "login" if initial else "refresh"
        category = IdentityUnavailable if isinstance(error, IdentityUnavailable) else IdentityDenied
        raise category(f"{phase}_{error}") from None
    except JoseError, ValueError, TypeError, UnicodeError, RecursionError:
        raise IdentityDenied("invalid_management_identity_material") from None
