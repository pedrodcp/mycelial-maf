"""Verify selected issuer claims and RFC 9449 bindings before durable proof consumption."""

from __future__ import annotations

import hmac
import re
import threading
import time
from collections.abc import Callable
from typing import Any

from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import ECKey

from mycelial.identity._wire import inspect_compact, token_hash
from mycelial.identity.keys import TrustedIssuerKeys
from mycelial.identity.models import (
    AuthenticatedIdentity,
    IdentityDenied,
    IssuerProfile,
    PrincipalIdentity,
    ProofUse,
    ReplayConsumer,
    ResourceIdentity,
    VerifiedTrust,
)


def _text(data: dict[str, Any], name: str, limit: int = 256) -> str:
    value = data.get(name)
    if not isinstance(value, str) or not value or len(value) > limit:
        raise IdentityDenied("required_identity_claim_invalid")
    return value


def _integer(data: dict[str, Any], name: str) -> int:
    value = data.get(name)
    if type(value) is not int or value < 0:
        raise IdentityDenied("required_identity_time_invalid")
    return value


class ServiceVerifier:
    """Authenticate a registered principal; never infer membership or policy permission."""

    def __init__(
        self,
        profile: IssuerProfile,
        keys: TrustedIssuerKeys,
        replay: ReplayConsumer,
        *,
        clock: Callable[[], float] = time.time,
        trust_check: Callable[[str, str, str, str], None] | None = None,
    ) -> None:
        """Use trusted profile/key configuration and an atomic replay-consumption boundary."""
        self.profile = profile
        self.keys = keys
        self.replay = replay
        self.clock = clock
        self.trust_check = trust_check
        self._revocation_lock = threading.Lock()
        self._revoked_proofs: set[str] = set()

    def revoke_proof_key(self, thumbprint: str) -> None:
        """Apply a trusted compromise signal; its owning registry must retain this decision."""
        with self._revocation_lock:
            self._revoked_proofs.add(thumbprint)

    def verify(
        self,
        authorization: str,
        proof: str,
        method: str,
        resource: ResourceIdentity,
        principal: PrincipalIdentity,
        *,
        nonce: str | None,
    ) -> AuthenticatedIdentity:
        """Deny invalid identity/proof/replay state before returning trusted stable IDs."""
        try:
            if (
                not principal.enabled
                or principal.kind not in resource.allowed_kinds
                or principal.issuer != self.profile.issuer
                or resource.audience not in self.profile.audiences
                or resource.required_scope not in principal.allowed_scopes
            ):
                raise IdentityDenied("principal_not_authorised")
            scheme, separator, token = authorization.partition(" ")
            if scheme.lower() != "dpop" or not separator:
                raise IdentityDenied("dpop_scheme_required")
            header = inspect_compact(token)
            if header.get("alg") != "RS256" or set(header) - {"typ", "alg", "kid"}:
                raise IdentityDenied("issuer_header_rejected")
            kid = _text(header, "kid")
            claims = jwt.decode(token, self.keys.get(kid), algorithms=["RS256"]).claims
            now = int(self.clock())
            self._check_claims(claims, principal, resource, now)
            proof_header = inspect_compact(proof, max_bytes=4096)
            if (
                proof_header.get("typ") != "dpop+jwt"
                or proof_header.get("alg") != "ES256"
                or set(proof_header) != {"typ", "alg", "jwk"}
            ):
                raise IdentityDenied("proof_header_rejected")
            jwk = proof_header["jwk"]
            if (
                not isinstance(jwk, dict)
                or jwk.get("kty") != "EC"
                or jwk.get("crv") != "P-256"
                or set(jwk) - {"kty", "crv", "x", "y", "kid", "alg", "use", "key_ops"}
                or jwk.get("alg", "ES256") != "ES256"
                or jwk.get("use", "sig") != "sig"
                or jwk.get("key_ops", ["verify"]) != ["verify"]
            ):
                raise IdentityDenied("public_proof_key_required")
            proof_key = ECKey.import_key(jwk)
            thumbprint = proof_key.thumbprint()
            with self._revocation_lock:
                if thumbprint in self._revoked_proofs:
                    raise IdentityDenied("proof_key_revoked")
            confirmation = claims.get("cnf")
            # Keycloak adds a provider confirmation-method tag. Validate that tag,
            # then project the selected jkt binding rather than rejecting metadata.
            if (
                not isinstance(confirmation, dict)
                or confirmation.get("jkt") != thumbprint
                or confirmation.get("kc-jkt-type", "DPoP") != "DPoP"
                or set(confirmation) - {"jkt", "kc-jkt-type"}
            ):
                raise IdentityDenied("proof_key_binding_mismatch")
            proof_claims = jwt.decode(proof, proof_key, algorithms=["ES256"]).claims
            issued = _integer(proof_claims, "iat")
            proof_id = _text(proof_claims, "jti")
            if issued > now + 5 or now - issued > 65:
                raise IdentityDenied("proof_not_fresh")
            if proof_claims.get("htm") != method or proof_claims.get("htu") != resource.uri:
                raise IdentityDenied("proof_target_mismatch")
            if not hmac.compare_digest(_text(proof_claims, "ath"), token_hash(token)):
                raise IdentityDenied("proof_token_hash_mismatch")
            if nonce is not None and not hmac.compare_digest(_text(proof_claims, "nonce"), nonce):
                raise IdentityDenied("proof_nonce_mismatch")
            if self.trust_check is not None:
                self.trust_check(self.profile.issuer, kid, principal.client_id, thumbprint)
            self.replay.consume(
                ProofUse(resource.receiver_id, thumbprint, proof_id, now, issued + 65, now + 120)
            )
            return AuthenticatedIdentity(
                principal.principal_id,
                resource.receiver_id,
                _text(claims, "jti"),
                proof_id,
                VerifiedTrust(self.profile.issuer, kid, principal.client_id, thumbprint),
                scopes=frozenset(_text(claims, "scope", 4096).split(" ")),
            )
        except JoseError, ValueError, TypeError, UnicodeError, RecursionError:
            raise IdentityDenied("invalid_identity_material") from None

    def _check_claims(
        self,
        claims: dict[str, Any],
        principal: PrincipalIdentity,
        resource: ResourceIdentity,
        now: int,
    ) -> None:
        if (
            _text(claims, "iss", 2048) != self.profile.issuer
            or _text(claims, "sub") != principal.subject
            or _text(claims, "azp") != principal.client_id
            or claims.get("mycelial_token_use") != "access"
        ):
            raise IdentityDenied("access_token_binding_mismatch")
        audiences = claims.get("aud")
        audiences = [audiences] if isinstance(audiences, str) else audiences
        if (
            not isinstance(audiences, list)
            or not audiences
            or any(not isinstance(item, str) for item in audiences)
            or len(audiences) != len(set(audiences))
            or resource.audience not in audiences
            or set(audiences) != {resource.audience}
        ):
            raise IdentityDenied("access_token_audience_mismatch")
        issued, expires = _integer(claims, "iat"), _integer(claims, "exp")
        if issued > now + 5 or expires <= issued or expires - issued > 300 or now >= expires + 5:
            raise IdentityDenied("access_token_not_fresh")
        if "nbf" in claims and _integer(claims, "nbf") > now + 5:
            raise IdentityDenied("access_token_not_yet_valid")
        _text(claims, "jti")
        scope = _text(claims, "scope", 4096)
        if not re.fullmatch(r"[A-Za-z0-9:_-]+(?: [A-Za-z0-9:_-]+)*", scope):
            raise IdentityDenied("invalid_token_scopes")
        scopes = set(scope.split(" "))
        if resource.required_scope not in scopes or not scopes <= principal.allowed_scopes:
            raise IdentityDenied("token_scope_not_authorised")
        if principal.kind in {"owner_human", "network_admin"}:
            if claims.get("acr") != "mycelial:mfa":
                raise IdentityDenied("human_assurance_required")
