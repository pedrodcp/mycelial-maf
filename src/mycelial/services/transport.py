"""Share fresh DPoP, bounded transport and safe typed-response handling across SDKs."""

from __future__ import annotations

import base64
from collections.abc import Callable
from typing import Any
from uuid import UUID

from mycelial.identity import ServiceTokenClient, create_dpop_proof
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri, inspect_compact, load_object
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable, VerifiedTrust
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import require_response


def authenticated_request(
    http: IdentityHttp,
    session: HumanLogin | ServiceTokenClient,
    method: str,
    uri: str,
    scope: str,
    response_schema: str,
    expected_status: int,
    content: bytes | None,
    *,
    on_token: Callable[[str], None] | None = None,
    disclosure_receipt: UUID | None = None,
    deadline: float | None = None,
) -> dict[str, Any]:
    """Sign each invocation afresh without changing its retained business identity."""
    try:
        proof_uri = canonical_uri(uri.partition("?")[0])
    except ValueError:
        raise ServiceFault("invalid_request", 400) from None
    try:
        if isinstance(session, HumanLogin):
            token = session.refresh()
            proof = session.proof(token, method, proof_uri)
        else:
            token = session.fetch_token(scope, deadline=deadline)
            proof = create_dpop_proof(
                session.proof_key, method, proof_uri, access_token=token.value
            )
        if on_token is not None:
            on_token(token.value)
        response = http.request(
            method,
            uri,
            content=content,
            deadline=deadline,
            headers={
                "Authorization": f"DPoP {token.value}",
                "DPoP": proof,
                **(
                    {"Mycelial-Disclosure-Receipt": str(disclosure_receipt)}
                    if disclosure_receipt is not None
                    else {}
                ),
                **({"Content-Type": "application/json"} if content is not None else {}),
            },
        )
    except IdentityUnavailable:
        raise ServiceFault("temporarily_unavailable") from None
    if response.status != expected_status:
        codes = {
            400: "invalid_request",
            401: "unauthenticated",
            403: "forbidden",
            404: "not_found",
            409: "conflict",
            410: "content_expired",
            413: "payload_too_large",
            429: "rate_limited",
            503: "temporarily_unavailable",
        }
        raise ServiceFault(
            codes.get(response.status, "invalid_service_response"),
            response.status if response.status in codes else 503,
        )
    require_response(response.data)
    try:
        validate_record(response_schema, response.data)
    except ServiceFault:
        raise ServiceFault("invalid_service_response") from None
    return response.data


def issued_token_trust(token: str, issuer: str, client: str, proof: str) -> VerifiedTrust:
    """Project denial metadata from a token received at the configured TLS issuer.

    This is not token authentication and grants no permission. The addressed API
    verifies signatures. The configured issuer, never the token, selects trust.
    """
    try:
        header = inspect_compact(token)
        payload = token.split(".")[1]
        claims = load_object(
            base64.b64decode(payload + "=" * (-len(payload) % 4), altchars=b"-_", validate=True)
        )
        kid = header.get("kid")
        if (
            claims.get("iss") != issuer
            or claims.get("azp") != client
            or not isinstance(kid, str)
            or not 1 <= len(kid) <= 256
        ):
            raise ServiceFault("network_identity_binding_mismatch")
        return VerifiedTrust(issuer, kid, client, proof)
    except ValueError, TypeError, UnicodeError:
        raise ServiceFault("network_identity_binding_mismatch") from None
