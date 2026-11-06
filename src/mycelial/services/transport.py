"""Share fresh DPoP, bounded transport and safe typed-response handling across SDKs."""

from __future__ import annotations

from typing import Any

from mycelial.identity import ServiceTokenClient, create_dpop_proof
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault


def authenticated_request(
    http: IdentityHttp,
    session: HumanLogin | ServiceTokenClient,
    method: str,
    uri: str,
    scope: str,
    response_schema: str,
    expected_status: int,
    content: bytes | None,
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
            token = session.fetch_token(scope)
            proof = create_dpop_proof(
                session.proof_key, method, proof_uri, access_token=token.value
            )
        response = http.request(
            method,
            uri,
            content=content,
            headers={
                "Authorization": f"DPoP {token.value}",
                "DPoP": proof,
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
    try:
        validate_record(response_schema, response.data)
    except ServiceFault:
        raise ServiceFault("invalid_service_response") from None
    return response.data
