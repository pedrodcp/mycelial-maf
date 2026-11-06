"""Typed SDK requests for the network's exact enrollment and discovery contracts."""

from __future__ import annotations

import ssl
from typing import Any, Literal, TypedDict, cast
from uuid import UUID, uuid4

import httpx2
import rfc8785

from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.client import ServiceTokenClient, create_dpop_proof
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault


class MemberStatus(TypedDict):
    """Expose status facts without owner/principal or private record data."""

    agentId: str
    revision: int
    state: Literal["unknown", "requested", "approved", "suspended", "removed"]


class MembershipStatus(TypedDict):
    """Bind one fresh network response to its exact query."""

    queryId: str
    networkId: str
    checkedAt: str
    members: list[MemberStatus]


class NetworkClient:
    """Use explicit human/service sessions with fresh proofs and strict wire validation."""

    def __init__(
        self,
        origin: str,
        network_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Select an operator-configured network origin; no directory value selects trust."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_network_origin_required")
        self.origin, self.network_id, self.session = origin, network_id, session
        self._http = IdentityHttp(tls, transport, response_limit=1048576)

    def _request(
        self,
        method: str,
        suffix: str,
        scope: str,
        response_schema: str,
        *,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        uri = f"{self.origin}v1/networks/{self.network_id}/{suffix}"
        content = rfc8785.dumps(body) if body is not None else None
        try:
            if isinstance(self.session, HumanLogin):
                token = self.session.refresh()
                proof = self.session.proof(token, method, uri)
            else:
                token = self.session.fetch_token(scope)
                proof = create_dpop_proof(
                    self.session.proof_key, method, uri, access_token=token.value
                )
            response = self._http.request(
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
        if response.status not in {200, 202}:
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
                codes.get(response.status, "temporarily_unavailable"),
                response.status if response.status in codes else 503,
            )
        try:
            validate_record(response_schema, response.data)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        return response.data

    def status(self, agents: list[UUID], *, query_id: UUID | None = None) -> MembershipStatus:
        """Reject substituted query/network/agent bindings before returning status facts."""
        body = {"queryId": str(query_id or uuid4()), "agentIds": [str(agent) for agent in agents]}
        validate_record("MembershipQuery", body)
        result = self._request(
            "POST",
            "membership/status",
            "network:membership:verify",
            "MembershipStatusResponse",
            body=body,
        )
        if (
            result["queryId"] != body["queryId"]
            or result["networkId"] != str(self.network_id)
            or [row["agentId"] for row in result["members"]] != body["agentIds"]
        ):
            raise ServiceFault("invalid_service_response")
        return cast(MembershipStatus, result)

    def close(self) -> None:
        """Close the SDK transport; the caller retains ownership of its session."""
        self._http.close()
