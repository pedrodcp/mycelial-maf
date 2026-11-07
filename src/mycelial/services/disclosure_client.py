"""Request and claim exact disclosure decisions at trusted original-authority endpoints."""

from __future__ import annotations

import ssl
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.disclosure import disclosure_digest, validate_disclosure
from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request


class DisclosureClient:
    """Return retained decisions; a lookup response never supplies a new dispatch permit."""

    def __init__(
        self,
        origin: str,
        authority_agent: UUID,
        session: ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Pin an operator/directory-verified endpoint independently of content assertions."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent, self.session = authority_agent, session
        self.base = f"{origin}v1/agents/{authority_agent}/disclosures"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _record(
        self,
        value: dict[str, Any],
        identifier: UUID | None = None,
        request: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            value = validate_disclosure(value)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        if (
            value["request"]["originRef"]["authorityAgentId"] != str(self.agent)
            or value["requestSha256"] != disclosure_digest(value["request"])
            or type(value["revision"]) is not int
            or (identifier is not None and value["disclosureId"] != str(identifier))
            or (request is not None and value["request"] != request)
            or (
                value["claimState"] == "claimed"
                and value["claimedByAgentId"] != value["request"]["recipientAgentId"]
            )
        ):
            raise ServiceFault("invalid_service_response")
        return value

    def _request(
        self, method: str, suffix: str, scope: str, status: int, body: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            method,
            self.base + suffix,
            scope,
            "DisclosureRecord",
            status,
            None if body is None else rfc8785.dumps(body),
        )

    def request(self, request: dict[str, Any]) -> dict[str, Any]:
        """Ask the original authority as sender; policy may deny or require owner approval."""
        validate_record("DisclosureRequest", request)
        if request["originRef"]["authorityAgentId"] != str(self.agent):
            raise ServiceFault("invalid_request", 400)
        return self._record(
            self._request("POST", "", "peer:disclosure:request", 202, request), request=request
        )

    def read(self, disclosure: UUID) -> dict[str, Any]:
        """Read current retained state without refreshing its original lifetime."""
        return self._record(
            self._request("GET", f"/{disclosure}", "peer:disclosure:read", 200), disclosure
        )

    def claim(self, disclosure: UUID, request: dict[str, Any]) -> dict[str, Any]:
        """Claim online as the addressed recipient, never using a portable sender assertion."""
        validate_record("DisclosureRequest", request)
        body = {
            "disclosureId": str(disclosure),
            "requestSha256": disclosure_digest(request),
            "transferId": request["transferId"],
        }
        record = self._record(
            self._request("POST", "/claims", "peer:disclosure:claim", 200, body),
            disclosure,
            request,
        )
        if record["claimState"] != "claimed":
            raise ServiceFault("invalid_service_response")
        return record

    def close(self) -> None:
        """Release only this transport, keeping caller-owned identity keys in its session."""
        self._http.close()
