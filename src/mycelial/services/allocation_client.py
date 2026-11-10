"""Obtain and claim exact request units at an explicitly trusted root authority."""

from __future__ import annotations

import ssl
from collections.abc import Callable
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request


class AllocationClient:
    """Treat online records as accounting evidence, never as data or execution grants."""

    def __init__(
        self,
        origin: str,
        authority_agent: UUID,
        session: ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        on_token: Callable[[str], None] | None = None,
    ) -> None:
        """Pin an operator-selected HTTPS endpoint independently of received goal references."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent, self.session = authority_agent, session
        self.on_token = on_token
        self.base = f"{origin}v1/agents/{authority_agent}/allocations"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(self, binding: dict[str, Any], allocation: UUID | None) -> dict[str, Any]:
        body: dict[str, Any] = {"binding": binding}
        if allocation is not None:
            body["allocationId"] = str(allocation)
        validate_record("AllocationRequest" if allocation is None else "AllocationClaim", body)
        if binding["rootGoalRef"]["agentId"] != str(self.agent):
            raise ServiceFault("invalid_request", 400)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base + ("" if allocation is None else "/claims"),
            "peer:budget:allocate" if allocation is None else "peer:budget:claim",
            "AllocationRecord",
            200,
            rfc8785.dumps(body),
            on_token=self.on_token,
        )
        if (
            result["binding"] != binding
            or result["authorityAgentId"] != str(self.agent)
            or (allocation is not None and result["allocationId"] != str(allocation))
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def allocate(self, binding: dict[str, Any]) -> dict[str, Any]:
        """Request one unit; business retries retain exactly the same request binding."""
        return self._request(binding, None)

    def claim(self, allocation: UUID, binding: dict[str, Any]) -> dict[str, Any]:
        """Verify and claim online as the addressed provider, before its own acceptance."""
        return self._request(binding, allocation)

    def close(self) -> None:
        """Release this transport without closing the caller's session."""
        self._http.close()

    def reconcile(self, allocation: UUID) -> dict[str, Any]:
        """Ask the root to obtain provider evidence; this body asserts no outcome."""
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base + f"/{allocation}/reconcile",
            "peer:budget:allocate",
            "AllocationRecord",
            200,
            b"{}",
            on_token=self.on_token,
        )
        if result["allocationId"] != str(allocation) or result["authorityAgentId"] != str(
            self.agent
        ):
            raise ServiceFault("invalid_service_response")
        return result
