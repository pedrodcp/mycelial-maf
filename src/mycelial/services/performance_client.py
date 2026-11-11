"""Inspect local performance evidence through authenticated owner HTTPS."""

from __future__ import annotations

import ssl
from typing import Any
from uuid import UUID

import httpx2

from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import PageRequest


class PerformanceClient:
    """Keep local capability-scoped evidence private to the observer owner."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Use only an explicitly selected canonical HTTPS service origin."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent_id, self.session = agent_id, session
        self.base = f"{origin}v1/owner/agents/{agent_id}/performance"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(self, suffix: str, schema: str) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base + suffix,
            "owner:records:read",
            schema,
            200,
            None,
        )

    def samples(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read one bounded private page with separate uncertainty and attribution."""
        result = self._request(
            "?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "PerformanceSamplePage",
        )
        for record in result["items"]:
            if record["observerAgentId"] != str(self.agent_id):
                raise ServiceFault("invalid_service_response")
        return result

    def close(self) -> None:
        """Release HTTP resources without persisting credentials."""
        self._http.close()
