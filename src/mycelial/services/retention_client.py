"""Inspect owner-scoped retention metadata through authenticated HTTPS."""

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


class RetentionClient:
    """Bind every retention response to the selected agent and requested identity."""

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
        self.base = f"{origin}v1/owner/agents/{agent_id}/retention"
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

    def _deletions(self, suffix: str, schema: str) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base.removesuffix("retention") + "deletions" + suffix,
            "owner:records:read",
            schema,
            200,
            None,
        )

    def status(self) -> dict[str, Any]:
        """Read blocked cleanup and quarantine status under current owner authority."""
        result = self._request("", "RetentionStatus")
        if result["agentId"] != str(self.agent_id):
            raise ServiceFault("invalid_service_response")
        return result

    def preview(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read a bounded metadata-only page without waiting for maintenance."""
        selected = page or PageRequest()
        if selected.limit > 64:
            raise ServiceFault("invalid_request", 400)
        result = self._request(
            "/preview?" + PageQuery(selected).query_string(directory=False), "RetentionPreview"
        )
        if result["agentId"] != str(self.agent_id):
            raise ServiceFault("invalid_service_response")
        return result

    def read(self, report: UUID) -> dict[str, Any]:
        """Read a scoped report without interpreting it as verified erasure."""
        result = self._deletions("/" + str(report), "DeletionReport")
        if result["reportedByAgentId"] != str(self.agent_id) or result["reportId"] != str(report):
            raise ServiceFault("invalid_service_response")
        return result

    def reports(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read one bounded owner report page."""
        result = self._deletions(
            "?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "DeletionReportPage",
        )
        if any(record["reportedByAgentId"] != str(self.agent_id) for record in result["items"]):
            raise ServiceFault("invalid_service_response")
        return result

    def close(self) -> None:
        """Release HTTP resources without persisting credentials."""
        self._http.close()
