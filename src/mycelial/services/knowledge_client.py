"""Inspect owner-scoped observation metadata through authenticated HTTPS."""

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


class KnowledgeClient:
    """Bind every observation response to the selected agent and requested identity."""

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
        self.base = f"{origin}v1/owner/agents/{agent_id}/observations"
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

    def _record(self, record: dict[str, Any], observation: UUID | None = None) -> dict[str, Any]:
        if record["agentId"] != str(self.agent_id) or (
            observation is not None and record["observationId"] != str(observation)
        ):
            raise ServiceFault("invalid_service_response")
        return record

    def read(self, observation: UUID) -> dict[str, Any]:
        """Read provenance, decision eligibility and explicit content availability."""
        return self._record(self._request(f"/{observation}", "ObservationRecord"), observation)

    def observations(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read one bounded private page; a cursor grants no authority."""
        result = self._request(
            "?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "ObservationRecordPage",
        )
        for record in result["items"]:
            self._record(record)
        return result

    def close(self) -> None:
        """Release HTTP resources without persisting credentials."""
        self._http.close()
