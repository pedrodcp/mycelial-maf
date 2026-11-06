"""Typed SDK access to the implemented owner diagnostics API, with fresh DPoP proofs."""

from __future__ import annotations

import json
import ssl
from datetime import datetime
from typing import Literal
from uuid import UUID

import httpx2
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mycelial.identity import IdentityDenied
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.services.settings import ServiceFault


class DiagnosticsView(BaseModel):
    """Validate the exact approved DiagnosticsRecord response before displaying it."""

    model_config = ConfigDict(extra="forbid", strict=True)
    agentId: UUID
    buildVersion: str = Field(min_length=1, max_length=512)
    schemaRevision: str = Field(min_length=1, max_length=512)
    profile: Literal["trusted_process", "restricted_linux"]
    state: Literal["ready", "degraded", "unavailable"]
    faultCodes: list[str] = Field(max_length=128)
    observedAt: datetime


class DiagnosticsClient:
    """Share the CLI's authenticated session and strict response/error semantics."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        login: HumanLogin,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Select a trusted TLS service origin and exactly addressed agent."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent_id = agent_id
        self.uri = f"{origin}v1/owner/agents/{agent_id}/diagnostics"
        self.login = login
        self._http = IdentityHttp(tls, transport)

    def read(self) -> DiagnosticsView:
        """Rotate the session then send a fresh bound proof; never print or persist tokens."""
        try:
            token = self.login.refresh()
            response = self._http.request(
                "GET",
                self.uri,
                headers={
                    "Authorization": f"DPoP {token.value}",
                    "DPoP": self.login.proof(token, "GET", self.uri),
                },
            )
        except IdentityDenied as error:
            if str(error) in {
                "identity_endpoint_unavailable",
                "identity_resolution_failed",
                "identity_connection_capacity",
                "identity_transport_closed",
            }:
                raise ServiceFault("temporarily_unavailable") from None
            raise
        if response.status != 200:
            codes = {
                400: "invalid_request",
                401: "unauthenticated",
                403: "forbidden",
                404: "not_found",
                409: "conflict",
                413: "payload_too_large",
                429: "rate_limited",
                503: "temporarily_unavailable",
            }
            raise ServiceFault(codes.get(response.status, "internal_error"), response.status)
        try:
            result = DiagnosticsView.model_validate_json(json.dumps(response.data))
            if (
                result.agentId != self.agent_id
                or result.observedAt.tzinfo is None
                or len(set(result.faultCodes)) != len(result.faultCodes)
                or any(not 1 <= len(code) <= 512 for code in result.faultCodes)
            ):
                raise ValueError
            return result
        except ValidationError, ValueError:
            raise ServiceFault("invalid_service_response") from None

    def close(self) -> None:
        """Close the SDK transport; the caller retains ownership of its login session."""
        self._http.close()
