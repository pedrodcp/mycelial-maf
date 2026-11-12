"""Ask the original authority about one network configuration copy over OIDC/DPoP."""

from __future__ import annotations

import ssl
from collections.abc import Callable
from datetime import UTC, datetime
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


class ConfigurationClaimClient:
    """Pin the source endpoint; a retained response cannot authorise another copy."""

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
        """Accept only an independently configured canonical authority origin."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent, self.session = authority_agent, session
        self.on_token = on_token
        self.base = f"{origin}v1/agents/{authority_agent}/configuration-claims"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def claim(self, request: dict[str, Any], *, deadline: float | None = None) -> dict[str, Any]:
        """Request a fresh exact decision as the authenticated network service.

        Callers additionally match the recipient principal and original owner to
        their protected registrations before using a claimed result. Pending and
        denied results carry no copy permission.
        """
        validate_record("ConfigurationClaimRequest", request)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base,
            "network:configuration:claim",
            "ConfigurationClaimRecord",
            200,
            rfc8785.dumps(request),
            on_token=self.on_token,
            deadline=deadline,
        )
        if result["authorityAgentId"] != str(self.agent) or any(
            result[key] != value for key, value in request.items()
        ):
            raise ServiceFault("invalid_service_response")
        collected = datetime.fromisoformat(result["originalCollectedAt"])
        original = datetime.fromisoformat(result["originalDeleteBy"])
        until = datetime.fromisoformat(result["deleteBy"])
        if not collected < until <= original:
            raise ServiceFault("invalid_service_response")
        if until <= datetime.now(UTC):
            raise ServiceFault("configuration_expired", 410)
        if result["state"] == "pending" and "approvalId" not in result:
            raise ServiceFault("invalid_service_response")
        return result

    def close(self) -> None:
        """Release this transport without retaining token or configuration material."""
        self._http.close()

    def retention(
        self, request: dict[str, Any], *, deadline: float | None = None
    ) -> dict[str, Any]:
        """Read deletion bounds, including expired bounds, without obtaining copy permission."""
        validate_record("ConfigurationRetentionRequest", request)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base + "/retention",
            "network:configuration:claim",
            "ConfigurationRetentionRecord",
            200,
            rfc8785.dumps(request),
            on_token=self.on_token,
            deadline=deadline,
        )
        if result["authorityAgentId"] != str(self.agent) or any(
            result[key] != value for key, value in request.items()
        ):
            raise ServiceFault("invalid_service_response")
        clocks = tuple(
            result[key] for key in ("originalCollectedAt", "originalDeleteBy", "deleteBy")
        )
        if all(value is None for value in clocks):
            if result["state"] != "quarantined":
                raise ServiceFault("invalid_service_response")
        elif any(value is None for value in clocks):
            raise ServiceFault("invalid_service_response")
        else:
            collected, original, until = (datetime.fromisoformat(value) for value in clocks)
            if (
                any(value.utcoffset() is None for value in (collected, original, until))
                or not collected < until <= original
            ):
                raise ServiceFault("invalid_service_response")
        return result
