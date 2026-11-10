"""Typed owner event publication and durable peer-receipt reads with fresh DPoP."""

from __future__ import annotations

import ssl
from collections.abc import Callable
from typing import Any, Literal, TypedDict, cast
from uuid import UUID

import httpx2
import rfc8785

from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.services.delivery import event_submission
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request


class EventReceipt(TypedDict):
    """Describe durable event evidence independently of future goal processing."""

    receiptId: str
    eventRef: dict[str, str]
    typeRef: dict[str, str]
    bodySha256: str
    receivedAt: str
    receiptSequence: int
    processingState: Literal["pending", "processed", "ignored"]


class ApiReceipt(TypedDict):
    """Describe recorded delivery, never business acceptance or execution."""

    receiptId: str
    commandId: str
    bodySha256: str
    recordedAt: str
    state: Literal["recorded"]
    statusPath: str


class DeliveryClient:
    """Use the explicit owner origin and separately scoped event/record permissions."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Select operator trust; response status paths never choose a transport destination."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.base = f"{origin}v1/owner/agents/{agent_id}/"
        self.agent_id, self.session = agent_id, session
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(
        self,
        method: str,
        suffix: str,
        scope: str,
        schema: str,
        status: int,
        content: bytes | None = None,
    ) -> dict[str, Any]:
        return authenticated_request(
            self._http, self.session, method, self.base + suffix, scope, schema, status, content
        )

    def publish_event(self, content: bytes) -> EventReceipt:
        """Retain the source event ID across retries; each invocation signs a fresh proof."""
        event = event_submission(content)
        result = self._request(
            "POST", "events", "owner:event:publish", "EventReceipt", 202, rfc8785.dumps(event.body)
        )
        if (
            result["eventRef"] != {"sourceId": event.source_id, "eventId": event.event_id}
            or result["typeRef"] != event.body["typeRef"]
            or result["bodySha256"] != event.sha256
        ):
            raise ServiceFault("invalid_service_response")
        return cast(EventReceipt, result)

    def publish_peer_event(self, content: bytes) -> EventReceipt:
        """Use agent DPoP on public ingress; publication grants no goal-management rights."""
        event = event_submission(content)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base.replace("/v1/owner/agents/", "/v1/agents/") + "events",
            "peer:event:publish",
            "EventReceipt",
            202,
            rfc8785.dumps(event.body),
        )
        if (
            result["eventRef"] != {"sourceId": event.source_id, "eventId": event.event_id}
            or result["typeRef"] != event.body["typeRef"]
            or result["bodySha256"] != event.sha256
        ):
            raise ServiceFault("invalid_service_response")
        return cast(EventReceipt, result)

    def publish_membership_event(
        self, content: bytes, *, on_token: Callable[[str], None] | None = None
    ) -> EventReceipt:
        """Publish a registered network-service hint; a receipt grants no peer authority."""
        event = event_submission(content)
        uri = self.base.replace("/v1/owner/agents/", "/v1/agents/") + "events"
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            uri,
            "network:membership:publish",
            "EventReceipt",
            202,
            rfc8785.dumps(event.body),
            on_token=on_token,
        )
        if (
            result["eventRef"] != {"sourceId": event.source_id, "eventId": event.event_id}
            or result["typeRef"] != event.body["typeRef"]
            or result["bodySha256"] != event.sha256
        ):
            raise ServiceFault("invalid_service_response")
        return cast(EventReceipt, result)

    def read_receipt(self, command_id: UUID) -> ApiReceipt:
        """Read recorded peer delivery separately from a work-request/task decision."""
        result = self._request(
            "GET", f"receipts/{command_id}", "owner:records:read", "ApiReceipt", 200
        )
        if (
            result["commandId"] != str(command_id)
            or result["statusPath"] != f"/v1/agents/{self.agent_id}/receipts/{command_id}"
        ):
            raise ServiceFault("invalid_service_response")
        return cast(ApiReceipt, result)

    def close(self) -> None:
        """Close the transport while leaving the caller's session under its ownership."""
        self._http.close()
