"""Deliver exact peer work messages and inspect business decisions separately."""

from __future__ import annotations

import hashlib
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
from mycelial.services.wire import decode_body
from mycelial.work import MESSAGE_SCOPES


class WorkClient:
    """Treat a durable receipt as delivery evidence, never task acceptance or execution."""

    def __init__(
        self,
        origin: str,
        provider: UUID,
        requester: UUID,
        session: ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        on_token: Callable[[str], None] | None = None,
    ) -> None:
        """Bind operator-selected HTTPS and exact local/remote identities, not response paths."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.origin = origin
        self.provider, self.requester, self.session = provider, requester, session
        self.on_token = on_token
        self.base = f"{origin}v1/agents/{provider}"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def deliver(
        self,
        message: dict[str, Any],
        *,
        disclosure_receipt: UUID | None = None,
    ) -> dict[str, Any]:
        """Record delivery using fresh DPoP with both generic and message-kind permissions."""
        try:
            encoded = rfc8785.dumps(message)
            body = decode_body(encoded)
        except ValueError, TypeError, RecursionError:
            raise ServiceFault("invalid_request", 400) from None
        validate_record("ProtocolMessage", body)
        if (
            body["senderAgentId"] != str(self.requester)
            or body["recipientAgentId"] != str(self.provider)
            or (body["kind"] in {"work.request", "task.input"} and disclosure_receipt is None)
            or (disclosure_receipt is not None and not isinstance(disclosure_receipt, UUID))
        ):
            raise ServiceFault("invalid_request", 400)
        receipt = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base + "/messages",
            "peer:message:deliver " + MESSAGE_SCOPES[body["kind"]],
            "ApiReceipt",
            202,
            encoded,
            disclosure_receipt=disclosure_receipt,
            on_token=self.on_token,
        )
        if (
            receipt["commandId"] != body["messageId"]
            or receipt["bodySha256"] != hashlib.sha256(encoded).hexdigest()
            or receipt["statusPath"] != f"/v1/agents/{self.provider}/receipts/{body['messageId']}"
        ):
            raise ServiceFault("invalid_service_response")
        return receipt

    def receipt(self, message_id: UUID) -> dict[str, Any]:
        """Read the receipt of a message that this requester sent, after a lost answer."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base + f"/receipts/{message_id}",
            "peer:task:read",
            "ApiReceipt",
            200,
            None,
            on_token=self.on_token,
        )
        if (
            result["commandId"] != str(message_id)
            or result["statusPath"] != f"/v1/agents/{self.provider}/receipts/{message_id}"
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def request(self, request_id: UUID, *, requester: UUID | None = None) -> dict[str, Any]:
        """Read an addressed provider's durable decision; pending exposes no task reference."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base
            + f"/requests/{request_id}"
            + (f"?requesterAgentId={requester}" if requester is not None else ""),
            "peer:task:read",
            "RequestDecision",
            200,
            None,
            on_token=self.on_token,
        )
        if (
            result["requestId"] != str(request_id)
            or result["requesterAgentId"] != str(requester or self.requester)
            or result["providerAgentId"] != str(self.provider)
            or type(result["revision"]) is not int
        ):
            raise ServiceFault("invalid_service_response")
        if result["decision"] == "accepted":
            terms = result["acceptedTerms"]
            if (
                result["taskRef"]["agentId"] != str(self.provider)
                or terms["requestId"] != str(request_id)
                or terms["capabilityRef"]["providerAgentId"] != str(self.provider)
                or terms["requestUnitRef"]["authorityAgentId"] != terms["rootGoalRef"]["agentId"]
                or terms["requestUnitRef"]["goalId"] != terms["rootGoalRef"]["goalId"]
            ):
                raise ServiceFault("invalid_service_response")
        return result

    def task(self, task_id: UUID) -> dict[str, Any]:
        """Inspect an accepted task without obtaining its input or an execution permit."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base + f"/tasks/{task_id}",
            "peer:task:read",
            "TaskView",
            200,
            None,
            on_token=self.on_token,
        )
        if (
            result["taskRef"] != {"agentId": str(self.provider), "taskId": str(task_id)}
            or (
                result["requesterAgentId"] != str(self.requester)
                and result["acceptedTerms"]["rootGoalRef"]["agentId"] != str(self.requester)
            )
            or result["acceptedTerms"]["capabilityRef"]["providerAgentId"] != str(self.provider)
            or type(result["revision"]) is not int
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def delegation_authority(
        self, task_id: UUID, *, deadline: float | None = None
    ) -> dict[str, Any]:
        """Read bounded parent state as its recorded original allowance authority."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base + f"/tasks/{task_id}/delegation",
            "peer:task:read",
            "DelegationAuthority",
            200,
            None,
            on_token=self.on_token,
            deadline=deadline,
        )
        if result["task"]["taskRef"] != {
            "agentId": str(self.provider),
            "taskId": str(task_id),
        } or result["task"]["acceptedTerms"]["rootGoalRef"]["agentId"] != str(self.requester):
            raise ServiceFault("invalid_service_response")
        return result

    def close(self) -> None:
        """Close this transport without taking ownership of caller identity credentials."""
        self._http.close()
