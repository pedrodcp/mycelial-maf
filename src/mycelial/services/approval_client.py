"""Review exact operation approvals and issue explicit owner grant/revoke commands."""

from __future__ import annotations

import ssl
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.approvals import validate_approval
from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.services.contracts import validate_record
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import PageRequest


class ApprovalClient:
    """Use an owner session; an approval response never authorises the caller to dispatch."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Bind one operator-selected control origin independently of response references."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent_id, self.session = agent_id, session
        self.base = f"{origin}v1/owner/agents/{agent_id}/approvals"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(
        self, method: str, suffix: str, schema: str, content: bytes | None = None
    ) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            method,
            self.base + suffix,
            "owner:records:read" if method == "GET" else "owner:approval:manage",
            schema,
            200,
            content,
        )

    def _record(self, value: dict[str, Any], approval_id: UUID | None = None) -> dict[str, Any]:
        try:
            record = validate_approval(value)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        if record["binding"]["agentId"] != str(self.agent_id) or (
            approval_id is not None and record["approvalId"] != str(approval_id)
        ):
            raise ServiceFault("invalid_service_response")
        return record

    def read(self, approval_id: UUID) -> dict[str, Any]:
        """Review the exact private binding and lifecycle, not an executable permission."""
        return self._record(self._request("GET", f"/{approval_id}", "ApprovalRecord"), approval_id)

    def change(
        self,
        approval_id: UUID,
        expected_revision: int,
        *,
        command: str,
        command_id: UUID,
        expires_at: str | None = None,
    ) -> dict[str, Any]:
        """Record an explicit grant/revocation under exact command/CAS identity."""
        if type(expected_revision) is not int or (command != "grant" and expires_at is not None):
            raise ServiceFault("invalid_request", 400)
        body: dict[str, Any] = {
            "commandId": str(command_id),
            "approvalId": str(approval_id),
            "expectedRevision": expected_revision,
            "command": command,
        }
        if expires_at is not None:
            body["expiresAt"] = expires_at
        validate_record("ApprovalCommand", body)
        result = self._record(
            self._request(
                "POST", f"/{approval_id}/commands", "ApprovalRecord", rfc8785.dumps(body)
            ),
            approval_id,
        )
        if result["revision"] != expected_revision + 1 or result["state"] != (
            "granted" if command == "grant" else "revoked"
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def approvals(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read bounded private pages, rechecking each record's local binding."""
        page = page or PageRequest()
        result = self._request(
            "GET", "?" + PageQuery(page).query_string(directory=False), "ApprovalRecordPage"
        )
        if len(result["items"]) > page.limit:
            raise ServiceFault("invalid_service_response")
        result["items"] = [self._record(item) for item in result["items"]]
        return result

    def close(self) -> None:
        """Close transport without taking ownership of the caller's authentication session."""
        self._http.close()
