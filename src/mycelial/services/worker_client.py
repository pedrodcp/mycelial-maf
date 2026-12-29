"""Read authorised owner task progress and bounded retained result bytes."""

from __future__ import annotations

import ssl
from typing import Any
from uuid import UUID

import httpx2

from mycelial.identity import ServiceTokenClient, create_dpop_proof
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import PageRequest


class WorkerClient:
    """Use fresh owner proofs; a task ID or peer token never grants owner result access."""

    def __init__(
        self,
        origin: str,
        agent: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Bind the trusted owner service origin, with finite response/deadline limits."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent, self.session = agent, session
        self.base = f"{origin}v1/owner/agents/{agent}/tasks"
        self._http = IdentityHttp(tls, transport, request_deadline=10)
        self._pages = IdentityHttp(tls, transport, response_limit=1048576, request_deadline=10)
        self._content = IdentityHttp(
            tls, transport, response_limit=16777216, binary_response=True, request_deadline=10
        )

    def task(self, task: UUID) -> dict[str, Any]:
        """Read independent execution, output-schema and requester-validation outcomes."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{task}",
            "owner:records:read",
            "TaskView",
            200,
            None,
        )
        if (
            result["taskRef"] != {"agentId": str(self.agent), "taskId": str(task)}
            or type(result["revision"]) is not int
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def tasks(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read one bounded page of this owner's tasks; a cursor grants no authority."""
        result = authenticated_request(
            self._pages,
            self.session,
            "GET",
            f"{self.base}?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "owner:records:read",
            "TaskViewPage",
            200,
            None,
        )
        if any(item["taskRef"]["agentId"] != str(self.agent) for item in result["items"]):
            raise ServiceFault("invalid_service_response")
        return result

    def cancel(
        self,
        task: UUID,
        expected_revision: int,
        *,
        command_id: UUID,
        reason: str = "owner_cancelled",
        reason_ref: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record a revision-bound request; read task() separately for later stopping evidence."""
        import rfc8785

        from mycelial.services.contracts import validate_record

        body: dict[str, Any] = dict(
            commandId=str(command_id),
            taskId=str(task),
            expectedRevision=expected_revision,
            command="cancel",
            reasonCode=reason,
        )
        if reason_ref is not None:
            validate_record("ArtifactRef", reason_ref)
            body["reasonRef"] = dict(reason_ref)
        validate_record("TaskControlCommand", body)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            f"{self.base}/{task}/commands",
            "owner:task:manage",
            "TaskView",
            202,
            rfc8785.dumps(body),
        )
        if result["taskRef"] != {"agentId": str(self.agent), "taskId": str(task)}:
            raise ServiceFault("invalid_service_response")
        return result

    def recovery(self, task: UUID) -> dict[str, Any]:
        """Inspect a durable recovery decision without granting continuation authority."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{task}/recovery",
            "owner:records:read",
            "RecoveryDecision",
            200,
            None,
        )
        if result["taskRef"] != {"agentId": str(self.agent), "taskId": str(task)}:
            raise ServiceFault("invalid_service_response")
        return result

    def scheduling(self, task: UUID) -> dict[str, Any]:
        """Read observed owner priority/readiness; a snapshot is never a start permit."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{task}/scheduling",
            "owner:records:read",
            "SchedulingSnapshot",
            200,
            None,
        )
        if result["taskRef"] != {"agentId": str(self.agent), "taskId": str(task)}:
            raise ServiceFault("invalid_service_response")
        return result

    def children(self, task: UUID, *, limit: int = 25, cursor: str | None = None) -> dict[str, Any]:
        """Read bounded owner-only child progress; task identities grant no authority."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{task}/children?"
            + PageQuery(PageRequest(limit, cursor)).query_string(directory=False),
            "owner:records:read",
            "DelegationProgress",
            200,
            None,
        )
        if result["taskRef"] != {"agentId": str(self.agent), "taskId": str(task)}:
            raise ServiceFault("invalid_service_response")
        return result

    def capacity(self) -> dict[str, Any]:
        """Read desired capacity and all committed reservations, including uncertainty."""
        result = authenticated_request(
            self._http,
            self.session,
            "GET",
            self.base.removesuffix("tasks") + "capacity",
            "owner:records:read",
            "CapacitySnapshot",
            200,
            None,
        )
        if result["agentId"] != str(self.agent):
            raise ServiceFault("invalid_service_response")
        return result

    def result(self, task: UUID) -> bytes:
        """Download a bounded result from the exact owner route without following redirects."""
        uri = f"{self.base}/{task}/result"
        try:
            if isinstance(self.session, HumanLogin):
                token = self.session.refresh()
                proof = self.session.proof(token, "GET", uri)
            else:
                token = self.session.fetch_token("owner:records:read")
                proof = create_dpop_proof(
                    self.session.proof_key, "GET", uri, access_token=token.value
                )
            response = self._content.request(
                "GET", uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": proof}
            )
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        if response.status != 200:
            codes = {
                401: "unauthenticated",
                403: "forbidden",
                404: "not_found",
                410: "content_expired",
                429: "rate_limited",
                503: "temporarily_unavailable",
            }
            raise ServiceFault(
                codes.get(response.status, "invalid_service_response"), response.status
            )
        if response.headers.get("content-type") != "application/octet-stream":
            raise ServiceFault("invalid_service_response")
        return response.content

    def close(self) -> None:
        """Close transports without revoking or closing caller-owned credentials."""
        self._http.close()
        self._pages.close()
        self._content.close()
