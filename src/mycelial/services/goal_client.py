"""Submit and control owner goals without granting planning or execution authority."""

from __future__ import annotations

import ssl
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.services.contracts import validate_record
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import PageRequest


def strict_integers(value: dict[str, Any], fields: tuple[str, ...]) -> None:
    """Reject JSON floats and booleans before canonicalization erases their types."""
    if any(field in value and type(value[field]) is not int for field in fields):
        raise ServiceFault("invalid_request", 400)


class GoalClient:
    """Bind every owner response to the selected agent and requested goal identity."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Use an operator-selected HTTPS origin, never a response-selected endpoint."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent_id, self.session = agent_id, session
        self.base = f"{origin}v1/owner/agents/{agent_id}/goals"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(
        self,
        method: str,
        suffix: str,
        schema: str,
        status: int = 200,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            method,
            self.base + suffix,
            "owner:records:read" if method == "GET" else "owner:goal:manage",
            schema,
            status,
            None if body is None else rfc8785.dumps(body),
        )

    def _record(self, record: dict[str, Any], goal: UUID | None = None) -> dict[str, Any]:
        try:
            strict_integers(record, ("revision", "priority"))
            strict_integers(
                record["workBudget"],
                ("requestLimit", "requestsUsed", "revisionLimit", "revisionsUsed"),
            )
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        if record["goalRef"]["agentId"] != str(self.agent_id) or (
            goal is not None and record["goalRef"]["goalId"] != str(goal)
        ):
            raise ServiceFault("invalid_service_response")
        return record

    def submit(self, body: dict[str, Any]) -> dict[str, Any]:
        """Retain the caller's command/goal identity across explicit business retries."""
        strict_integers(body, ("requestLimit", "revisionLimit", "priority"))
        validate_record("GoalSubmission", body)
        return self._record(
            self._request("POST", "", "GoalRecord", 201, body), UUID(body["goalId"])
        )

    def read(self, goal_id: UUID) -> dict[str, Any]:
        """Inspect cumulative usage separately from lifecycle and satisfaction."""
        return self._record(self._request("GET", f"/{goal_id}", "GoalRecord"), goal_id)

    def plan(self, goal_id: UUID) -> dict[str, Any]:
        """Read a proposal bound to the exact selected agent and goal."""
        result = self._request("GET", f"/{goal_id}/plan", "PlanRevision")
        if result["goalRef"] != {"agentId": str(self.agent_id), "goalId": str(goal_id)}:
            raise ServiceFault("invalid_service_response")
        try:
            strict_integers(result, ("revision",))
            from mycelial.planning import validate_graph

            validate_graph(result["steps"])
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        return result

    def goals(self, page: PageRequest | None = None) -> dict[str, Any]:
        """Read one bounded owner-private page."""
        result = self._request(
            "GET",
            "?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "GoalRecordPage",
        )
        for record in result["items"]:
            self._record(record)
        return result

    def work(self, goal_id: UUID, page: PageRequest | None = None) -> dict[str, Any]:
        """Inspect late task/result references and independently observed stopping outcomes."""
        result = self._request(
            "GET",
            f"/{goal_id}/work?" + PageQuery(page or PageRequest()).query_string(directory=False),
            "GoalWorkPage",
        )
        expected = {"agentId": str(self.agent_id), "goalId": str(goal_id)}
        if result["goalRef"] != expected:
            raise ServiceFault("invalid_service_response")
        for record in result["items"]:
            self._work_record(record, expected)
        return result

    @staticmethod
    def _work_record(record: dict[str, Any], expected: dict[str, str]) -> None:
        if (
            record["goalRef"] != expected
            or type(record["revision"]) is not int
            or ("providerRevision" in record and type(record["providerRevision"]) is not int)
            or ("taskRef" in record and record["taskRef"]["agentId"] != record["providerAgentId"])
        ):
            raise ServiceFault("invalid_service_response")

    def cancel_work(
        self,
        goal_id: UUID,
        request_id: UUID,
        expected_revision: int,
        *,
        command_id: UUID,
    ) -> dict[str, Any]:
        """Request stopping of a known task while preserving a terminal root's lifecycle."""
        strict_integers({"expectedRevision": expected_revision}, ("expectedRevision",))
        body: dict[str, Any] = dict(
            commandId=str(command_id),
            goalId=str(goal_id),
            requestId=str(request_id),
            expectedRevision=expected_revision,
            command="cancel",
        )
        validate_record("GoalWorkCommand", body)
        result = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base + f"/{goal_id}/work/{request_id}/commands",
            "owner:task:manage",
            "GoalWorkRecord",
            202,
            rfc8785.dumps(body),
        )
        self._work_record(result, {"agentId": str(self.agent_id), "goalId": str(goal_id)})
        if result["requestId"] != str(request_id):
            raise ServiceFault("invalid_service_response")
        return result

    def change(
        self,
        goal_id: UUID,
        expected_revision: int,
        *,
        command: str,
        command_id: UUID,
        new_request_limit: int | None = None,
    ) -> dict[str, Any]:
        """Apply explicit owner controls with exact command identity and revision."""
        body: dict[str, Any] = {
            "commandId": str(command_id),
            "goalId": str(goal_id),
            "expectedRevision": expected_revision,
            "command": command,
        }
        if new_request_limit is not None:
            body["newRequestLimit"] = new_request_limit
        strict_integers(body, ("expectedRevision", "newRequestLimit"))
        validate_record("GoalCommand", body)
        return self._record(
            self._request("POST", f"/{goal_id}/commands", "GoalRecord", body=body), goal_id
        )

    def close(self) -> None:
        """Release only this client's transport; session ownership remains with its caller."""
        self._http.close()
