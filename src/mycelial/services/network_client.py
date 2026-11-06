"""Typed SDK requests for the network's exact enrollment and discovery contracts."""

from __future__ import annotations

import ssl
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Literal, NotRequired, TypedDict, cast
from uuid import UUID, uuid4

import httpx2
import rfc8785

from mycelial.capabilities import CapabilityDefinition, ContractReference
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.client import ServiceTokenClient, create_dpop_proof
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.contracts import validate_record
from mycelial.services.pagination import DirectoryFilters, PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import PageRequest, encode_component


class MemberStatus(TypedDict):
    """Expose status facts without owner/principal or private record data."""

    agentId: str
    revision: int
    state: Literal["unknown", "requested", "approved", "suspended", "removed"]


class MembershipStatus(TypedDict):
    """Bind one fresh network response to its exact query."""

    queryId: str
    networkId: str
    checkedAt: str
    members: list[MemberStatus]


class MembershipRecord(TypedDict):
    """Expose an authority-owned admission record, never a caller's role assertion."""

    networkId: str
    agentId: str
    ownerId: str
    principalId: str
    state: Literal["requested", "approved", "suspended", "removed"]
    revision: int
    changedAt: str
    changedByPrincipalId: str
    reasonCode: str


class MembershipPage(TypedDict):
    """Return one finite administrator review page."""

    items: list[MembershipRecord]
    nextCursor: NotRequired[str]


class DirectoryEntry(TypedDict):
    """Keep discovery metadata separate from the complete capability definitions."""

    networkId: str
    agentId: str
    ownerId: str
    apiBaseUri: str
    capabilityRefs: list[ContractReference]
    availability: Literal["available", "draining", "unavailable"]
    reportedAt: str
    receivedAt: str
    revision: int


class DirectoryPage(TypedDict):
    """Return bounded metadata and an optional opaque continuation."""

    entries: list[DirectoryEntry]
    nextCursor: NotRequired[str]


class NetworkClient:
    """Use explicit human/service sessions with fresh proofs and strict wire validation."""

    def __init__(
        self,
        origin: str,
        network_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        control_origin: str | None = None,
    ) -> None:
        """Select an operator-configured network origin; no directory value selects trust."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_network_origin_required")
        if control_origin is not None and (
            canonical_uri(control_origin) != control_origin or not control_origin.endswith("/")
        ):
            raise ValueError("canonical_network_control_origin_required")
        self.origin, self.network_id, self.session = origin, network_id, session
        self.control_origin = control_origin or origin
        # Network schema publication can consume its five-second validation
        # budget before DB work; retain the ingress's bounded ten-second deadline.
        self._http = IdentityHttp(tls, transport, response_limit=1048576, request_deadline=10)

    def _request(
        self,
        method: str,
        suffix: str,
        scope: str,
        response_schema: str,
        *,
        body: Mapping[str, Any] | None = None,
        expected_status: int = 200,
    ) -> dict[str, Any]:
        origin = self.control_origin if scope == "network:membership:admin" else self.origin
        uri = f"{origin}v1/networks/{self.network_id}/{suffix}"
        content = rfc8785.dumps(body) if body is not None else None
        try:
            proof_uri = canonical_uri(uri.partition("?")[0])
        except ValueError:
            raise ServiceFault("invalid_request", 400) from None
        try:
            if isinstance(self.session, HumanLogin):
                token = self.session.refresh()
                proof = self.session.proof(token, method, proof_uri)
            else:
                token = self.session.fetch_token(scope)
                proof = create_dpop_proof(
                    self.session.proof_key, method, proof_uri, access_token=token.value
                )
            response = self._http.request(
                method,
                uri,
                content=content,
                headers={
                    "Authorization": f"DPoP {token.value}",
                    "DPoP": proof,
                    **({"Content-Type": "application/json"} if content is not None else {}),
                },
            )
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        if response.status != expected_status:
            if 200 <= response.status < 300:
                raise ServiceFault("invalid_service_response")
            codes = {
                400: "invalid_request",
                401: "unauthenticated",
                403: "forbidden",
                404: "not_found",
                409: "conflict",
                410: "content_expired",
                413: "payload_too_large",
                429: "rate_limited",
                503: "temporarily_unavailable",
            }
            raise ServiceFault(
                codes.get(response.status, "temporarily_unavailable"),
                response.status if response.status in codes else 503,
            )
        try:
            validate_record(response_schema, response.data)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        return response.data

    def enroll(
        self, agent: UUID, principal: UUID, api_base_uri: str, *, command_id: UUID
    ) -> MembershipRecord:
        """Request admission using registered identities; enrollment grants no approval."""
        body = {
            "commandId": str(command_id),
            "networkId": str(self.network_id),
            "agentId": str(agent),
            "principalId": str(principal),
            "apiBaseUri": api_base_uri,
        }
        validate_record("EnrollmentRequest", body)
        result = self._request(
            "POST",
            "enrollment",
            "network:membership:enroll",
            "MembershipRecord",
            body=body,
            expected_status=202,
        )
        if (
            result["networkId"] != str(self.network_id)
            or result["agentId"] != str(agent)
            or result["principalId"] != str(principal)
            or result["state"] != "requested"
            or result["revision"] != 1
        ):
            raise ServiceFault("invalid_service_response")
        return cast(MembershipRecord, result)

    def approve(
        self,
        agent: UUID,
        expected_revision: int,
        reason_code: str,
        *,
        command_id: UUID,
    ) -> MembershipRecord:
        """Submit one revision-checked administrator admission decision."""
        body = {
            "commandId": str(command_id),
            "agentId": str(agent),
            "expectedRevision": expected_revision,
            "state": "approved",
            "reasonCode": reason_code,
        }
        validate_record("MembershipCommand", body)
        result = self._request(
            "POST", "membership/commands", "network:membership:admin", "MembershipRecord", body=body
        )
        if (
            result["networkId"] != str(self.network_id)
            or result["agentId"] != str(agent)
            or result["state"] != "approved"
            or result["revision"] != expected_revision + 1
        ):
            raise ServiceFault("invalid_service_response")
        return cast(MembershipRecord, result)

    def members(self, page: PageRequest | None = None) -> MembershipPage:
        """Read the sole administrator's bounded admission queue."""
        query = PageQuery(page or PageRequest()).query_string(directory=False)
        result = self._request(
            "GET", f"membership?{query}", "network:membership:admin", "MembershipRecordPage"
        )
        self._check_page(result, "items")
        return cast(MembershipPage, result)

    def directory(
        self, page: PageRequest | None = None, filters: DirectoryFilters | None = None
    ) -> DirectoryPage:
        """Discover exact advertised contracts without receiving their complete bodies."""
        filters = filters or DirectoryFilters()
        query = PageQuery(page or PageRequest(), filters).query_string(directory=True)
        result = self._request(
            "GET", f"directory?{query}", "network:directory:read", "DirectoryPage"
        )
        self._check_page(result, "entries")
        for entry in result["entries"]:
            if (
                filters.agent_id is not None
                and entry["agentId"] != str(filters.agent_id)
                or filters.availability is not None
                and entry["availability"] != filters.availability
            ):
                raise ServiceFault("invalid_service_response")
            selectors = {
                key: value
                for key, value in (
                    ("name", filters.name),
                    ("version", filters.version),
                    ("sha256", filters.sha256),
                )
                if value is not None
            }
            if selectors and not any(
                all(ref[key] == value for key, value in selectors.items())
                for ref in entry["capabilityRefs"]
            ):
                raise ServiceFault("invalid_service_response")
            if any(ref["providerAgentId"] != entry["agentId"] for ref in entry["capabilityRefs"]):
                raise ServiceFault("invalid_service_response")
        return cast(DirectoryPage, result)

    def _check_page(self, result: dict[str, Any], field: str) -> None:
        entries = result[field]
        if any(row["networkId"] != str(self.network_id) for row in entries) or len(
            {row["agentId"] for row in entries}
        ) != len(entries):
            raise ServiceFault("invalid_service_response")
        try:
            PageRequest(cursor=result.get("nextCursor"))
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None

    def publish_capability(self, definition: CapabilityDefinition) -> CapabilityDefinition:
        """Publish exactly the supplied semantic body; never install executable behavior."""
        requested = definition.publication()
        result = self._request(
            "POST",
            "capabilities",
            "network:directory:publish",
            "CapabilityPublication",
            body=requested,
        )
        if rfc8785.dumps(result) != rfc8785.dumps(dict[str, Any](requested)):
            raise ServiceFault("invalid_service_response")
        return definition

    def capability(self, reference: ContractReference) -> CapabilityDefinition:
        """Fetch exactly the discovered provider/name/version/digest, with no substitution."""
        validate_record("ContractRef", dict(reference))
        parts = (
            reference["providerAgentId"],
            reference["name"],
            reference["version"],
            reference["sha256"],
        )
        suffix = "capabilities/" + "/".join(encode_component(part) for part in parts)
        result = self._request("GET", suffix, "network:directory:read", "CapabilityPublication")
        if result["contractRef"] != reference:
            raise ServiceFault("invalid_service_response")
        try:
            return CapabilityDefinition.from_publication(rfc8785.dumps(result))
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None

    def publish_endpoint(
        self,
        agent: UUID,
        api_base_uri: str,
        references: list[ContractReference],
        expected_revision: int,
        *,
        availability: Literal["available", "draining", "unavailable"] = "available",
        reported_at: str,
        command_id: UUID,
    ) -> DirectoryEntry:
        """Advertise only retained exact references and revision-checked contact metadata."""
        body = {
            "commandId": str(command_id),
            "networkId": str(self.network_id),
            "agentId": str(agent),
            "apiBaseUri": api_base_uri,
            "capabilityRefs": references,
            "availability": availability,
            "reportedAt": reported_at,
            "expectedRevision": expected_revision,
        }
        validate_record("DirectoryPublication", body)
        result = self._request(
            "PUT", f"directory/{agent}", "network:directory:publish", "DirectoryEntry", body=body
        )
        if (
            result["networkId"] != str(self.network_id)
            or result["agentId"] != str(agent)
            or result["apiBaseUri"] != api_base_uri
            or result["capabilityRefs"] != references
            or result["availability"] != availability
            or result["revision"] != expected_revision + 1
        ):
            raise ServiceFault("invalid_service_response")
        return cast(DirectoryEntry, result)

    def status(self, agents: list[UUID], *, query_id: UUID | None = None) -> MembershipStatus:
        """Reject substituted query/network/agent bindings before returning status facts."""
        body = {"queryId": str(query_id or uuid4()), "agentIds": [str(agent) for agent in agents]}
        validate_record("MembershipQuery", body)
        result = self._request(
            "POST",
            "membership/status",
            "network:membership:verify",
            "MembershipStatusResponse",
            body=body,
        )
        if (
            result["queryId"] != body["queryId"]
            or result["networkId"] != str(self.network_id)
            or [row["agentId"] for row in result["members"]] != body["agentIds"]
        ):
            raise ServiceFault("invalid_service_response")
        observed = datetime.fromisoformat(result["checkedAt"].replace("Z", "+00:00"))
        if abs((datetime.now(UTC) - observed).total_seconds()) > 5 or any(
            (row["state"] == "unknown") != (row["revision"] == 0) for row in result["members"]
        ):
            raise ServiceFault("invalid_service_response")
        return cast(MembershipStatus, result)

    def close(self) -> None:
        """Close the SDK transport; the caller retains ownership of its session."""
        self._http.close()
