"""Review and explicitly activate immutable owner definitions using fresh DPoP."""

from __future__ import annotations

import hashlib
import ssl
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.identity import ServiceTokenClient
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.limits import validate_limits
from mycelial.policy import (
    definition_reference,
    parse_policy_toml,
    validate_policy,
    verify_definition,
)
from mycelial.services.contracts import validate_record
from mycelial.services.goal_client import strict_integers
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import PageRequest, encode_component


def definition_path(reference: dict[str, str]) -> str:
    """Encode exact selectors once without letting them choose a destination."""
    validate_record("DefinitionRef", reference)
    return "definitions/" + "/".join(
        encode_component(reference[key]) for key in ("name", "version", "sha256")
    )


class PolicyClient:
    """Use only the operator-selected agent origin and owner-management authority."""

    def __init__(
        self,
        origin: str,
        agent_id: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Bind the transport independently of references returned by the service."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.base = f"{origin}v1/owner/agents/{agent_id}/"
        self.agent_id, self.session = agent_id, session
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def _request(
        self, method: str, suffix: str, schema: str, status: int, content: bytes | None = None
    ) -> dict[str, Any]:
        return authenticated_request(
            self._http,
            self.session,
            method,
            self.base + suffix,
            "owner:records:read" if method == "GET" else "owner:policy:manage",
            schema,
            status,
            content,
        )

    def register(self, kind: str, body: dict[str, Any], *, command_id: UUID) -> dict[str, Any]:
        """Register a semantic identity for review; this never activates it."""
        registration: dict[str, Any] = {"commandId": str(command_id), "kind": kind, "body": body}
        validate_record("DefinitionRegistration", registration)
        if kind == "policy":
            validate_policy(body)
        if kind == "limits":
            validate_limits(body)
        if kind == "renewal_policy":
            strict_integers(
                body, ("intervalSeconds", "targetRequestRemaining", "targetRevisionRemaining")
            )
        encoded = rfc8785.dumps(registration)
        reference = definition_reference(body)
        result = self._request("POST", "definitions", "ApiReceipt", 201, encoded)
        if (
            result["commandId"] != str(command_id)
            or result["bodySha256"] != hashlib.sha256(encoded).hexdigest()
            or result["statusPath"]
            != f"/v1/owner/agents/{self.agent_id}/" + definition_path(reference)
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def register_toml(self, content: bytes, *, command_id: UUID) -> dict[str, Any]:
        """Normalise bounded strict TOML before using the same authoritative JSON API."""
        return self.register("policy", parse_policy_toml(content), command_id=command_id)

    def read(self, reference: dict[str, str]) -> dict[str, Any]:
        """Review the exact registered body; a substituted identity is a failed response."""
        result = self._request("GET", definition_path(reference), "DefinitionRegistration", 200)
        return verify_definition(result, reference)

    def change(
        self,
        kind: str,
        reference: dict[str, str],
        expected_revision: int,
        *,
        command: str = "activate",
        command_id: UUID,
    ) -> dict[str, Any]:
        """Activate or revoke an exact digest under monotonic compare-and-swap control."""
        # Canonical JSON normalises integral floats; reject them before encoding
        # so the SDK preserves the server's strict revision contract.
        if type(expected_revision) is not int:
            raise ServiceFault("invalid_request", 400)
        body: dict[str, Any] = {
            "commandId": str(command_id),
            "expectedRevision": expected_revision,
            "kind": kind,
            "definitionRef": reference,
            "command": command,
        }
        validate_record("ActivationCommand", body)
        result = self._request(
            "POST", "activations", "DefinitionActivation", 200, rfc8785.dumps(body)
        )
        if (
            result["agentId"] != str(self.agent_id)
            or result["kind"] != kind
            or result["definitionRef"] != reference
            or result["revision"] != expected_revision + 1
            or result["state"] != ("active" if command == "activate" else "revoked")
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def activations(self, page: PageRequest | None = None) -> dict[str, Any]:
        """List bounded owner-private activation history; cursor conveys no authority."""
        page = page or PageRequest()
        query = PageQuery(page).query_string(directory=False)
        result = self._request("GET", "activations?" + query, "DefinitionActivationPage", 200)
        if len(result["items"]) > page.limit or any(
            item["agentId"] != str(self.agent_id) for item in result["items"]
        ):
            raise ServiceFault("invalid_service_response")
        return result

    def close(self) -> None:
        """Close the transport without taking ownership of its authentication session."""
        self._http.close()
