"""Send, read and get an owner's own files through the owner artifact routes."""

from __future__ import annotations

import hashlib
import ssl
from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import UUID

import httpx2
import rfc8785

from mycelial.identity import ServiceTokenClient, create_dpop_proof
from mycelial.identity._http import UPLOAD_SECONDS, IdentityHttp, IdentityResponse
from mycelial.identity._wire import canonical_uri
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import require_response

SCOPE = "owner:artifact:manage"
_ERRORS = {
    400: "invalid_request",
    401: "unauthenticated",
    403: "forbidden",
    404: "not_found",
    408: "transfer_idle",
    409: "conflict",
    410: "content_expired",
    413: "payload_too_large",
    429: "rate_limited",
    503: "temporarily_unavailable",
}


class ArtifactClient:
    """Use fresh owner proofs; a file identifier alone gives no access."""

    def __init__(
        self,
        origin: str,
        agent: UUID,
        session: HumanLogin | ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Bind the trusted owner service origin, with finite size and time limits."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.agent, self.session = agent, session
        self.base = f"{origin}v1/owner/agents/{agent}/artifacts"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def declaration(
        self,
        artifact: UUID,
        *,
        command_id: UUID,
        owner: UUID,
        size: int,
        sha256: str,
        media_type: str,
        classification: str,
        context: dict[str, Any],
        collected_at: datetime,
        delete_by: datetime,
        policy_ref: dict[str, Any],
    ) -> dict[str, Any]:
        """Describe one original file of this owner. The service pins its own collection time."""
        record: dict[str, Any] = {
            "commandId": str(command_id),
            "artifactId": str(artifact),
            "context": context,
            "sizeBytes": size,
            "contentSha256": sha256,
            "mediaType": media_type,
            "retention": {
                "originalOwnerId": str(owner),
                "collectedAt": collected_at.isoformat().replace("+00:00", "Z"),
                "deleteBy": delete_by.isoformat().replace("+00:00", "Z"),
                "classification": classification,
                "sourceRefs": [],
                "sourceDeleteBy": [],
                "originRefs": [
                    {
                        "authorityAgentId": str(self.agent),
                        "artifactId": str(artifact),
                        "sha256": sha256,
                        "originalOwnerId": str(owner),
                    }
                ],
                "policyRef": policy_ref,
            },
        }
        validate_record("ArtifactDeclaration", record)
        return record

    def declare(self, declaration: dict[str, Any]) -> dict[str, Any]:
        """Tell the service about a file; this keeps no byte and reserves no storage."""
        validate_record("ArtifactDeclaration", declaration)
        manifest = authenticated_request(
            self._http,
            self.session,
            "POST",
            self.base,
            SCOPE,
            "ArtifactManifest",
            201,
            rfc8785.dumps(declaration),
        )
        self._matches(manifest, declaration, "reserved")
        return manifest

    def upload(
        self, declaration: dict[str, Any], next_chunk: Callable[[], bytes]
    ) -> dict[str, Any]:
        """Send the declared bytes. After an uncertain result, declare and send them again."""
        validate_record("ArtifactDeclaration", declaration)
        uri = f"{self.base}/{declaration['artifactId']}/content"
        response = self._signed(
            "PUT",
            uri,
            lambda headers: self._http.upload(
                uri,
                next_chunk,
                declaration["sizeBytes"],
                headers=headers,
                # For a file that it already has, the service first checks its own copy.
                stall_seconds=UPLOAD_SECONDS,
            ),
        )
        manifest = response.data
        require_response(manifest)
        try:
            validate_record("ArtifactManifest", manifest)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        self._matches(manifest, declaration, "available")
        return manifest

    def read(self, artifact: UUID) -> dict[str, Any]:
        """Read the manifest of one available file."""
        manifest = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{artifact}",
            SCOPE,
            "ArtifactManifest",
            200,
            None,
        )
        reference = manifest["artifactRef"]
        if (
            manifest["state"] != "available"
            or reference["ownerAgentId"] != str(self.agent)
            or reference["artifactId"] != str(artifact)
            or type(manifest["sizeBytes"]) is not int
        ):
            raise ServiceFault("invalid_service_response")
        return manifest

    def download(self, artifact: UUID, write: Callable[[bytes], object]) -> dict[str, Any]:
        """Write the bytes and check their size and digest; use them only after this returns."""
        manifest = self.read(artifact)
        digest = hashlib.sha256()
        uri = f"{self.base}/{artifact}/content"

        def checked(chunk: bytes) -> None:
            digest.update(chunk)
            write(chunk)

        self._signed(
            "GET",
            uri,
            lambda headers: self._http.download(
                uri, checked, manifest["sizeBytes"], headers=headers
            ),
        )
        if digest.hexdigest() != manifest["contentSha256"]:
            raise ServiceFault("invalid_service_response")
        return manifest

    def _signed(
        self, method: str, uri: str, send: Callable[[dict[str, str]], IdentityResponse]
    ) -> IdentityResponse:
        try:
            if isinstance(self.session, HumanLogin):
                token = self.session.refresh()
                proof = self.session.proof(token, method, uri)
            else:
                token = self.session.fetch_token(SCOPE)
                proof = create_dpop_proof(
                    self.session.proof_key, method, uri, access_token=token.value
                )
            response = send({"Authorization": f"DPoP {token.value}", "DPoP": proof})
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        if response.status != 200:
            raise ServiceFault(
                _ERRORS.get(response.status, "temporarily_unavailable"),
                response.status if response.status in _ERRORS else 503,
            )
        return response

    def _matches(self, manifest: dict[str, Any], declaration: dict[str, Any], state: str) -> None:
        reference = manifest["artifactRef"]
        if (
            manifest["state"] != state
            or reference["ownerAgentId"] != str(self.agent)
            or reference["artifactId"] != declaration["artifactId"]
            or reference.get("sha256") != declaration["contentSha256"]
            or any(
                manifest[field] != declaration[field]
                for field in ("sizeBytes", "contentSha256", "mediaType", "context")
            )
            or manifest["retention"]["classification"] != declaration["retention"]["classification"]
            or datetime.fromisoformat(manifest["retention"]["deleteBy"])
            > datetime.fromisoformat(declaration["retention"]["deleteBy"])
        ):
            raise ServiceFault("invalid_service_response")

    def close(self) -> None:
        """Close the transport without revoking or closing caller-owned credentials."""
        self._http.close()
