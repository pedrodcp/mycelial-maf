"""Send a disclosed task-input artifact to its provider over the approved peer routes.

This is the requester side of ticket 58, an installed SDK seam like
``WorkRequester``. ``DisclosureBroker`` still decides, claims and guards the
disclosure; this module only carries its bytes:

1. ``send_task_input`` prepares the disclosure, submits the offer through the
   provider's existing ``disclosure-offers`` route, then dispatches it;
2. the installed ``DisclosureTarget`` declares the artifact
   (``declareArtifactPeer``) and streams it (``uploadArtifactPeer``), pulling each
   chunk through the broker's guarded ``DisclosureStream``, so withdrawn authority
   stops the next chunk.

The endpoint comes only from the operator-pinned peer authority; nothing in an
offer, declaration or response selects a destination. The provider's manifest is
byte-custody evidence only, never acceptance, execution or deletion.
"""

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
from mycelial.identity._http import IdentityHttp
from mycelial.identity._wire import canonical_uri
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import (
    DisclosureBroker,
    DisclosureOffer,
    DisclosureSendRecord,
    DisclosureStream,
    DisclosureTarget,
)
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.settings import ServiceFault
from mycelial.services.transport import authenticated_request
from mycelial.services.wire import require_response

SCOPE = "peer:artifact:transfer"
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


class ArtifactTransferClient:
    """Declare and upload one artifact to exactly one pinned provider service."""

    def __init__(
        self,
        origin: str,
        provider: UUID,
        session: ServiceTokenClient,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        on_token: Callable[[str], None] | None = None,
    ) -> None:
        """Pin an operator/directory-verified endpoint and the outgoing agent identity."""
        if canonical_uri(origin) != origin or not origin.endswith("/"):
            raise ValueError("canonical_service_origin_required")
        self.provider, self.session, self.on_token = provider, session, on_token
        self.base = f"{origin}v1/agents/{provider}/artifacts"
        self._http = IdentityHttp(tls, transport, request_deadline=10)

    def declare(self, declaration: dict[str, Any]) -> dict[str, Any]:
        """Declare the transfer; the provider matches it to the stored offer."""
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
            on_token=self.on_token,
        )
        if (
            manifest["state"] != "reserved"
            or not _same_transfer(manifest, declaration)
            or manifest["artifactRef"]["artifactId"] != declaration["artifactId"]
            or manifest["artifactRef"]["sha256"] != declaration["contentSha256"]
            or manifest["retention"] != declaration["retention"]
        ):
            raise ServiceFault("invalid_service_response")
        return manifest

    def upload(
        self, declaration: dict[str, Any], next_chunk: Callable[[], bytes]
    ) -> dict[str, Any]:
        """Stream the declared bytes; return the provider's ``available`` manifest."""
        validate_record("ArtifactDeclaration", declaration)
        uri = f"{self.base}/{declaration['artifactId']}/content"
        try:
            token = self.session.fetch_token(SCOPE)
            if self.on_token is not None:
                self.on_token(token.value)
            proof = create_dpop_proof(
                self.session.proof_key, "PUT", canonical_uri(uri), access_token=token.value
            )
            response = self._http.upload(
                uri,
                next_chunk,
                declaration["sizeBytes"],
                headers={"Authorization": f"DPoP {token.value}", "DPoP": proof},
            )
        except IdentityUnavailable:
            # The provider may or may not have committed: retry with the same
            # declaration; a committed object returns the same manifest.
            raise ServiceFault("temporarily_unavailable") from None
        if response.status != 200:
            raise ServiceFault(_ERRORS.get(response.status, "temporarily_unavailable"))
        manifest = response.data
        require_response(manifest)
        try:
            validate_record("ArtifactManifest", manifest)
        except ServiceFault:
            raise ServiceFault("invalid_service_response") from None
        if (
            manifest["state"] != "available"
            or manifest["artifactRef"]["ownerAgentId"] != str(self.provider)
            or manifest["artifactRef"]["sha256"] != declaration["contentSha256"]
            or manifest["contentSha256"] != declaration["contentSha256"]
            or manifest["sizeBytes"] != declaration["sizeBytes"]
            or manifest["mediaType"] != declaration["mediaType"]
            or manifest["context"] != declaration["context"]
            or datetime.fromisoformat(manifest["retention"]["deleteBy"])
            > datetime.fromisoformat(declaration["retention"]["deleteBy"])
        ):
            raise ServiceFault("invalid_service_response")
        return manifest

    def read(self, artifact: UUID) -> dict[str, Any]:
        """Read the manifest of a file that this sender gave to an open task.

        ``artifact`` is the provider's identifier, from the manifest that ``upload`` gives.
        """
        manifest = authenticated_request(
            self._http,
            self.session,
            "GET",
            f"{self.base}/{artifact}",
            SCOPE,
            "ArtifactManifest",
            200,
            None,
            on_token=self.on_token,
        )
        reference = manifest["artifactRef"]
        if (
            manifest["state"] != "available"
            or reference["ownerAgentId"] != str(self.provider)
            or reference["artifactId"] != str(artifact)
            or type(manifest["sizeBytes"]) is not int
        ):
            raise ServiceFault("invalid_service_response")
        return manifest

    def download(self, artifact: UUID, write: Callable[[bytes], object]) -> dict[str, Any]:
        """Get those bytes back and check them; use them only after this returns."""
        manifest = self.read(artifact)
        digest = hashlib.sha256()
        uri = f"{self.base}/{artifact}/content"

        def checked(chunk: bytes) -> None:
            digest.update(chunk)
            write(chunk)

        try:
            token = self.session.fetch_token(SCOPE)
            if self.on_token is not None:
                self.on_token(token.value)
            proof = create_dpop_proof(
                self.session.proof_key, "GET", canonical_uri(uri), access_token=token.value
            )
            response = self._http.download(
                uri,
                checked,
                manifest["sizeBytes"],
                headers={"Authorization": f"DPoP {token.value}", "DPoP": proof},
            )
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        if response.status != 200:
            raise ServiceFault(_ERRORS.get(response.status, "temporarily_unavailable"))
        if digest.hexdigest() != manifest["contentSha256"]:
            raise ServiceFault("invalid_service_response")
        return manifest

    def close(self) -> None:
        """Release transport threads without taking ownership of caller credentials."""
        self._http.close()


def _same_transfer(manifest: dict[str, Any], declaration: dict[str, Any]) -> bool:
    return all(
        manifest[field] == declaration[field]
        for field in ("sizeBytes", "contentSha256", "mediaType", "context")
    )


def artifact_input_target(
    client: ArtifactTransferClient,
    *,
    artifact_id: UUID,
    size_bytes: int,
    media_type: str,
    on_manifest: Callable[[dict[str, Any]], None] | None = None,
) -> DisclosureTarget:
    """Build the broker's recipient transport for one task-input artifact.

    ``artifact_id``, ``size_bytes`` and ``media_type`` come from the sender's own
    local manifest, never from the recipient.
    """

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        binding = offer.binding
        declaration = {
            "commandId": binding["actionId"],
            "artifactId": str(artifact_id),
            "context": binding["context"],
            "sizeBytes": size_bytes,
            "contentSha256": binding["dataSha256"],
            "mediaType": media_type,
            "retention": stream.retention,
        }
        client.declare(declaration)

        def next_chunk() -> bytes:
            # Every chunk passes the broker's fresh authority guard before leaving.
            return b"" if stream.complete else stream.read()

        manifest = client.upload(declaration, next_chunk)
        if not stream.complete:
            raise ServiceFault("disclosure_incomplete")
        if on_manifest is not None:
            on_manifest(manifest)

    return DisclosureTarget(client.provider, deliver)


def send_task_input(
    broker: DisclosureBroker,
    offers: DisclosureClient,
    session: object,
    action: UUID,
    artifact: UUID,
    *,
    purpose: str,
) -> DisclosureSendRecord:
    """Disclose one accepted task's input artifact to its provider and send its bytes.

    ``broker`` must be installed with the sender's ``ArtifactStore``, a context
    authority for the accepted task, and an ``artifact_input_target``. The offer is
    submitted first, so the provider can claim every original authority before any
    byte is read; ``dispatch`` then streams the bytes through the target.
    """
    offer = broker.prepare(session, action, action, artifact, purpose=purpose)
    offers.offer({"binding": offer.binding, "decisions": offer.decisions})
    return broker.dispatch(session, action)
