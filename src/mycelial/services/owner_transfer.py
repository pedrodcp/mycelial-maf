"""Carry an owner's own original file bytes over the owner artifact routes.

Implements ``declareArtifactOwner``, ``uploadArtifactOwner``, ``readArtifactOwner`` and
``downloadArtifactOwner`` (scope ``owner:artifact:manage``). ``ArtifactStore`` keeps every
decision: owner authority, active policy, quota, length, digest and expiry. This module only

- checks that a declaration describes an original file of this owner;
- holds that declaration for a short time in memory (it is not a commitment);
- moves the bytes with fixed time, size and concurrency bounds.

Errors are fixed reason codes. No content, path or caller text is echoed.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, BinaryIO, cast
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifacts import ArtifactStore, stamp
from mycelial.services.contracts import validate_record
from mycelial.services.received_transfer import (
    DECLARATION_BYTES,
    DECLARATION_SECONDS,
    IDLE_SECONDS,
    MAX_DECLARATIONS,
    BodyStream,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body


@dataclass(frozen=True)
class _Declaration:
    record: dict[str, Any]
    expires: float


class OwnerDownload:
    """Give one bounded reader to an HTTP response; never close it during a read."""

    def __init__(self, artifacts: ArtifactStore, identity: AuthenticatedIdentity, artifact: UUID):
        """Open the stored bytes and hold the first chunk, so a refusal is still an error."""
        self._reader = artifacts.open(identity, artifact)
        self._lock = threading.Lock()
        self.size = int(self._reader.row["size_bytes"])
        self.first = self._reader.read()

    def read(self) -> bytes:
        """Return the next chunk after new authority and expiry checks."""
        with self._lock:
            return self._reader.read()

    def close(self) -> None:
        """Free the stream place after a read that still runs has ended."""
        with self._lock:
            self._reader.close()


class OwnerUpload:
    """One admitted upload: the HTTP side feeds chunks, ``run`` commits in a worker thread."""

    def __init__(
        self,
        transfers: OwnerTransfers,
        identity: AuthenticatedIdentity,
        record: dict[str, Any],
        stream: BodyStream,
    ) -> None:
        """Hold one declaration and its body stream until ``run`` ends."""
        self._transfers, self._identity, self._record = transfers, identity, record
        self.stream = stream
        self._started = threading.Event()

    def run(self) -> dict[str, Any]:
        """Commit through ``ArtifactStore.put`` and return the available manifest."""
        self._started.set()
        record = self._record
        key = (self._identity.principal_id, record["artifactId"])
        try:
            manifest = self._transfers.artifacts.put(
                self._identity,
                UUID(record["artifactId"]),
                cast(BinaryIO, self.stream),
                size=record["sizeBytes"],
                sha256=record["contentSha256"],
                media_type=record["mediaType"],
                classification=record["retention"]["classification"],
                context=record["context"],
                delete_by=datetime.fromisoformat(record["retention"]["deleteBy"]),
            )
            validate_record("ArtifactManifest", manifest)
            self._transfers.forget(key)
            return manifest
        finally:
            self.stream.close()
            self._transfers.release(key)

    def discard_unstarted(self) -> None:
        """Free the place only when the worker thread never started this upload."""
        if not self._started.is_set():
            self.stream.abort()
            self._transfers.release((self._identity.principal_id, self._record["artifactId"]))


class OwnerTransfers:
    """Admit bounded uploads and downloads of an owner's own files."""

    def __init__(self, artifacts: ArtifactStore, *, idle_seconds: float = IDLE_SECONDS) -> None:
        """Use the store's own fixed number of concurrent transfers."""
        self.artifacts, self.store = artifacts, artifacts.store
        self._slots = threading.BoundedSemaphore(artifacts.limits.concurrent)
        self._idle = idle_seconds
        self._lock = threading.Lock()
        self._declarations: dict[tuple[UUID, str], _Declaration] = {}
        self._active: set[tuple[UUID, str]] = set()

    def declare(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Check one original file of this owner; reserve no storage and accept no byte."""
        if len(content) > DECLARATION_BYTES:
            raise ServiceFault("payload_too_large", 413)
        record = decode_body(content)
        validate_record("ArtifactDeclaration", record)
        retention, settings = record["retention"], self.store.settings
        origin = {
            "authorityAgentId": settings.instance_id,
            "artifactId": record["artifactId"],
            "sha256": record["contentSha256"],
            "originalOwnerId": settings.owner_id,
        }
        # Derived data needs its own provenance path. It must not become an original here.
        if (
            retention["originalOwnerId"] != settings.owner_id
            or retention["sourceRefs"]
            or retention["sourceDeleteBy"]
            or retention["originRefs"] != [origin]
        ):
            raise ServiceFault("artifact_origin_invalid", 403)
        if record["sizeBytes"] > self.artifacts.limits.object_bytes:
            raise ServiceFault("payload_too_large", 413)
        if datetime.fromisoformat(retention["deleteBy"]) <= datetime.now(UTC):
            raise ServiceFault("invalid_request", 400)
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.artifacts.origins._owner(connection, identity)
                policy, _ = self.artifacts.origins.policy.current(connection, "policy")
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        if retention["policyRef"] != policy["definitionRef"]:
            # The owner must know which policy keeps the file.
            raise ServiceFault("conflict", 409)
        key = (identity.principal_id, record["artifactId"])
        with self._lock:
            now = time.monotonic()
            self._declarations = {
                name: value for name, value in self._declarations.items() if value.expires > now
            }
            if key in self._active:
                raise ServiceFault("artifact_busy", 409)
            if key not in self._declarations and len(self._declarations) >= MAX_DECLARATIONS:
                raise ServiceFault("busy", 429)
            self._declarations[key] = _Declaration(record, now + DECLARATION_SECONDS)
        manifest = {
            "artifactRef": {
                "ownerAgentId": settings.instance_id,
                "artifactId": record["artifactId"],
                "sha256": record["contentSha256"],
            },
            "sizeBytes": record["sizeBytes"],
            "contentSha256": record["contentSha256"],
            "mediaType": record["mediaType"],
            "context": record["context"],
            "state": "reserved",
            "retention": retention,
            "createdAt": stamp(datetime.now(UTC)),
            "revision": 1,
        }
        validate_record("ArtifactManifest", manifest)
        return manifest

    def begin(
        self, identity: AuthenticatedIdentity, artifact: UUID, content_length: int | None
    ) -> OwnerUpload:
        """Admit one upload for a live declaration, or refuse before the first byte."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.artifacts.origins._owner(connection, identity)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        key = (identity.principal_id, str(artifact))
        with self._lock:
            declared = self._declarations.get(key)
            if declared is None or declared.expires <= time.monotonic():
                raise ServiceFault("artifact_declaration_required", 409)
            size = declared.record["sizeBytes"]
            if content_length != size:
                too_large = content_length is not None and content_length > size
                raise ServiceFault(
                    "payload_too_large" if too_large else "invalid_request",
                    413 if too_large else 400,
                )
            if key in self._active:
                raise ServiceFault("artifact_busy", 409)
            if not self._slots.acquire(blocking=False):
                raise ServiceFault("busy", 429)
            self._active.add(key)
        stream = BodyStream(size, declared.record["retention"], self._idle)
        return OwnerUpload(self, identity, declared.record, stream)

    def release(self, key: tuple[UUID, str]) -> None:
        """Free the transfer place one time."""
        with self._lock:
            if key in self._active:
                self._active.discard(key)
                self._slots.release()

    def forget(self, key: tuple[UUID, str]) -> None:
        """Remove a declaration after its commit; a failed upload can use it again."""
        with self._lock:
            self._declarations.pop(key, None)

    def manifest(self, identity: AuthenticatedIdentity, artifact: UUID) -> dict[str, Any]:
        """Read the manifest of one available file."""
        manifest = self.artifacts.manifest(identity, artifact)
        validate_record("ArtifactManifest", manifest)
        return manifest

    def download(self, identity: AuthenticatedIdentity, artifact: UUID) -> OwnerDownload:
        """Open one available file; each chunk has new authority and expiry checks."""
        return OwnerDownload(self.artifacts, identity, artifact)
