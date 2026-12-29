"""Transfer opaque retained files at an explicitly installed compatibility boundary.

No peer route installs this object. Owner upload adapters authenticate the owner;
peer transports must use the existing exact-action DisclosureBroker. File bytes
never enter PostgreSQL, a control message, parser, log, or worker interpreter.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, cast
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifact_volume import ArtifactLimits, PrivateVolume
from mycelial.services.contracts import validate_record
from mycelial.services.origins import ORIGIN_METADATA_BYTES, OriginStore
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    require_storage_quota,
)
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.recovery_file_collection import FileCollectionCapture


__all__ = ["ArtifactLimits", "ArtifactStore", "PrivateVolume"]


def stamp(value: datetime) -> str:
    """Serialize an absolute UTC boundary without granting clock leeway."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class ArtifactStore:
    """Journal reservations and make only verified, durably committed files readable."""

    def __init__(
        self, store: ControlStore, root: Path, *, limits: ArtifactLimits | None = None
    ) -> None:
        """Bind one private volume exclusively to one agent database; never auto-provision it."""
        self.store, self.limits = store, limits or ArtifactLimits()
        self.origins = OriginStore(store)
        self.volume = PrivateVolume(root)

    def close(self) -> None:
        """Close the volume after all installed transfer adapters have drained."""
        self.volume.close()

    def _lock(self, connection: Connection) -> None:
        self.origins.lock(connection)
        # All stores sharing this DB serialize quota, stream admission and cleanup.
        connection.execute(
            text("DELETE FROM control.artifact_streams WHERE due_by<=clock_timestamp()")
        )

    def _row(self, connection: Connection, artifact: UUID) -> dict[str, Any]:
        if type(artifact) is not UUID:
            raise ServiceFault("invalid_request", 400)
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.manifest,p.origin_metadata FROM control.artifacts a "
                    "LEFT JOIN payload.artifacts p USING(artifact_id) WHERE artifact_id=:id"
                ),
                {"id": artifact},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        if row["manifest"] is None:
            raise ServiceFault("content_expired", 410)
        return dict(row)

    def _available(self, connection: Connection, artifact: UUID) -> dict[str, Any]:
        row = self._row(connection, artifact)
        if datetime.now(UTC) >= row["delete_by"]:
            raise ServiceFault("content_expired", 410)
        if row["state"] != "available":
            raise ServiceFault("not_found", 404)
        validate_record("ArtifactManifest", row["manifest"])
        manifest = row["manifest"]
        immutable = dict(manifest, state="receiving")
        immutable.pop("availableAt", None)
        metadata = row["origin_metadata"]
        binding = hashlib.sha256(
            rfc8785.dumps([immutable, metadata["initialControlRetentionAllowed"]])
        ).hexdigest()
        if (
            binding != row["binding_sha256"]
            or metadata["retention"] != manifest["retention"]
            or manifest["artifactRef"].get("sha256") != row["content_sha256"]
            or manifest["artifactRef"]["artifactId"] != str(artifact)
            or manifest["artifactRef"]["ownerAgentId"] != self.store.settings.instance_id
            or manifest["sizeBytes"] != row["size_bytes"]
            or manifest["contentSha256"] != row["content_sha256"]
            or manifest["state"] != "available"
            or datetime.fromisoformat(manifest["retention"]["deleteBy"]) < row["delete_by"]
        ):
            raise ServiceFault("artifact_storage_unavailable")
        # Recheck the current local class policy and immutable original metadata;
        # a shortened lifetime applies to existing streams at every guard call.
        row["effective_retention"] = self.origins.describe(connection, artifact).retention
        return row

    def _slot(self, connection: Connection, ends: datetime) -> UUID:
        count = connection.execute(
            text("SELECT count(*) FROM control.artifact_streams")
        ).scalar_one()
        if count >= self.limits.concurrent:
            raise ServiceFault("artifact_capacity", 429)
        stream = uuid4()
        connection.execute(
            text("INSERT INTO control.artifact_streams VALUES (:id,:ends)"),
            {"id": stream, "ends": ends},
        )
        return stream

    def _release(self, stream: UUID) -> None:
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            connection.execute(
                text("DELETE FROM control.artifact_streams WHERE stream_id=:id"), {"id": stream}
            )

    def reconcile(self, identity: AuthenticatedIdentity) -> int:
        """Remove expired/failed staging phases before releasing their physical quota.

        A live writer is never reclaimed early on process restart. Its fixed
        deadline fences later commit even if it resumes after cleanup.
        """
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                self._lock(connection)
                rows = connection.execute(
                    text(
                        "SELECT * FROM control.artifacts WHERE "
                        "(state='failed' AND reserved_bytes>0) OR "
                        "(state='receiving' AND due_by<=clock_timestamp()) LIMIT 64"
                    )
                ).mappings()
                cleaned = 0
                for row in rows:
                    from mycelial.services.recovery_file_staging import (
                        observe_staging_end,
                        record_staging_end,
                    )

                    current = dict(row)
                    observe_staging_end(connection, current)
                    self.volume.remove(row["token"])
                    record_staging_end(connection, current, "abandoned")
                    connection.execute(
                        text(
                            "UPDATE control.artifacts SET state='failed',reserved_bytes=0 "
                            "WHERE artifact_id=:id"
                        ),
                        {"id": row["artifact_id"]},
                    )
                    cleaned += 1
            from mycelial.services.recovery_file_staging import publish_staging

            publish_staging(self.store)
            return cleaned
        except OSError, SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None

    def _reservation(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        size: int,
        digest: str,
        media_type: str,
        classification: str,
        context: dict[str, Any],
        delete_by: datetime,
        consent: bool,
        content_class: ContentClass,
        collection: FileCollectionCapture | None = None,
    ) -> tuple[dict[str, Any], UUID | None]:
        if (
            content_class not in {"input", "result", "knowledge"}
            or type(artifact) is not UUID
            or type(size) is not int
            or not 0 <= size <= self.limits.object_bytes
            or type(consent) is not bool
            or not isinstance(delete_by, datetime)
            or delete_by.tzinfo is None
            or datetime.now(UTC) >= delete_by
        ):
            raise ServiceFault("invalid_request", 400)
        operation = uuid5(artifact, "artifact-reserve")
        request_digest = None
        if collection is not None:
            if collection.intent is None or collection.inputs is None:
                raise ServiceFault("journal_capture_pending")
            operation = UUID(collection.intent.transactionId)
            request_digest = collection.inputs.stable_binding()
        requested_delete_by = stamp(delete_by)
        now = datetime.now(UTC)
        with self.store.pools.ordinary.begin() as connection:
            self.origins._owner(connection, identity)
            from mycelial.services.recovery_file_collection import require_file_collection_profile

            require_file_collection_profile(self.store, connection)
            self._lock(connection)
            policy, _ = self.origins.policy.current(connection, "policy")
            prior = connection.execute(
                text("SELECT artifact_id FROM control.artifacts WHERE artifact_id=:id"),
                {"id": artifact},
            ).scalar()
            old = self._row(connection, artifact) if prior else None
            retained = old["manifest"]["retention"] if old else None
            if old and old["origin_metadata"].get("contentClass", "input") != content_class:
                raise ServiceFault("conflict", 409)
            delete_by = content_expiry(
                self.store.settings,
                content_class,
                datetime.fromisoformat(retained["collectedAt"]) if retained else now,
                delete_by,
            )
            if old:
                # A failed/retried admission preserves every previously pinned
                # local ceiling, even after the operator increases its profile.
                delete_by = min(delete_by, old["delete_by"])
            retention = {
                "originalOwnerId": self.store.settings.owner_id,
                "collectedAt": retained["collectedAt"] if retained else stamp(now),
                "deleteBy": stamp(delete_by),
                "classification": classification,
                "sourceRefs": [],
                "sourceDeleteBy": [],
                "originRefs": [
                    {
                        "authorityAgentId": self.store.settings.instance_id,
                        "artifactId": str(artifact),
                        "sha256": digest,
                        "originalOwnerId": self.store.settings.owner_id,
                    }
                ],
                "policyRef": retained["policyRef"] if retained else policy["definitionRef"],
            }
            manifest = {
                "artifactRef": {
                    "ownerAgentId": self.store.settings.instance_id,
                    "artifactId": str(artifact),
                    "sha256": digest,
                },
                "sizeBytes": size,
                "contentSha256": digest,
                "mediaType": media_type,
                "context": context,
                "state": "receiving",
                "retention": retention,
                "createdAt": old["manifest"]["createdAt"] if old else stamp(now),
                "revision": 1,
            }
            validate_record("ArtifactManifest", manifest)
            metadata = {
                "originRef": retention["originRefs"][0],
                "retention": retention,
                "initialControlRetentionAllowed": consent,
            }
            if old is None or "contentClass" in old["origin_metadata"]:
                metadata["contentClass"] = content_class
            if collection is not None:
                # Only the independently pinned first clocks/metadata may enter
                # staging SQL. Attempt deadlines remain bounded by that lifetime.
                manifest, metadata, delete_by = collection.admission(connection, policy, old)
            encoded = rfc8785.dumps(metadata)
            binding = hashlib.sha256(rfc8785.dumps([manifest, consent])).hexdigest()
            if len(encoded) > ORIGIN_METADATA_BYTES or len(rfc8785.dumps(manifest)) > 16384:
                raise ServiceFault("payload_too_large", 413)
            if old:
                if old["binding_sha256"] != binding:
                    raise ServiceFault("conflict", 409)
                require_storage_quota(self.store, connection, operation)
                if old["state"] == "available":
                    return self._available(connection, artifact), None
                if old["reserved_bytes"] or old["state"] == "receiving":
                    raise ServiceFault("artifact_busy", 409)
            elif connection.execute(
                text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                {"id": artifact},
            ).scalar():
                raise ServiceFault("conflict", 409)
            used = connection.execute(
                text("SELECT coalesce(sum(reserved_bytes),0) FROM control.artifacts")
            ).scalar_one()
            if used + size > self.limits.agent_bytes:
                raise ServiceFault("artifact_quota", 429)
            ends = min(delete_by, now + timedelta(seconds=self.limits.total_seconds))
            token = uuid4()
            if collection is not None:
                if collection.staging is None:
                    raise ServiceFault("journal_capture_pending")
                token, ends = collection.staging.admit(connection, old, delete_by)
            slot = self._slot(connection, ends)
            if old:
                connection.execute(
                    text(
                        "UPDATE control.artifacts SET token=:token,state='receiving',"
                        "reserved_bytes=:size,due_by=:ends WHERE artifact_id=:id"
                    ),
                    {"token": token, "size": size, "ends": ends, "id": artifact},
                )
            else:
                if request_digest is None:
                    request_digest = hashlib.sha256(
                        rfc8785.dumps(
                            [
                                size,
                                digest,
                                media_type,
                                classification,
                                context,
                                requested_delete_by,
                                consent,
                                content_class,
                            ]
                        )
                    ).hexdigest()
                bind_quota_owner(connection, operation, request_digest)
                charge(connection, 4096, len(encoded) + len(rfc8785.dumps(manifest)))
                connection.execute(
                    text(
                        "INSERT INTO control.artifacts VALUES "
                        "(:id,:token,:size,:digest,:binding,'receiving',:ends,:delete_by,:size)"
                    ),
                    {
                        "id": artifact,
                        "token": token,
                        "size": size,
                        "digest": digest,
                        "binding": binding,
                        "ends": ends,
                        "delete_by": delete_by,
                    },
                )
                if collection is not None:
                    collection.record_reservation(connection)
                connection.execute(
                    text(
                        "INSERT INTO payload.artifacts VALUES "
                        "(:id,CAST(:manifest AS jsonb),CAST(:metadata AS jsonb))"
                    ),
                    {
                        "id": artifact,
                        "manifest": rfc8785.dumps(manifest).decode(),
                        "metadata": encoded.decode(),
                    },
                )
            return self._row(connection, artifact), slot

    def put(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        source: BinaryIO,
        *,
        size: int,
        sha256: str,
        media_type: str,
        classification: str,
        context: dict[str, Any],
        delete_by: datetime,
        allow_minimal_control: bool = False,
        content_class: ContentClass = "input",
    ) -> dict[str, Any]:
        """Explicit owner upload from an installed bounded reader; never fetch a URL.

        The adapter must bound blocking source reads (local regular files or a
        deadline-aware transport). Reads here request at most one fixed chunk.
        Owner context is a label, not authority to execute or disclose work.
        """
        row: dict[str, Any] | None = None
        slot: UUID | None = None
        descriptor = -1
        collection = None
        try:
            self.reconcile(identity)
            if self.store.settings.recovery_journal_profile is not None:
                from mycelial.services.recovery_file_collection import FileCollectionCapture

                collection = FileCollectionCapture(
                    self,
                    identity,
                    artifact,
                    size,
                    sha256,
                    media_type,
                    classification,
                    context,
                    delete_by,
                    allow_minimal_control,
                    content_class,
                )
                completed = collection.prepare()
                if completed is not None:
                    return completed
                if collection.intent is None:
                    raise ServiceFault("journal_capture_pending")
                publish_storage_quota(self.store, UUID(collection.intent.transactionId))
            elif type(artifact) is UUID:
                # Owner reconciliation authorizes before these exact retained relays resume.
                publish_storage_quota(self.store, uuid5(artifact, "artifact-reserve"))
                publish_storage_quota(self.store, uuid5(artifact, "artifact-complete"))
            row, slot = self._reservation(
                identity,
                artifact,
                size,
                sha256,
                media_type,
                classification,
                context,
                delete_by,
                allow_minimal_control,
                content_class,
                collection,
            )
            if slot is None:
                # A restored manifest without its file cannot acknowledge an
                # upload. Verify the retained copy within the same stream bounds.
                with self.open(identity, artifact) as retained:
                    while retained.read():
                        pass
                return dict(row["manifest"], retention=dict(row["effective_retention"]))
            descriptor = self.volume.create(row["token"])
            last, started = time.monotonic(), time.monotonic()
            received, digest = 0, hashlib.sha256()
            while True:
                self._upload_guard(identity, row, started, last)
                data = source.read(min(self.limits.chunk_bytes, size - received + 1))
                self._upload_guard(identity, row, started, last)
                if type(data) is not bytes or len(data) > self.limits.chunk_bytes:
                    raise ServiceFault("invalid_artifact_chunk", 400)
                if not data:
                    break
                received += len(data)
                if received > size:
                    raise ServiceFault("artifact_length_mismatch", 400)
                digest.update(data)
                view = memoryview(data)
                while view:
                    written = os.write(descriptor, view)
                    if written <= 0:
                        raise OSError("short_write")
                    view = view[written:]
                last = time.monotonic()
            if received != size or digest.hexdigest() != sha256:
                raise ServiceFault("artifact_digest_mismatch", 400)
            os.fsync(descriptor)
            self._upload_guard(identity, row, started, last)
            self.volume.publish(row["token"])
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                self._lock(connection)
                current = self._row(connection, artifact)
                self._receiving(current, row)
                manifest = current["manifest"]
                manifest.update(state="available", availableAt=stamp(datetime.now(UTC)))
                validate_record("ArtifactManifest", manifest)
                # The upload's exact binding remains immutable. Its separately
                # registered local origin must inherit any staging-time policy
                # shortening, including a decrease followed by an increase.
                local_metadata = dict(current["origin_metadata"])
                local_retention = dict(local_metadata["retention"])
                if collection is None:
                    local_retention["deleteBy"] = stamp(
                        min(
                            current["delete_by"],
                            datetime.fromisoformat(local_retention["deleteBy"]),
                        )
                    )
                # Captured first metadata stays immutable; the SQL file-origin
                # trigger persists any shorter staging floor into minimal lineage.
                local_metadata["retention"] = local_retention
                metadata = rfc8785.dumps(local_metadata)
                bind_quota_owner(
                    connection, uuid5(artifact, "artifact-complete"), current["binding_sha256"]
                )
                # Account origin identity and its separately excluded provenance.
                charge(connection, 2048, len(metadata))
                connection.execute(
                    text(
                        "INSERT INTO control.origin_contents VALUES "
                        "(:id,:digest,:metadata,1,:consent)"
                    ),
                    {
                        "id": artifact,
                        "digest": sha256,
                        "metadata": hashlib.sha256(metadata).hexdigest(),
                        "consent": allow_minimal_control,
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.origin_contents VALUES "
                        "(:id,CAST(:metadata AS jsonb),NULL)"
                    ),
                    {"id": artifact, "metadata": metadata.decode()},
                )
                connection.execute(
                    text(
                        "UPDATE payload.artifacts SET manifest=CAST(:manifest AS jsonb)"
                        " WHERE artifact_id=:id"
                    ),
                    {"id": artifact, "manifest": rfc8785.dumps(manifest).decode()},
                )
                if collection is not None:
                    from mycelial.services.recovery_file_staging import record_staging_end

                    record_staging_end(connection, current, "available")
                connection.execute(
                    text("UPDATE control.artifacts SET state='available' WHERE artifact_id=:id"),
                    {"id": artifact},
                )
                if collection is not None:
                    collection.record_completion(connection, manifest, metadata)
            if collection is not None:
                collection.publish()
                return self.manifest(identity, artifact)
            return cast(dict[str, Any], manifest)
        except OSError, SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            if slot is not None and row is not None:
                # If commit acknowledgement was lost, re-read before removing: an
                # available manifest always wins over speculative local rollback.
                self._finish(row, slot)

    @staticmethod
    def _receiving(current: dict[str, Any], original: dict[str, Any]) -> None:
        if (
            current["token"] != original["token"]
            or current["state"] != "receiving"
            or datetime.now(UTC) >= current["due_by"]
            or datetime.now(UTC) >= current["delete_by"]
        ):
            raise ServiceFault("artifact_expired", 410)

    def _upload_guard(
        self, identity: AuthenticatedIdentity, row: dict[str, Any], started: float, last: float
    ) -> None:
        if (
            time.monotonic() - started >= self.limits.total_seconds
            or time.monotonic() - last >= self.limits.idle_seconds
        ):
            raise ServiceFault("artifact_expired", 410)
        with self.store.pools.ordinary.begin() as connection:
            self.origins._owner(connection, identity)
            from mycelial.services.recovery_file_collection import require_file_collection_profile

            require_file_collection_profile(self.store, connection)
            self._receiving(self._row(connection, row["artifact_id"]), row)
            self.origins.policy.current(connection, "policy")

    def _finish(self, row: dict[str, Any], slot: UUID) -> None:
        removal_failed = False
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                current = self._row(connection, row["artifact_id"])
                if current["token"] == row["token"] and current["state"] != "available":
                    from mycelial.services.recovery_file_staging import (
                        observe_staging_end,
                        record_staging_end,
                    )

                    observe_staging_end(connection, current)
                    try:
                        self.volume.remove(row["token"])
                    except OSError:
                        removal_failed = True
                    else:
                        record_staging_end(connection, current, "failed")
                    connection.execute(
                        text(
                            "UPDATE control.artifacts SET state='failed',"
                            "reserved_bytes=:reserved WHERE artifact_id=:id"
                        ),
                        {
                            "id": row["artifact_id"],
                            "reserved": current["reserved_bytes"] if removal_failed else 0,
                        },
                    )
                connection.execute(
                    text("DELETE FROM control.artifact_streams WHERE stream_id=:id"), {"id": slot}
                )
            from mycelial.services.recovery_file_staging import publish_staging

            publish_staging(self.store, content=row["artifact_id"])
            if removal_failed:
                raise ServiceFault("artifact_storage_unavailable")
        except OSError, SQLAlchemyError:
            # Preserve reservation on uncertain cleanup; reconcile after fixed expiry.
            raise ServiceFault("artifact_storage_unavailable") from None

    def manifest(self, identity: AuthenticatedIdentity, artifact: UUID) -> dict[str, Any]:
        """Inspect only a committed owner-private manifest, including after runtime restart."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                row = self._available(connection, artifact)
                if "received" in row["origin_metadata"]:
                    # A peer's disclosed input is readable only by its bound
                    # task (ReceivedArtifacts.open_for_task), not by the owner.
                    raise ServiceFault("not_found", 404)
                return dict(row["manifest"], retention=dict(row["effective_retention"]))
        except SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None

    def open(self, identity: AuthenticatedIdentity, artifact: UUID) -> ArtifactReader:
        """Return a bounded owner stream which reauthenticates at every read boundary."""

        def guard() -> None:
            self.manifest(identity, artifact)

        return self.open_disclosure(artifact, guard)

    def open_disclosure(self, artifact: UUID, guard: Callable[[], None]) -> ArtifactReader:
        """Installed broker-only seam; guard must enforce its durable exact dispatch claim.

        This callable is trusted installed code, never a received worker/peer
        assertion. The application does not expose it through HTTP or a public URL.
        """
        slot = None
        try:
            guard()
            with self.store.pools.ordinary.begin() as connection:
                self._lock(connection)
                row = self._available(connection, artifact)
                ends = min(
                    row["delete_by"],
                    datetime.now(UTC) + timedelta(seconds=self.limits.total_seconds),
                )
                slot = self._slot(connection, ends)
            descriptor = self.volume.open(row["token"])
            if os.fstat(descriptor).st_size != row["size_bytes"]:
                os.close(descriptor)
                raise OSError("length_changed")
            return ArtifactReader(self, row, slot, descriptor, ends, guard)
        except OSError, SQLAlchemyError:
            if slot:
                self._release(slot)
            raise ServiceFault("artifact_storage_unavailable") from None


class ArtifactReader:
    """Release a bounded chunk only after current guard checks on both sides of disk I/O."""

    def __init__(
        self,
        store: ArtifactStore,
        row: dict[str, Any],
        slot: UUID,
        descriptor: int,
        ends: datetime,
        guard: Callable[[], None],
    ) -> None:
        """Own a single pool slot and descriptor until completion or explicit close."""
        self.store, self.row, self.slot, self.fd = store, row, slot, descriptor
        self.ends, self.guard = ends, guard
        self.position = 0
        self.last = time.monotonic()
        self.started = self.last
        self.digest = hashlib.sha256()

    @property
    def retention(self) -> dict[str, Any]:
        """Guard private provenance like content bytes."""
        self._guard()
        return cast(dict[str, Any], dict(self.row["effective_retention"]))

    @property
    def complete(self) -> bool:
        """Report byte handoff only, separately from remote input acknowledgement."""
        return self.position == int(self.row["size_bytes"])

    def _guard(self) -> None:
        if (
            self.fd < 0
            or datetime.now(UTC) >= self.ends
            or time.monotonic() - self.last >= self.store.limits.idle_seconds
            or time.monotonic() - self.started >= self.store.limits.total_seconds
        ):
            raise ServiceFault("artifact_expired", 410)
        started = time.monotonic()
        self.guard()
        with self.store.store.pools.ordinary.begin() as connection:
            current = self.store._available(connection, self.row["artifact_id"])
            self.row["effective_retention"] = current["effective_retention"]
        if (
            time.monotonic() - started >= 5
            or datetime.now(UTC) >= self.ends
            or time.monotonic() - self.last >= self.store.limits.idle_seconds
            or time.monotonic() - self.started >= self.store.limits.total_seconds
        ):
            raise ServiceFault("authority_expired", 403)

    def read(self, size: int | None = None) -> bytes:
        """Never return a byte after known expiry, consent withdrawal or membership change."""
        if size is None:
            size = self.store.limits.chunk_bytes
        if type(size) is not int or not 1 <= size <= self.store.limits.chunk_bytes:
            raise ServiceFault("invalid_request", 400)
        try:
            self._guard()
            data = os.read(self.fd, min(size, self.row["size_bytes"] - self.position))
            self._guard()
            if not data and not self.complete:
                raise ServiceFault("artifact_storage_unavailable")
            self.digest.update(data)
            next_position = self.position + len(data)
            if (
                next_position == self.row["size_bytes"]
                and self.digest.hexdigest() != self.row["content_sha256"]
            ):
                raise ServiceFault("artifact_digest_mismatch", 409)
            # A withheld final chunk is not byte handoff, even if a transport
            # handles the error and returns normally to the broker.
            self.position = next_position
            self.last = time.monotonic()
            return data
        except OSError:
            self.close()
            raise ServiceFault("artifact_storage_unavailable") from None
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        """Release stream capacity; persisted objects retain their storage charge."""
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1
            self.store._release(self.slot)

    def __enter__(self) -> ArtifactReader:
        """Make cleanup explicit even when an adapter stops reading early."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close without treating partial handoff as delivery."""
        self.close()


class FileDownload:
    """Give one bounded reader to an HTTP response; never close it during a read."""

    def __init__(self, reader: ArtifactReader) -> None:
        """Hold the first checked chunk, so a refusal is still an error answer."""
        self._reader = reader
        self._lock = threading.Lock()
        self.size = int(reader.row["size_bytes"])
        self.first = reader.read()

    def read(self) -> bytes:
        """Return the next chunk after new authority and expiry checks."""
        with self._lock:
            return self._reader.read()

    def close(self) -> None:
        """Free the stream place after a read that still runs has ended."""
        with self._lock:
            self._reader.close()
