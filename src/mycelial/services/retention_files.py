"""Remove expired files only inside an operator-provisioned private volume.

Filesystem success precedes the narrowly granted SQL finalizer. A crash between
these phases leaves the reservation intact; retrying missing names still fsyncs
that directory before metadata/quota finalization. This does not attest physical
erasure of open descriptors, snapshots, remote copies or backups.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.artifact_volume import PrivateVolume
from mycelial.services.origins import OriginStore
from mycelial.services.store import ControlStore


@dataclass(frozen=True)
class ArtifactCleanupResult:
    """Expose only bounded control metadata, never paths or raw operating-system errors."""

    artifact_id: UUID
    delete_by: datetime | None
    removed: bool
    reason_code: str


class ArtifactCleanup:
    """Use trusted expiry/token metadata and anchored UUID names, never received paths."""

    def __init__(self, store: ControlStore, root: Path) -> None:
        """Open the installed operator volume once; unsafe/missing volumes fail closed."""
        self.store = store
        self.volume = PrivateVolume(root)

    def clean(self, connection: Connection, artifact: UUID) -> ArtifactCleanupResult:
        """Remove one proven-expired object under the caller's maintenance transaction.

        The shared storage lock serializes uploads, policy changes and cleanup.
        SQL errors intentionally propagate: the caller must roll back rather than
        acknowledge finalization. No worker/task lifecycle or stopping state changes.
        """
        OriginStore(self.store).lock(connection)
        candidate = (
            connection.execute(
                text(
                    "SELECT a.*,c.delete_by AS cleanup_delete_by "
                    "FROM control.retention_candidates() c "
                    "JOIN control.artifacts a ON a.artifact_id::text=c.record_key "
                    "WHERE c.kind='artifact' AND a.artifact_id=:id AND c.source_known "
                    "AND NOT c.removal_blocked "
                    "AND c.delete_by<=clock_timestamp() FOR UPDATE OF a"
                ),
                {"id": artifact},
            )
            .mappings()
            .one_or_none()
        )
        if candidate is None:
            return ArtifactCleanupResult(artifact, None, False, "no_expired_source_proof")
        delete_by = candidate["cleanup_delete_by"]
        token = candidate["token"]
        from mycelial.services.recovery_file_staging import (
            observe_staging_end,
            record_staging_end,
        )

        current = dict(candidate)
        if current["state"] != "available":
            observe_staging_end(connection, current)
        try:
            # Both staging and published names are generated from this locked token.
            # remove() never follows a link and fsyncs even when names are absent.
            self.volume.remove(token)
        except OSError:
            if current["state"] != "available":
                connection.execute(
                    text("UPDATE control.artifacts SET state='failed' WHERE artifact_id=:id"),
                    {"id": artifact},
                )
            return ArtifactCleanupResult(artifact, delete_by, False, "artifact_removal_failed")
        if current["state"] != "available":
            record_staging_end(connection, current, "abandoned")
            retryable = connection.execute(
                text(
                    "SELECT 1 FROM control.recovery_file_collection_outbox "
                    "WHERE content_id=:id AND completion IS NULL UNION ALL "
                    "SELECT 1 FROM control.recovery_received_collections "
                    "WHERE content_id=:id AND completion IS NULL LIMIT 1"
                ),
                {"id": artifact},
            ).scalar_one_or_none()
            if retryable is not None and datetime.now(UTC) < current["delete_by"]:
                # Staging expiry removes staged bytes, not the still-live first
                # plan metadata needed for an exact retry with the same clock.
                connection.execute(
                    text(
                        "UPDATE control.artifacts SET state='failed',reserved_bytes=0 "
                        "WHERE artifact_id=:id"
                    ),
                    {"id": artifact},
                )
                return ArtifactCleanupResult(artifact, delete_by, True, "durable_staging_removal")
        finalized = connection.execute(
            text("SELECT control.finish_artifact_cleanup(:id,:token)"),
            {"id": artifact, "token": token},
        ).scalar_one()
        return ArtifactCleanupResult(
            artifact,
            delete_by,
            bool(finalized),
            "durable_local_removal" if finalized else "artifact_finalization_deferred",
        )

    def close(self) -> None:
        """Release the directory descriptor without removing any content."""
        self.volume.close()
