"""Read immutable minimal retention lineage independently of raw content lifetime."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Connection

from mycelial.services.locked_reads import read_locked, read_locked_value
from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


def require_not_quarantined(connection: Connection, kind: str, key: str) -> None:
    """Missing provenance cannot be interpreted as a fresh lifetime or unused action."""
    if (
        read_locked_value(
            connection,
            "SELECT 1 FROM control.retention_quarantine WHERE kind=:kind AND record_key=:key",
            {"kind": kind, "key": key},
        )
        is not None
    ):
        raise ServiceFault("content_quarantined", 409)


class RetentionLedger:
    """Preserve collection clocks and every local source bound after payload deletion."""

    def __init__(self, store: ControlStore) -> None:
        """Use the provisioned local policy, never a peer-selected lifetime profile."""
        self.store = store

    def bound(self, connection: Connection, artifact: UUID) -> datetime:
        """Return the earliest current local limit across the immutable flat lineage."""
        # Each writer, also the retention operator, takes the storage lock first.
        rows = read_locked(
            connection,
            "SELECT r.*,o.metadata_sha256 AS registered_digest,own.source_ids AS lineage,"
            "(SELECT control.retention_bound(:id)) AS operator_bound,"
            "control.file_floor_capture_pending(r.content_id) AS floor_pending "
            "FROM control.retained_contents own JOIN control.retained_contents r "
            "ON r.content_id=ANY(own.source_ids || own.content_id) "
            "JOIN control.origin_contents o ON o.artifact_id=r.content_id "
            "WHERE own.content_id=:id LIMIT 65",
            {"id": artifact},
        )
        if not rows:
            raise ServiceFault("source_evidence_missing", 409)
        ids = set(rows[0]["lineage"]) | {artifact}
        if len(ids) > 64 or len(rows) != len(ids):
            raise ServiceFault("source_evidence_missing", 409)
        if any(row["metadata_sha256"] != row["registered_digest"] for row in rows):
            raise ServiceFault("source_evidence_missing", 409)
        operator_bound = rows[0]["operator_bound"]
        if not isinstance(operator_bound, datetime):
            raise ServiceFault("source_evidence_missing", 409)
        runtime_bound = min(
            content_expiry(
                self.store.settings, row["content_class"], row["collected_at"], row["delete_by"]
            )
            for row in rows
        )
        bound = min(runtime_bound, operator_bound)
        # Expiry remains authoritative during a gap. A still-live file cannot
        # depend on an unpublished floor, including in a per-chunk read guard.
        if datetime.now(UTC) < bound and any(row["floor_pending"] is not False for row in rows):
            raise ServiceFault("journal_capture_pending")
        return bound
