"""Read immutable minimal retention lineage independently of raw content lifetime."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


def require_not_quarantined(connection: Connection, kind: str, key: str) -> None:
    """Missing provenance cannot be interpreted as a fresh lifetime or unused action."""
    if (
        connection.execute(
            text("SELECT 1 FROM control.retention_quarantine WHERE kind=:kind AND record_key=:key"),
            {"kind": kind, "key": key},
        ).scalar_one_or_none()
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
        own = (
            connection.execute(
                text("SELECT * FROM control.retained_contents WHERE content_id=:id"),
                {"id": artifact},
            )
            .mappings()
            .one_or_none()
        )
        if own is None:
            raise ServiceFault("source_evidence_missing", 409)
        ids = set(own["source_ids"]) | {artifact}
        if len(ids) > 64:
            raise ServiceFault("source_evidence_missing", 409)
        rows = list(
            connection.execute(
                text(
                    "SELECT r.*,o.metadata_sha256 AS registered_digest "
                    "FROM control.retained_contents r JOIN control.origin_contents o "
                    "ON o.artifact_id=r.content_id WHERE r.content_id=ANY(:ids) LIMIT 64"
                ),
                {"ids": list(ids)},
            ).mappings()
        )
        if len(rows) != len(ids):
            raise ServiceFault("source_evidence_missing", 409)
        if any(row["metadata_sha256"] != row["registered_digest"] for row in rows):
            raise ServiceFault("source_evidence_missing", 409)
        operator_bound = connection.execute(
            text("SELECT control.retention_bound(:id)"), {"id": artifact}
        ).scalar_one_or_none()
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
        if (
            datetime.now(UTC) < bound
            and connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM unnest(CAST(:ids AS uuid[])) AS source(id) "
                    "WHERE control.file_floor_capture_pending(source.id))"
                ),
                {"ids": list(ids)},
            ).scalar_one()
        ):
            raise ServiceFault("journal_capture_pending")
        return bound
