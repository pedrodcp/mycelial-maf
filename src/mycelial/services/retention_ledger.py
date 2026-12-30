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
        rows = list(
            connection.execute(
                text(
                    "SELECT r.*,o.metadata_sha256 AS registered_digest,own.source_ids AS lineage,"
                    "(SELECT control.retention_bound(:id)) AS operator_bound "
                    "FROM control.retained_contents own JOIN control.retained_contents r "
                    "ON r.content_id=ANY(own.source_ids || own.content_id) "
                    "JOIN control.origin_contents o ON o.artifact_id=r.content_id "
                    "WHERE own.content_id=:id LIMIT 65"
                ),
                {"id": artifact},
            ).mappings()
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
