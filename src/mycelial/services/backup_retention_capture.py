"""Authenticate first-bound publication before exporting captured private configuration."""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.recovery_first_bound import decode_bound_record, receipt_trust
from mycelial.services.recovery_journal import (
    ClientProfile,
    RetentionRecordKind,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.settings import ServiceFault


def require_export_capture(
    connection: Connection,
    profile_path: Path | None,
    kind: RetentionRecordKind,
    identifier: UUID,
    *,
    content: bytes | None = None,
) -> None:
    """Use only protected current public keys and a narrow read-only custody-metadata view."""
    rows = (
        connection.execute(
            text(
                "SELECT * FROM backup.retention_capture_metadata WHERE record_kind=:kind "
                "AND (record_id=:id OR capture_gap) ORDER BY record_id NULLS LAST LIMIT 2"
            ),
            {"kind": kind, "id": identifier},
        )
        .mappings()
        .all()
    )
    if not rows:
        return  # Legacy content acquires no retrospective first plan.
    if any(row["capture_gap"] for row in rows):
        raise ServiceFault("journal_capture_pending")
    row = next((row for row in rows if row["record_id"] == identifier), None)
    if row is None:
        raise ServiceFault("journal_capture_pending")
    if profile_path is None:
        raise ServiceFault("journal_profile_required")
    try:
        profile = ClientProfile.model_validate(protected_json(profile_path, 65536))
    except OSError, ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    if row["trust_sha256"] != receipt_trust(profile):
        raise ServiceFault("journal_identity_mismatch", 403)
    record = decode_bound_record(dict(row), kind, identifier)
    if (
        record is None
        or record.intent is None
        or record.completion is None
        or record.terminal is None
    ):
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, record.intent)
    verify_append_receipt(profile, record.terminal)
    if content is not None:
        import hashlib

        if (
            len(content) != record.completion.sizeBytes
            or hashlib.sha256(content).hexdigest() != record.completion.contentSha256
        ):
            raise ServiceFault("journal_capture_pending")
