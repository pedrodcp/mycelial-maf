"""Inspect durable pending-intent tombstones without treating absence as rollback."""

from __future__ import annotations

import re
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_journal import MAX_HISTORY_RECORDS, SignedRecord
from mycelial.services.restore_quarantine import RestoreSettings, open_restore_target
from mycelial.services.settings import ServiceFault


def inspect_restore_uncertainty(
    settings: RestoreSettings,
    *,
    limit: int = 25,
    cursor: str | None = None,
) -> dict[str, Any]:
    """Read one accepted-head-bound page of possible mutations with reader credentials.

    These are independently durable intents lacking a terminal in the accepted
    prefix. Their proposed IDs, deltas and reservations remain evidence of possible
    execution. They are neither committed allocation rows nor free capacity.
    """
    if type(limit) is not int or not 1 <= limit <= 64:
        raise ServiceFault("invalid_restore_inspection", 400)
    after, pinned = 0, None
    if cursor is not None:
        if not isinstance(cursor, str) or re.fullmatch(r"[0-9a-f]{64}\.[0-9]{1,6}", cursor) is None:
            raise ServiceFault("invalid_restore_cursor", 400)
        pinned, position = cursor.split(".")
        after = int(position)
        if after > MAX_HISTORY_RECORDS or str(after) != position:
            raise ServiceFault("invalid_restore_cursor", 400)
    try:
        with open_restore_target(settings) as (connection, metadata):
            # One statement snapshot pins the accepted prefix and its anti-join.
            # The materialized terminal set avoids a history scan per intent.
            rows = (
                connection.execute(
                    text("""
                WITH accepted AS MATERIALIZED (
                    SELECT head_sequence,head_hash,checkpoint FROM quarantine.recovery_state
                    WHERE restore_id=:restore
                ), closed AS MATERIALIZED (
                    SELECT r.signed_record->'record'->>'transactionId' AS transaction_id
                    FROM quarantine.recovery_records r CROSS JOIN accepted a
                    WHERE r.restore_id=:restore AND r.sequence<=a.head_sequence
                    AND r.signed_record->'record'->>'phase'='commit'
                ), aborted AS MATERIALIZED (
                    SELECT jsonb_array_elements_text(
                        r.signed_record->'record'->'data'->'abortedIntents') AS record_hash
                    FROM quarantine.recovery_records r CROSS JOIN accepted a
                    WHERE r.restore_id=:restore AND r.sequence<=a.head_sequence
                    AND r.signed_record->'record'->>'phase'='epoch_seal'
                )
                SELECT a.head_sequence,a.head_hash,a.checkpoint,page.sequence,page.signed_record
                FROM accepted a LEFT JOIN LATERAL (
                    SELECT i.sequence,i.signed_record FROM quarantine.recovery_records i
                    LEFT JOIN closed c
                        ON c.transaction_id=i.signed_record->'record'->>'transactionId'
                    LEFT JOIN aborted b ON b.record_hash=i.signed_record->>'recordHash'
                    WHERE i.restore_id=:restore AND i.sequence>:after
                    AND i.sequence<=a.head_sequence
                    AND i.signed_record->'record'->>'phase'='intent' AND c.transaction_id IS NULL
                    AND b.record_hash IS NULL
                    ORDER BY i.sequence LIMIT :limit
                ) page ON true
            """),
                    {"restore": UUID(metadata.restore_id), "after": after, "limit": limit + 1},
                )
                .mappings()
                .all()
            )
            if not rows or rows[0]["checkpoint"] is None:
                raise ServiceFault("restore_uncertainty_unavailable")
            head = rows[0]
            if (pinned is not None and pinned != head["head_hash"]) or after > head[
                "head_sequence"
            ]:
                raise ServiceFault("invalid_restore_cursor", 400)
            page = [row for row in rows if row["sequence"] is not None]
            result: dict[str, Any] = {
                "acceptedHeadSequence": head["head_sequence"],
                "acceptedHeadHash": head["head_hash"],
                "unresolvedCount": head["checkpoint"]["unresolvedCount"],
                "items": [
                    {
                        "sourceOutcome": "unknown",
                        "intent": SignedRecord.model_validate(row["signed_record"]).model_dump(
                            mode="json"
                        ),
                    }
                    for row in page[:limit]
                ],
            }
            if len(page) > limit:
                result["nextCursor"] = f"{head['head_hash']}.{page[limit - 1]['sequence']}"
            if len(rfc8785.dumps(result)) > 1048576:
                raise ServiceFault("restore_inspection_limit")
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_uncertainty_unavailable") from None
