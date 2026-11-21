"""Publish exact confirmed retention refunds outside the mandatory deletion lane."""

from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.goals import timestamp
from mycelial.services.recovery_accounting_change_types import QuotaAccountingState
from mycelial.services.recovery_accounting_changes import RELAY_BYTES
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore


def _publisher_refund(
    connection: Connection, publisher: UUID, amount: int
) -> tuple[QuotaAccountingState, QuotaAccountingState]:
    totals = connection.execute(
        text("""
            SELECT control_bytes,payload_bytes FROM control.publication_usage
            WHERE principal_id=:id FOR UPDATE
        """),
        {"id": publisher},
    ).one()
    if totals.payload_bytes < amount:
        raise ServiceFault("journal_capture_pending")
    return (
        QuotaAccountingState(
            kind="publisher", controlBytes=totals.control_bytes, payloadBytes=totals.payload_bytes
        ),
        QuotaAccountingState(
            kind="publisher",
            controlBytes=totals.control_bytes,
            payloadBytes=totals.payload_bytes - amount,
            payloadReleased=amount,
        ),
    )


def publish_retention_quota_refund(store: ControlStore) -> None:
    """Release one confirmed removal and its exact publisher hold after signed intent."""
    capture = store.accounting
    try:
        with store.pools.ordinary.connect() as connection, connection.begin():
            quota = connection.execute(
                text("""
                    SELECT control_bytes,proof_replay_bytes,payload_bytes
                    FROM control.storage_usage WHERE singleton AND EXISTS(
                        SELECT FROM control.retention_removals
                        WHERE quota_refund_id IS NOT NULL AND quota_applied_at IS NULL)
                    FOR UPDATE
                """)
            ).one_or_none()
            if quota is None:
                return
            row = (
                connection.execute(
                    text("""
                    SELECT kind,record_key,delete_by,removed_at,quota_refund_id,quota_storage_bytes,
                        quota_publisher_id,quota_publisher_change_id,quota_publisher_bytes
                    FROM control.retention_removals
                    WHERE quota_refund_id IS NOT NULL AND quota_applied_at IS NULL
                    ORDER BY removed_at,quota_refund_id LIMIT 1
                """)
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return
            instance = UUID(store.settings.instance_id)
            key = row["quota_refund_id"]
            publisher = row["quota_publisher_id"]
            publisher_key = row["quota_publisher_change_id"]
            overhead = RELAY_BYTES * (1 if publisher is None else 2)
            if (
                quota.control_bytes + overhead > 128 * 1048576
                or quota.payload_bytes < row["quota_storage_bytes"]
            ):
                raise ServiceFault("journal_capture_pending")
            before = QuotaAccountingState(
                kind="storage",
                controlBytes=quota.control_bytes - quota.proof_replay_bytes,
                payloadBytes=quota.payload_bytes,
            )
            after = QuotaAccountingState(
                kind="storage",
                controlBytes=before.controlBytes + overhead,
                payloadBytes=before.payloadBytes - row["quota_storage_bytes"],
                controlCharged=overhead,
                payloadReleased=row["quota_storage_bytes"],
            )
            publisher_states = (
                None
                if publisher is None
                else _publisher_refund(connection, publisher, row["quota_publisher_bytes"])
            )
            evidence = hashlib.sha256(
                rfc8785.dumps(
                    [
                        "mycelial-retention-quota-refund-v1",
                        str(key),
                        row["kind"],
                        hashlib.sha256(row["record_key"].encode()).hexdigest(),
                        timestamp(row["delete_by"]),
                        timestamp(row["removed_at"]),
                        row["quota_storage_bytes"],
                        str(publisher) if publisher else None,
                        row["quota_publisher_bytes"],
                    ]
                )
            ).hexdigest()
            # Share one deadline shorter than the local custody-free lane's lock wait.
            deadline = time.monotonic() + 0.65
            prepared = capture.prepare(
                connection,
                "storage_adjustment",
                instance,
                key,
                before,
                request_sha256=evidence,
                owner_operation=key,
                proposal=after,
                deadline=deadline,
            )
            if prepared is None:
                raise ServiceFault("journal_capture_pending")
            capture.save(connection, prepared, after, prepaid=True)
            if publisher_states is not None:
                publisher_before, publisher_after = publisher_states
                publisher_prepared = capture.prepare(
                    connection,
                    "publisher_adjustment",
                    publisher,
                    publisher_key,
                    publisher_before,
                    request_sha256=evidence,
                    owner_operation=key,
                    proposal=publisher_after,
                    deadline=deadline,
                )
                if publisher_prepared is None:
                    raise ServiceFault("journal_capture_pending")
                capture.save(connection, publisher_prepared, publisher_after, prepaid=True)
            connection.execute(
                text("SELECT control.apply_retention_quota_refund(:id)"), {"id": key}
            )
        deadline = time.monotonic() + 5
        capture.publish(key, deadline=deadline)
        if publisher_key is not None:
            capture.publish(publisher_key, deadline=deadline)
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None
