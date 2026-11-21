"""Publish exact confirmed retention refunds outside the mandatory deletion lane."""

from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, RowMapping, text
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


def _evidence(key: UUID, job: RowMapping) -> str:
    refund = None
    if job["kind"] is not None:
        publisher = job["quota_publisher_id"]
        refund = hashlib.sha256(
            rfc8785.dumps(
                [
                    "mycelial-retention-quota-refund-v1",
                    str(key),
                    job["kind"],
                    hashlib.sha256(job["record_key"].encode()).hexdigest(),
                    timestamp(job["delete_by"]),
                    timestamp(job["removed_at"]),
                    job["storage_release"],
                    str(publisher) if publisher else None,
                    job["quota_publisher_bytes"],
                ]
            )
        ).hexdigest()
    if refund is not None and job["metadata_charge"] == 0:
        return refund
    return hashlib.sha256(
        rfc8785.dumps(
            [
                "mycelial-retention-metadata-v1",
                str(key),
                job["metadata_sha256"],
                job["metadata_charge"],
                refund,
            ]
        )
    ).hexdigest()


def _capture_refund(
    store: ControlStore, connection: Connection, key: UUID, job: RowMapping
) -> None:
    quota = connection.execute(
        text("""
            SELECT control_bytes,proof_replay_bytes,retention_metadata_bytes,payload_bytes
            FROM control.storage_usage WHERE singleton
        """)
    ).one()
    capture = store.accounting
    publisher = job["quota_publisher_id"]
    overhead = RELAY_BYTES * (1 if publisher is None else 2)
    promoted = job["metadata_charge"]
    released = job["storage_release"]
    if (
        quota.control_bytes + overhead > 128 * 1048576
        or quota.retention_metadata_bytes < promoted
        or quota.payload_bytes < released
    ):
        raise ServiceFault("journal_capture_pending")
    before = QuotaAccountingState(
        kind="storage",
        controlBytes=quota.control_bytes
        - quota.proof_replay_bytes
        - quota.retention_metadata_bytes,
        payloadBytes=quota.payload_bytes,
    )
    after = QuotaAccountingState(
        kind="storage",
        controlBytes=before.controlBytes + overhead + promoted,
        payloadBytes=before.payloadBytes - released,
        controlCharged=overhead + promoted,
        payloadReleased=released,
    )
    publisher_states = (
        None
        if publisher is None
        else _publisher_refund(connection, publisher, job["quota_publisher_bytes"])
    )
    evidence = _evidence(key, job)
    # Share one deadline shorter than the local custody-free lane's lock wait.
    deadline = time.monotonic() + 0.65
    prepared = capture.prepare(
        connection,
        "storage_adjustment",
        UUID(store.settings.instance_id),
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
            job["quota_publisher_change_id"],
            publisher_before,
            request_sha256=evidence,
            owner_operation=key,
            proposal=publisher_after,
            deadline=deadline,
        )
        if publisher_prepared is None:
            raise ServiceFault("journal_capture_pending")
        capture.save(connection, publisher_prepared, publisher_after, prepaid=True)
    connection.execute(text("SELECT control.apply_retention_quota_refund(:id)"), {"id": key})


def publish_retention_quota_refund(store: ControlStore) -> None:
    """Publish one staged charge batch or confirmed refund outside mandatory cleanup."""
    try:
        with store.pools.ordinary.connect() as connection, connection.begin():
            key = connection.execute(
                text("SELECT control.freeze_retention_metadata()")
            ).scalar_one()
        if key is None:
            return
        with store.pools.ordinary.connect() as connection, connection.begin():
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            job = (
                connection.execute(
                    text("""
                        SELECT r.kind,r.record_key,r.delete_by,r.removed_at,
                            r.quota_publisher_id,r.quota_publisher_change_id,r.quota_publisher_bytes,
                            coalesce(r.quota_storage_bytes,0) AS storage_release,
                            CASE WHEN h.quota_frozen_id=:id THEN h.quota_frozen_bytes
                                ELSE 0 END AS metadata_charge,
                            CASE WHEN h.quota_frozen_id=:id THEN h.quota_frozen_sha256
                                END AS metadata_sha256,
                            r.quota_applied_at IS NOT NULL OR
                                (h.quota_frozen_id=:id AND h.quota_frozen_applied) AS applied
                        FROM control.retention_health h
                        LEFT JOIN control.retention_removals r ON r.quota_refund_id=:id
                        WHERE h.singleton AND
                            (h.quota_frozen_id=:id OR r.quota_refund_id IS NOT NULL)
                    """),
                    {"id": key},
                )
                .mappings()
                .one_or_none()
            )
            if job is None:
                return
            if not job["applied"]:
                _capture_refund(store, connection, key, job)
        deadline = time.monotonic() + 5
        store.accounting.publish(key, deadline=deadline)
        publisher_key = job["quota_publisher_change_id"]
        if publisher_key is not None:
            store.accounting.publish(publisher_key, deadline=deadline)
        if job["metadata_charge"]:
            with store.pools.ordinary.connect() as connection, connection.begin():
                connection.execute(
                    text("SELECT control.acknowledge_retention_metadata(:id)"), {"id": key}
                )
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None
