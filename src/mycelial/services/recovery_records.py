"""Bind explicit finite-catalogue owners to independently planned first retention.

These helpers never select received table names, replay callbacks, or contact
custody from an owning SQL transaction. Business authorization stays with owners.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.locked_reads import read_locked_value
from mycelial.services.recovery_first_bound import (
    FirstBoundCapture,
    _record,
    digest,
    record_id,
    require_first_bound,
    runtime_enrolled,
)
from mycelial.services.recovery_journal import RETENTION_RECORD_ROLES, RetentionRecordKind
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


@dataclass(frozen=True)
class RecordAdmission:
    """Describe one server-selected private record before its owning transaction."""

    kind: RetentionRecordKind
    key: str
    binding: str
    maximum_bytes: int = 1048576
    source_bounds: tuple[datetime, ...] = ()
    source_bindings: Any = None
    collected_at: datetime | None = None

    def identifier(self, store: ControlStore) -> UUID:
        """Use actual UUID keys and deterministic UUIDs for fixed composite keys."""
        try:
            value = UUID(self.key)
            if value.version == 4:
                return value
        except ValueError:
            pass
        return record_id(self.kind, store.settings.instance_id, self.key)


def prepare_records(
    store: ControlStore,
    records: Sequence[RecordAdmission],
    guard: Callable[[Connection], None],
    *,
    publisher: UUID | None = None,
) -> None:
    """Reserve finite records outside owning SQL after current owner authorization."""
    capture = FirstBoundCapture(store)
    for record in records:

        def authorize(connection: Connection, item: RecordAdmission = record) -> bool:
            guard(connection)
            return bool(
                connection.execute(
                    text("SELECT control.retention_record_exists(:kind,:key)"),
                    {"kind": item.kind, "key": item.key},
                ).scalar_one()
            )

        capture.prepare(
            record.kind,
            record.identifier(store),
            record.key,
            record.binding,
            record.maximum_bytes,
            guard=authorize,
            source_bounds=record.source_bounds,
            source_bindings=record.source_bindings,
            first_collected_at=record.collected_at,
            publisher=publisher,
        )


def complete_record(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
    content: bytes,
    metadata: Any,
    *,
    until: datetime | None = None,
    binding: str | None = None,
) -> datetime | None:
    """Commit exact encoded private bytes and provenance with their first proposal."""
    identifier = RecordAdmission(kind, key, digest(None)).identifier(store)
    record = _record(connection, kind, identifier)
    if record is None:
        if store.settings.recovery_journal_profile is not None or runtime_enrolled(
            connection, network=store.settings.kind == "network"
        ):
            raise ServiceFault("journal_capture_pending")
        return until
    if binding is not None and record.plan.requestBindingSha256 != binding:
        raise ServiceFault("conflict", 409)
    return FirstBoundCapture(store).complete(connection, record, content, metadata, until=until)


def publish_records(store: ControlStore, records: Sequence[RecordAdmission]) -> None:
    """Require actual signed completion before acknowledgement outside owning SQL."""
    capture = FirstBoundCapture(store)
    for record in records:
        capture.publish(record.kind, record.identifier(store))


def record_clock(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
    fallback: datetime,
) -> datetime:
    """Reuse immutable source-local first metadata without depending on custody availability."""
    collected = connection.execute(
        text(
            "SELECT bound_plan->>'collectedAt' FROM control.recovery_retention_records "
            "WHERE record_kind=:kind AND record_key_sha256=:key"
        ),
        {"kind": kind, "key": digest(key)},
    ).scalar_one_or_none()
    return datetime.fromisoformat(collected) if collected is not None else fallback


def require_record(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
) -> None:
    """Require signed first facts and current policy using the first collection clock."""
    if read_locked_value(
        connection, "SELECT capture_gap FROM control.retention_health WHERE singleton", {}
    ):
        raise ServiceFault("journal_capture_pending")
    identifier = RecordAdmission(kind, key, digest(None)).identifier(store)
    record = require_first_bound(store, connection, kind, identifier)
    if record is None:
        return
    if record.completion is None:
        raise ServiceFault("journal_capture_pending")
    role = RETENTION_RECORD_ROLES[kind]
    seconds = read_locked_value(
        connection,
        "SELECT CASE :role WHEN 'input' THEN input_seconds WHEN 'result' THEN result_seconds "
        "WHEN 'knowledge' THEN knowledge_seconds WHEN 'history' THEN history_seconds "
        "ELSE configuration_seconds END FROM control.retention_policy WHERE singleton",
        {"role": role},
    )
    local = FirstBoundCapture(store).periods[role]
    if seconds is None or local is None:
        raise ServiceFault("retention_unavailable")
    until = min(
        datetime.fromisoformat(record.completion.effectiveDeleteBy),
        datetime.fromisoformat(record.plan.collectedAt)
        + timedelta(seconds=min(int(seconds), local)),
    )
    now = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
    if now >= until:
        raise ServiceFault("content_expired", 410)


def mark_record_gap(connection: Connection) -> None:
    """Use preallocated monotonic bookkeeping when a mandatory denial cannot capture."""
    connection.execute(text("UPDATE control.retention_health SET capture_gap=true WHERE singleton"))


def capture_unavailable(error: ServiceFault) -> bool:
    """Permit only a failed-capture safety path; exact-identity conflicts still refuse SQL."""
    return (
        error.code.startswith("journal_") and error.code != "journal_conflict"
    ) or error.code in {
        "rate_limited",
        "storage_pressure",
        "storage_unavailable",
        "configuration_retention_unconfigured",
        "content_expired",
    }


def optional_capture_gap(error: Exception) -> bool:
    """Report whether dropping optional content after this failure leaves a gap.

    Content that reached its own deadline is dropped, not retained, so no private
    value lacks its first record. Every other failure still leaves a durable gap.
    """
    return not (isinstance(error, ServiceFault) and error.code == "content_expired")


def verify_record_transaction(connection: Connection) -> None:
    """Check only new first-bound constraints before releasing a safety savepoint."""
    connection.execute(text("SET CONSTRAINTS control.complete_retention_record IMMEDIATE"))
    connection.execute(text("SET CONSTRAINTS control.complete_retention_record DEFERRED"))


def local_record_deadline(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
) -> datetime | None:
    """Apply restrictive local clocks without parsing publication receipts or contacting custody."""
    row = (
        connection.execute(
            text(
                "SELECT bound_plan,completion FROM control.recovery_retention_records "
                "WHERE record_kind=:kind AND record_key_sha256=:key"
            ),
            {"kind": kind, "key": digest(key)},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    plan = row["bound_plan"]
    role = RETENTION_RECORD_ROLES[kind]
    seconds = connection.execute(
        text(
            "SELECT CASE :role WHEN 'input' THEN input_seconds WHEN 'result' THEN result_seconds "
            "WHEN 'knowledge' THEN knowledge_seconds WHEN 'history' THEN history_seconds "
            "ELSE configuration_seconds END FROM control.retention_policy WHERE singleton"
        ),
        {"role": role},
    ).scalar_one()
    local = FirstBoundCapture(store).periods[role]
    if seconds is None or local is None:
        raise ServiceFault("retention_unavailable")
    bounds = [
        datetime.fromisoformat(plan["originalDeleteBy"]),
        datetime.fromisoformat(plan["effectiveDeleteBy"]),
        datetime.fromisoformat(plan["collectedAt"]) + timedelta(seconds=min(int(seconds), local)),
    ]
    if row["completion"] is not None:
        bounds.append(datetime.fromisoformat(row["completion"]["effectiveDeleteBy"]))
    return min(bounds)


def record_available(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
) -> bool:
    """Withhold private history while preserving independent mandatory control processing."""
    try:
        require_record(store, connection, kind, key)
    except ServiceFault:
        return False
    return True
