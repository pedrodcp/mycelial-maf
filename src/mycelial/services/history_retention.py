"""Fence private journal reads without removing durable acceptance or claim evidence."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.settings import ServiceFault


def history_available(
    connection: Connection,
    collected_at: datetime | None,
    *,
    pinned: datetime | None,
    local_seconds: int | None = None,
    until: datetime | None = None,
    origin: UUID | None = None,
) -> bool:
    """Use only the first authenticated clock and current immutable source lineage.

    Missing legacy provenance denies access. A private row's continued presence
    after expiry never grants fresh use, and absence never clears control state.
    """
    if collected_at is None or pinned is None:
        return False
    deadline = connection.execute(
        text("SELECT control.retention_history_bound(:collected)"),
        {"collected": collected_at},
    ).scalar_one()
    if not isinstance(deadline, datetime):
        return False
    deadline = min(deadline, pinned)
    if local_seconds is not None:
        deadline = min(deadline, collected_at + timedelta(seconds=local_seconds))
    if until is not None:
        deadline = min(deadline, until)
    if origin is not None:
        source_deadline = connection.execute(
            text("SELECT control.retention_bound(:origin)"), {"origin": origin}
        ).scalar_one()
        if not isinstance(source_deadline, datetime):
            return False
        deadline = min(deadline, source_deadline)
    return datetime.now(UTC) < deadline


def require_history(
    connection: Connection,
    collected_at: datetime | None,
    *,
    pinned: datetime | None,
    local_seconds: int | None = None,
    until: datetime | None = None,
    origin: UUID | None = None,
) -> None:
    """Deny expired raw content while leaving its irreversible control journal intact."""
    if collected_at is None or pinned is None:
        raise ServiceFault("content_quarantined", 410)
    if not history_available(
        connection,
        collected_at,
        pinned=pinned,
        local_seconds=local_seconds,
        until=until,
        origin=origin,
    ):
        raise ServiceFault("content_expired", 410)


def pin_history(connection: Connection, collected_at: datetime, seconds: int) -> datetime:
    """Persist the original local and operator ceiling before any policy can increase."""
    operator_bound = connection.execute(
        text("SELECT control.retention_history_bound(:collected)"),
        {"collected": collected_at},
    ).scalar_one()
    if not isinstance(operator_bound, datetime):
        raise ServiceFault("retention_unavailable")
    return min(operator_bound, collected_at + timedelta(seconds=seconds))
