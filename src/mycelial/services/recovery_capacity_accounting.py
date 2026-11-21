"""Select exact provider accounting facts without exposing request payloads."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import Connection, RowMapping, text

from mycelial.services.recovery_capacity_accounting_types import CapacityAccountingState

CAPACITY_FAMILY: Final = "work_capacity"


def capacity_key(requester: UUID, request: UUID, *, release: bool = False) -> UUID:
    """Keep one admission and one terminal pending release per exact request."""
    operation = "release" if release else "admission"
    return uuid5(NAMESPACE_URL, f"mycelial-pending-capacity-v1/{requester}/{request}/{operation}")


def capacity_row(connection: Connection) -> RowMapping:
    """Read capacity under the caller's owning storage lock."""
    return (
        connection.execute(
            text("SELECT pending,running,return_reserved,revision FROM control.work_capacity")
        )
        .mappings()
        .one()
    )


def capacity_release_due(connection: Connection) -> RowMapping | None:
    """Select one retained closed hold with evidence that no worker still owns it."""
    return (
        connection.execute(
            text("""
                SELECT w.*,t.record AS stopped_task FROM control.work_requests AS w
                LEFT JOIN control.work_tasks AS t ON t.task_id=w.task_id
                WHERE w.reserved AND (
                    w.decision->>'decision' IN ('declined','expired','withdrawn') OR (
                        w.decision->>'decision'='accepted'
                        AND t.record->'cancellation'->>'state'='confirmed'
                        AND NOT EXISTS (
                            SELECT 1 FROM control.worker_jobs AS j WHERE j.task_id=t.task_id
                            AND (j.job->>'state'<>'stopped'
                                OR NOT (j.job ? 'supervisorEvidenceRef'))
                        )
                    )
                ) ORDER BY w.received_at,w.requester_id,w.request_id LIMIT 1
            """)
        )
        .mappings()
        .one_or_none()
    )


def _clock(value: Any) -> str:
    observed = datetime.fromisoformat(value) if isinstance(value, str) else value
    return observed.astimezone(UTC).isoformat().replace("+00:00", "Z")


def capacity_state(
    capacity: RowMapping | dict[str, Any],
    row: dict[str, Any],
    *,
    limits: dict[str, Any] | None = None,
    absent: bool = False,
    stopped_task: dict[str, Any] | None = None,
) -> CapacityAccountingState:
    """Project bounded control scalars from one observed source mutation."""
    return CapacityAccountingState(
        requestId=str(row["request_id"]),
        requesterId=str(row["requester_id"]),
        principalId=str(row["principal_id"]),
        requestSha256=row["request_sha256"],
        offeredAcceptBy=_clock(row["terms"]["acceptBy"]),
        revision=capacity["revision"],
        pending=capacity["pending"],
        running=capacity["running"],
        returnReserved=capacity["return_reserved"],
        reserved=False if absent else row["reserved"],
        decision=None if absent else row["decision"]["decision"],
        decisionRevision=None if absent else row["decision"]["revision"],
        decidedAt=None if absent else row["decision"].get("decidedAt"),
        receivedAt=None if absent else _clock(row["received_at"]),
        acceptEndsAt=None if absent else _clock(row["accept_ends_at"]),
        deleteBy=None if absent else _clock(row["delete_by"]),
        pendingLimit=limits["pendingTaskLimit"] if limits is not None else None,
        acceptanceSeconds=limits["acceptanceSeconds"] if limits is not None else None,
        stoppedTaskId=stopped_task["taskRef"]["taskId"] if stopped_task is not None else None,
        stoppedTaskRevision=stopped_task["revision"] if stopped_task is not None else None,
        stoppedAt=stopped_task["cancellation"]["updatedAt"] if stopped_task is not None else None,
    )
