"""Enforce explicit first-collection bounds for owner configuration bodies."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, cast
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

if TYPE_CHECKING:
    from mycelial.services.recovery_first_bound import BoundRecord


class ConfigurationRetention:
    """Keep content clocks independent from activation and command retry history."""

    def __init__(self, store: ControlStore) -> None:
        """Use the installed store and its explicitly configured retention period."""
        self.store = store

    def seconds(self, connection: Connection) -> int:
        """Require both local and separately provisioned operator policy."""
        local = self.store.settings.configuration_retention_seconds
        operator = connection.execute(
            text("SELECT configuration_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        if local is None or operator is None:
            raise ServiceFault("configuration_retention_unconfigured", 503)
        if local < operator:
            # A file edit is intended policy, not a committed retention decrease.
            # The privileged operator must persist the floor before fresh use;
            # reads never write a pin that would roll back with a denial.
            raise ServiceFault("configuration_policy_sync_required", 503)
        return int(operator)

    def bind(
        self, connection: Connection, body: UUID, *, capture: BoundRecord | None = None
    ) -> None:
        """Record one server clock inside the registration transaction, never a retry."""
        seconds = self.seconds(connection)
        collected = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        original = collected + timedelta(seconds=seconds)
        if capture is not None:
            collected = datetime.fromisoformat(capture.plan.collectedAt)
            original = datetime.fromisoformat(capture.plan.originalDeleteBy)
        until = min(original, collected + timedelta(seconds=seconds))
        connection.execute(
            text(
                "INSERT INTO control.configuration_retention(body_id,collected_at,"
                "original_delete_by,effective_delete_by) VALUES(:body,:collected,:original,:until)"
            ),
            {"body": body, "collected": collected, "original": original, "until": until},
        )

    def require(self, connection: Connection, body: UUID) -> datetime:
        """Deny absent provenance and expired content before any private body is used."""
        from mycelial.services.recovery_first_bound import require_first_bound

        require_first_bound(self.store, connection, "configuration_body", body)
        seconds = self.seconds(connection)
        row = (
            connection.execute(
                text(
                    "SELECT r.collected_at,r.original_delete_by,r.effective_delete_by,"
                    "EXISTS(SELECT 1 FROM control.retention_quarantine q WHERE "
                    "q.kind='configuration_body' AND q.record_key=r.body_id::text) AS quarantined "
                    "FROM control.configuration_retention r WHERE r.body_id=:body"
                ),
                {"body": body},
            )
            .mappings()
            .one_or_none()
        )
        if row is None or row["quarantined"]:
            raise ServiceFault("configuration_quarantined", 409)
        until = min(
            row["original_delete_by"],
            row["effective_delete_by"],
            row["collected_at"] + timedelta(seconds=seconds),
        )
        if datetime.now(UTC) >= until:
            raise ServiceFault("configuration_expired", 410)
        return cast(datetime, until)
