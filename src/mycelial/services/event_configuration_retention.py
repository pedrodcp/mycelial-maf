"""Keep event-source configuration clocks independent of received signal times."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.configuration_retention import ConfigurationRetention
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

if TYPE_CHECKING:
    from mycelial.services.recovery_first_bound import BoundRecord


def event_source_digest(values: dict[str, Any], schema: dict[str, Any] | bool) -> str:
    """Bind the closed source identity and schema without a fabricated definition."""
    body = {
        "principalId": str(values["principal"]),
        "sourceId": values["source"],
        "typeRef": {"name": values["name"], "version": values["version"]},
        "payloadSchema": schema,
    }
    return hashlib.sha256(rfc8785.dumps(body)).hexdigest()


class EventSourceRetention:
    """Guard operator-installed schemas before any signal validation or acceptance."""

    def __init__(self, store: ControlStore | None = None) -> None:
        """Use runtime settings, or only privileged operator policy during provisioning."""
        self.store = store

    def _seconds(self, connection: Connection) -> int:
        if self.store is not None:
            return ConfigurationRetention(self.store).seconds(connection)
        seconds = connection.execute(
            text("SELECT configuration_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        if seconds is None:
            raise ServiceFault("configuration_retention_unconfigured", 503)
        return int(seconds)

    def bind(
        self,
        connection: Connection,
        values: dict[str, Any],
        digest: str,
        *,
        capture: BoundRecord | None = None,
    ) -> None:
        """Record one server receipt after the operator has authorized a new source."""
        seconds = self._seconds(connection)
        collected = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        original = collected + timedelta(seconds=seconds)
        if capture is not None:
            collected = datetime.fromisoformat(capture.plan.collectedAt)
            original = datetime.fromisoformat(capture.plan.originalDeleteBy)
        connection.execute(
            text(
                "INSERT INTO control.event_source_retention(body_id,principal_id,source_id,"
                "type_name,type_version,sha256,collected_at,original_delete_by,"
                "effective_delete_by) "
                "VALUES(:body,:principal,:source,:name,:version,:digest,:collected,:original,:until)"
            ),
            {
                **values,
                "body": UUID(capture.plan.recordRef.recordId) if capture is not None else uuid4(),
                "digest": digest,
                "collected": collected,
                "original": original,
                "until": min(original, collected + timedelta(seconds=seconds)),
            },
        )

    def require(self, connection: Connection, values: dict[str, Any]) -> dict[str, Any]:
        """Require original source provenance without fetching private schema literals."""
        seconds = self._seconds(connection)
        retained = (
            connection.execute(
                text(
                    "SELECT r.body_id,r.sha256,r.collected_at,r.original_delete_by,"
                    "r.effective_delete_by,EXISTS(SELECT 1 FROM control.retention_quarantine q "
                    "WHERE q.kind='event_configuration' AND q.record_key=r.body_id::text) "
                    "AS quarantined FROM control.event_sources s LEFT JOIN "
                    "control.event_source_retention r "
                    "USING(principal_id,source_id,type_name,type_version) "
                    "WHERE s.principal_id=:principal AND s.source_id=:source "
                    "AND s.type_name=:name AND s.type_version=:version"
                ),
                values,
            )
            .mappings()
            .one_or_none()
        )
        if retained is None:
            raise ServiceFault("forbidden", 403)
        if retained["quarantined"] or any(
            retained[field] is None
            for field in (
                "body_id",
                "sha256",
                "collected_at",
                "original_delete_by",
                "effective_delete_by",
            )
        ):
            raise ServiceFault("configuration_quarantined", 409)
        if self.store is not None:
            from mycelial.services.recovery_first_bound import require_first_bound

            require_first_bound(self.store, connection, "event_configuration", retained["body_id"])
        until = min(
            retained["original_delete_by"],
            retained["effective_delete_by"],
            retained["collected_at"] + timedelta(seconds=seconds),
        )
        if datetime.now(UTC) >= until:
            raise ServiceFault("configuration_expired", 410)
        return dict(retained)

    def schema(self, connection: Connection, values: dict[str, Any]) -> dict[str, Any]:
        """Check lifetime and exact identity before returning a schema for fresh use."""
        retained = self.require(connection, values)
        schema = connection.execute(
            text(
                "SELECT s.payload_schema FROM control.event_sources s "
                "WHERE s.principal_id=:principal AND s.source_id=:source "
                "AND s.type_name=:name AND s.type_version=:version"
            ),
            values,
        ).scalar_one()
        if (
            not isinstance(schema, dict)
            or event_source_digest(values, schema) != retained["sha256"]
        ):
            raise ServiceFault("configuration_unavailable", 503)
        return schema
