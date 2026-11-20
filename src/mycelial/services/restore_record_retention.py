"""Apply closed record bounds conservatively without reconstructing private bodies."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from mycelial.services.recovery_journal import FirstRetentionBoundCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

CONFIGURATION_FAMILIES = {
    "configuration_retention": "configuration_body",
    "event_source_retention": "event_configuration",
    "network_configuration_retention": "network_configuration",
}


class RecordRetentionReplay:
    """Join captured first identities to baseline rows and retain only stricter deadlines."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Index a bounded verified journal; missing baseline bodies stay deferred."""
        completions: dict[tuple[str, str], FirstRetentionBoundCapsule] = {
            (
                entry.record.data.boundPlan.recordRef.recordKind,
                entry.record.data.boundPlan.recordRef.recordId,
            ): entry.record.data
            for entry in snapshot.journal.records
            if entry.record.phase == "commit"
            and isinstance(entry.record.data, FirstRetentionBoundCapsule)
        }
        self.bounds: dict[tuple[str, str], datetime] = {}
        matched: set[tuple[str, str]] = set()
        for family, row in snapshot.baseline.baseline.iter_records():
            kind = CONFIGURATION_FAMILIES.get(family)
            if kind is None:
                continue
            key = (kind, row["body_id"])
            completion = completions.get(key)
            if completion is None:
                continue
            plan = completion.boundPlan
            if datetime.fromisoformat(row["collected_at"]) != datetime.fromisoformat(
                plan.collectedAt
            ) or datetime.fromisoformat(row["original_delete_by"]) != datetime.fromisoformat(
                plan.originalDeleteBy
            ):
                raise ServiceFault("restore_projection_conflict", 409)
            self.bounds[key] = datetime.fromisoformat(completion.effectiveDeleteBy)
            matched.add(key)
        self.deferred_count = sum(
            (
                entry.record.data.boundPlan.recordRef.recordKind,
                entry.record.data.boundPlan.recordRef.recordId,
            )
            not in matched
            for entry in snapshot.suffix
            if entry.record.phase == "commit"
            and isinstance(entry.record.data, FirstRetentionBoundCapsule)
        )

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Shorten a matching safe baseline row without replacing its first clock."""
        kind = CONFIGURATION_FAMILIES.get(family)
        if kind is not None:
            until = self.bounds.get((kind, row["body_id"]))
            if until is not None and until < datetime.fromisoformat(row["effective_delete_by"]):
                row["effective_delete_by"] = until.isoformat()
        return row
