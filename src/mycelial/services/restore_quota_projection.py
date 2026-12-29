"""Replay signed storage and publisher totals as floors of the restored usage.

A signed total proves that the source used this much at that time. The projection
keeps the highest total and ignores each release, because a restored copy cannot
prove that the released bytes are free now.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

from mycelial.services.recovery_accounting_change_types import QuotaAccountingState
from mycelial.services.recovery_journal import AccountingChangeCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault


def quota_total(data: object) -> tuple[str, QuotaAccountingState] | None:
    """Return the subject and the committed total of a quota change."""
    if isinstance(data, AccountingChangeCapsule) and isinstance(data.after, QuotaAccountingState):
        return data.plan.subjectId, data.after
    return None


class QuotaReplay:
    """Prepare the highest signed totals before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot, storage: StorageHolds) -> None:
        """Send storage totals to the combined hold and keep one floor for each publisher."""
        self._floors: dict[str, tuple[int, int]] = {}
        self._new: list[str] = []
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        authority = snapshot.journal.checkpoint.authorityRef
        for signed in snapshot.suffix:
            guard()
            total = quota_total(signed.record.data) if signed.record.phase == "commit" else None
            if total is None:
                continue
            subject, state = total
            if state.kind == "storage":
                if subject != authority.id:
                    raise ServiceFault("restore_projection_conflict", 409)
                storage.observe(state.controlBytes, state.payloadBytes)
                continue
            control, payload = self._floors.get(subject, (0, 0))
            self._floors[subject] = (
                max(control, state.controlBytes),
                max(payload, state.payloadBytes),
            )
        if not self._floors:
            return
        missing = set(self._floors)
        for family, row in snapshot.baseline.baseline.iter_records():
            guard()
            if family == "publication_usage":
                missing.discard(row["principal_id"])
        self._new = sorted(missing)

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Raise a publisher row to its floor; a higher baseline total stays."""
        floor = self._floors.get(row["principal_id"]) if family == "publication_usage" else None
        if floor is None:
            return row
        return row | {
            "control_bytes": max(row["control_bytes"], floor[0]),
            "payload_bytes": max(row["payload_bytes"], floor[1]),
        }

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield the usage of publishers that are not in the baseline."""
        for principal in self._new:
            control, payload = self._floors[principal]
            yield (
                "publication_usage",
                {"principal_id": principal, "control_bytes": control, "payload_bytes": payload},
            )
