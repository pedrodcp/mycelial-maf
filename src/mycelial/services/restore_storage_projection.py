"""Combine unique confirmed source charges without refunding baseline reservations."""

from __future__ import annotations

import copy
import time
from typing import Any

from mycelial.services.recovery_journal import MAX_SAFE
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault


class StorageHolds:
    """Compose known deltas and observed aggregate floors across replay families.

    Taking a maximum per family can lose independent new charges; adding a delta
    to an already observed aggregate can double charge it. Sum all unique new
    charges once, then take the maximum against new source aggregate observations.
    This is a conservative hold, not a complete current ledger or free capacity.
    """

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Read the protected baseline outside target SQL under the replay time bound."""
        self._baseline = None
        self._record: dict[str, Any] | None = None
        self._seen: set[tuple[str, str]] = set()
        self._observed = False
        self._control = self._payload = self._control_floor = self._payload_floor = 0
        deadline = time.monotonic() + 300
        for family, row in snapshot.baseline.baseline.iter_records():
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")
            if family == "storage_usage":
                if self._baseline is not None:
                    raise ServiceFault("restore_projection_conflict", 409)
                self._baseline = copy.deepcopy(row)

    def retain(
        self,
        family: str,
        identifier: str,
        *,
        control: int,
        payload: int,
        observed_control: int,
        observed_payload: int,
    ) -> None:
        """Register one genuinely new control's charge, never an already-baseline row."""
        key = (family, identifier)
        if key in self._seen or any(
            type(value) is not int or not 0 <= value <= MAX_SAFE
            for value in (control, payload, observed_control, observed_payload)
        ):
            raise ServiceFault("restore_projection_conflict", 409)
        self._seen.add(key)
        self._control += control
        self._payload += payload
        self._control_floor = max(self._control_floor, observed_control)
        self._payload_floor = max(self._payload_floor, observed_payload)

    def observe(self, control: int, payload: int) -> None:
        """Raise the floor to a signed source total, which never lowers the hold."""
        self._observed = True
        self._control_floor = max(self._control_floor, control)
        self._payload_floor = max(self._payload_floor, payload)

    def finish(self) -> None:
        """Validate the combined hold before entering the target write transaction."""
        if not self._seen and not self._observed:
            return
        row = self._baseline
        if (
            row is None
            or row["singleton"] is not True
            or any(
                type(row[field]) is not int or not 0 <= row[field] <= MAX_SAFE
                for field in ("control_bytes", "payload_bytes")
            )
        ):
            raise ServiceFault("restore_storage_replay_incomplete", 409)
        row = copy.deepcopy(row)
        row["control_bytes"] = max(row["control_bytes"] + self._control, self._control_floor)
        row["payload_bytes"] = max(row["payload_bytes"] + self._payload, self._payload_floor)
        if max(row["control_bytes"], row["payload_bytes"]) > MAX_SAFE:
            raise ServiceFault("restore_projection_limit")
        self._record = row

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Substitute only the prepared held totals; source bytes remain unavailable."""
        if family == "storage_usage" and self._record is not None:
            return self._record
        return row
