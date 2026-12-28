"""Replace the relays of an ended allocation with one signed marker (ticket 62).

An ended allocation holds no capacity and accepts no more work, and neither can
come back. Its issuance relay goes first and leaves a 2 KiB marker. The claim,
closure, task and observation relays may go only after that marker exists.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services import recovery_accounting as issuance
from mycelial.services.recovery_accounting import RELAY_BYTES
from mycelial.services.recovery_allocation_claim import CLAIM_RELAY_BYTES, _claim
from mycelial.services.recovery_allocation_closure import CLOSURE_BYTES, _closure
from mycelial.services.recovery_allocation_observation import OBSERVATION_BYTES, _observation
from mycelial.services.recovery_allocation_task import RELAY_BYTES as TASK_BYTES
from mycelial.services.recovery_allocation_task import _history
from mycelial.services.recovery_journal import AppendReceipt, verify_append_receipt
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 512 KiB of each kind is held.
MIN_RECLAIM_RELAYS = 32

_ENDED = """
    SELECT c.allocation_id FROM control.recovery_accounting_outbox c
        JOIN control.request_allocations a USING(allocation_id)
    WHERE c.terminal_receipt IS NOT NULL AND NOT a.reservation_held AND NOT a.continuation_open
        AND NOT EXISTS(SELECT FROM control.recovery_allocation_claims p
            WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
        AND NOT EXISTS(SELECT FROM control.recovery_allocation_closures p
            WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
        AND NOT EXISTS(SELECT FROM control.recovery_allocation_observations p
            WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
        AND NOT EXISTS(SELECT FROM control.recovery_allocation_tasks p
            WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
"""
_MARKED = """
    SELECT c.allocation_id FROM control.{table} c
    WHERE EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='allocation' AND s.subject=c.allocation_id)
"""
_QUERIES: dict[RelayKind, str] = {
    "allocation": _ENDED,
    "allocation_claim": _MARKED.format(table="recovery_allocation_claims"),
    "allocation_closure": _MARKED.format(table="recovery_allocation_closures"),
    "allocation_observation": _MARKED.format(table="recovery_allocation_observations")
    + """
        AND NOT EXISTS(SELECT FROM control.recovery_allocation_tasks t
            WHERE t.allocation_id=c.allocation_id)
    """,
    "allocation_task": _MARKED.format(table="recovery_allocation_tasks") + " GROUP BY 1",
}


class _Relay(Protocol):
    @property
    def intent(self) -> AppendReceipt: ...

    @property
    def terminal(self) -> AppendReceipt | None: ...


class AllocationRelays:
    """Offer one kind of allocation relay to the reclaimer."""

    def __init__(
        self,
        store: ControlStore,
        kind: RelayKind,
        size: int,
        load: Callable[[Connection, UUID], _Relay | None],
    ) -> None:
        """Authenticate with the same profile and parsers as the live guards."""
        self.kind: RelayKind = kind
        self._store, self._size, self._load = store, size, load

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return the relays of ended allocations, in a fixed order.

        ``after`` is a position in that order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        store = self._store
        if (
            store.settings.kind != "agent"
            or store.settings.recovery_journal_profile is None
            or connection.execute(
                text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
            ).scalar_one_or_none()
            is None
        ):
            return RelayPage(Path(), (), None)
        profile = issuance._profile(store, connection)
        # One allocation has at most two task relays, and they go together.
        size = limit // 2 if self.kind == "allocation_task" else limit
        identifiers = (
            connection.execute(
                text(_QUERIES[self.kind] + " ORDER BY 1 OFFSET :after LIMIT :limit"),
                {"after": after, "limit": size},
            )
            .scalars()
            .all()
        )
        candidates = []
        for place, identifier in enumerate(identifiers, start=after + 1):
            for relay in self._relays(connection, identifier):
                if relay is None or relay.terminal is None:
                    raise ServiceFault("journal_capture_pending")
                verify_append_receipt(profile.value, relay.intent)
                verify_append_receipt(profile.value, relay.terminal)
                candidates.append(
                    RelayCandidate(
                        UUID(relay.intent.transactionId)
                        if self.kind == "allocation_task"
                        else identifier,
                        place,
                        relay.intent.transactionId,
                        relay.terminal,
                        self._size,
                        self.kind == "allocation",
                    )
                )
        if len(candidates) < MIN_RECLAIM_RELAYS or len(candidates) > limit:
            return RelayPage(profile.path, (), None)
        return RelayPage(
            profile.path, tuple(candidates), after + size if len(identifiers) == size else None
        )

    def _relays(self, connection: Connection, identifier: UUID) -> list[_Relay | None]:
        if self.kind == "allocation_task":
            return list(_history(self._store, connection, identifier))
        return [self._load(connection, identifier)]


def allocation_relays(store: ControlStore) -> tuple[AllocationRelays, ...]:
    """Return one family for each kind: the marker first, then what depends on it."""
    return (
        AllocationRelays(store, "allocation", RELAY_BYTES, issuance._relay),
        AllocationRelays(store, "allocation_claim", CLAIM_RELAY_BYTES, _claim),
        AllocationRelays(store, "allocation_closure", CLOSURE_BYTES, _closure),
        AllocationRelays(store, "allocation_task", TASK_BYTES, lambda *_: None),
        AllocationRelays(store, "allocation_observation", OBSERVATION_BYTES, _observation),
    )
