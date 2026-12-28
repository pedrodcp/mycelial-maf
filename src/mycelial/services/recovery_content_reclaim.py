"""Offer the collection relays of removed content to the reclaimer (ticket 62).

Descendants and retention read the first plan for the life of the content. So a
relay may go only after the local removal of its content is published. A removed
content has no private metadata, and every collection flow then answers that the
content has expired before it asks for a relay. No marker is needed.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.recovery_collection import _relay as original_relay
from mycelial.services.recovery_collection import require_collection_publication
from mycelial.services.recovery_derived_collection import _relay as derived_relay
from mycelial.services.recovery_derived_collection import require_derived_publication
from mycelial.services.recovery_file_collection import _file_profile
from mycelial.services.recovery_file_collection import _relay as file_relay
from mycelial.services.recovery_file_staging import _relay as staging_relay
from mycelial.services.recovery_file_staging import _verify as verify_staging
from mycelial.services.recovery_journal import AppendReceipt
from mycelial.services.recovery_received_collection import _relay as received_relay
from mycelial.services.recovery_received_collection import require_received_publication
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.recovery_task_derivation import _relay as task_relay
from mycelial.services.recovery_task_derivation import require_task_derivation_publication
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch. At most 3 MiB of one kind is held.
MIN_RECLAIM_RELAYS = 32

type _Read = Callable[[ControlStore, Connection, UUID], AppendReceipt | None]


@dataclass(frozen=True)
class _Family:
    kind: RelayKind
    query: str
    fixed_bytes: int
    read: _Read


def _original(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    require_collection_publication(store, connection, key)
    relay = original_relay(connection, key)
    return relay.terminal if relay is not None else None


def _derived(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    require_derived_publication(store, connection, key)
    relay = derived_relay(connection, key)
    return relay.terminal if relay is not None else None


def _task(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    require_task_derivation_publication(store, connection, key)
    relay = task_relay(connection, key)
    return relay.terminal if relay is not None else None


def _file(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    from mycelial.services.recovery_file_collection import require_file_collection_publication

    require_file_collection_publication(store, connection, key)
    relay = file_relay(connection, key)
    return relay.terminal if relay is not None else None


def _received(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    require_received_publication(store, connection, key)
    relay = received_relay(connection, key)
    return relay.terminal if relay is not None else None


def _staging(store: ControlStore, connection: Connection, key: UUID) -> AppendReceipt | None:
    relay = staging_relay(connection, key)
    if relay is None:
        return None
    verify_staging(_file_profile(store, connection), relay, terminal=True)
    return relay.terminal


def _query(table: str, key: str) -> str:
    """Compose fixed module constants only, never a caller's name."""
    return (
        f"SELECT c.{key} FROM control.{table} c "  # noqa: S608
        "WHERE c.terminal_receipt IS NOT NULL "
        "AND EXISTS(SELECT FROM control.recovery_deletion_publications p "
        "WHERE p.content_id=c.content_id) "
        f"ORDER BY c.{key} OFFSET :after LIMIT :limit"
    )


# A file or received relay also paid for the two removal proofs, the publication
# and the report of its content. Those 12 KiB stay charged.
_FAMILIES = (
    _Family("file_staging", _query("recovery_file_staging", "staging_id"), 24576, _staging),
    _Family("collection", _query("recovery_collection_outbox", "content_id"), 16384, _original),
    _Family(
        "derived_collection",
        _query("recovery_derived_collection_outbox", "content_id"),
        98304,
        _derived,
    ),
    _Family(
        "task_derivation",
        _query("recovery_task_derivation_outbox", "content_id"),
        98304,
        _task,
    ),
    _Family(
        "file_collection",
        _query("recovery_file_collection_outbox", "content_id"),
        20480,
        _file,
    ),
    _Family(
        "received_collection",
        _query("recovery_received_collections", "content_id"),
        53248,
        _received,
    ),
)


class ContentRelays:
    """Offer one kind of collection relay after its content is removed."""

    def __init__(self, store: ControlStore, family: _Family) -> None:
        """Authenticate with the same profile and validators as the live guards."""
        self._store, self._family = store, family
        self.kind: RelayKind = family.kind

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays whose content removal is published too.

        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        settings = self._store.settings
        if settings.kind != "agent" or settings.recovery_journal_profile is None:
            return RelayPage(Path(), (), None)
        keys = (
            connection.execute(text(self._family.query), {"after": after, "limit": limit})
            .scalars()
            .all()
        )
        if len(keys) < MIN_RECLAIM_RELAYS:
            return RelayPage(Path(), (), None)
        profile = _file_profile(self._store, connection)
        candidates = []
        for place, key in enumerate(keys, start=after + 1):
            terminal = self._family.read(self._store, connection, key)
            if terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    key, place, terminal.transactionId, terminal, self._family.fixed_bytes
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(keys) == limit else None
        )


def content_relays(store: ControlStore) -> tuple[ContentRelays, ...]:
    """Build one adapter for each collection kind."""
    return tuple(ContentRelays(store, family) for family in _FAMILIES)
