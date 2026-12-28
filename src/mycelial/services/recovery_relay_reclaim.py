"""Free the control storage of published relays that independent custody still holds."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast
from uuid import UUID, uuid4

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    JournalClient,
    verify_append_receipt,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.recovery_quota_accounting import QuotaKind
    from mycelial.services.store import ControlStore

RelayKind = Literal[
    "accounting_change",
    "action_change",
    "child_change",
    "session_change",
    "delivery_change",
    "allocation",
    "allocation_claim",
    "allocation_task",
    "allocation_closure",
    "allocation_observation",
    "action_claim",
    "action_observation",
    "authority",
    "fencing",
    "membership",
    "consent",
    "collection",
    "derived_collection",
    "file_collection",
    "file_staging",
    "received_collection",
    "task_derivation",
    "work_acceptance",
    "worker_checkpoint",
    "worker_checkpoint_removal",
    "worker_launch",
    "worker_session",
    "worker_stop",
]
TOMBSTONE_BYTES = 2048
MAX_BATCH_RELAYS = 64
MAX_BATCH_PUBLISHERS = 8
MAX_BATCHES = 16
CUSTODY_SECONDS = 5.0
# Old storage can wait. A scan of all the families each second slows the requests.
RECLAIM_POLL_SECONDS = 10.0


@dataclass(frozen=True)
class RelayCandidate:
    """Name one relay whose signatures its own family has already verified."""

    key: UUID
    ordinal: int
    transaction_id: str
    terminal: AppendReceipt
    # The family's fixed relay charge, for a relay older than the charge ledger.
    fixed_bytes: int
    seals: bool = False


@dataclass(frozen=True)
class RelayPage:
    """Return candidates in ordinal order; ``cursor`` is None after the last row."""

    profile: Path
    candidates: tuple[RelayCandidate, ...]
    cursor: int | None


class RelayFamily(Protocol):
    """Select one kind's candidates; the SQL function checks every rule again."""

    @property
    def kind(self) -> RelayKind:
        """Return the closed relay kind that this family owns."""

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return at most ``limit`` authenticated candidates above one ordinal."""


@dataclass(frozen=True)
class Tombstone:
    """Hold the authenticated end of one closed subject."""

    subject: UUID
    row_key: UUID
    head_change_key: UUID
    head_ordinal: int
    terminal: AppendReceipt
    facts: dict[str, Any] | None


@dataclass(frozen=True)
class _Batch:
    operation: UUID
    kind: RelayKind
    keys: tuple[UUID, ...]
    hashes: tuple[str, ...]

    @property
    def digest(self) -> str:
        """Bind the accounting change to the exact relays that it releases."""
        relays = [[str(key), value] for key, value in zip(self.keys, self.hashes, strict=True)]
        return hashlib.sha256(
            rfc8785.dumps(["mycelial-relay-reclaim-v1", str(self.operation), self.kind, relays])
        ).hexdigest()


class _Refused(Exception):
    """Report a batch that broke a reclaim rule, never a custody or storage outage."""


def marker_subject(family: str, subject: UUID) -> UUID:
    """Name the marker of one family's subject, as ``control.relay_marker_subject`` does.

    Families of one relay kind can share a subject, and a marker is unique by
    kind and subject.
    """
    return UUID(hashlib.sha256(f"{family}/{subject}".encode()).hexdigest()[:32])


def retained_head(
    connection: Connection,
    kind: RelayKind,
    subject: UUID,
    profile: ClientProfile,
    transaction_id: Callable[[UUID], str],
) -> Tombstone | None:
    """Return a closed subject's signed end, or None when it has no tombstone.

    A guard must call this before it reads "no relay" as "never captured". The
    caller derives the transaction ID of its own change key, so a receipt that
    belongs to another change can't vouch for this subject.
    """
    row = (
        connection.execute(
            text("""
                SELECT subject,row_key,head_change_key,head_ordinal,terminal_receipt,facts
                FROM control.recovery_relay_tombstones
                WHERE relay_kind=CAST(:kind AS control.relay_kind) AND subject=:subject
            """),
            {"kind": kind, "subject": subject},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        terminal = AppendReceipt.model_validate(row["terminal_receipt"])
    except ValidationError:
        raise ServiceFault("journal_capture_pending") from None
    verify_append_receipt(profile, terminal)
    if terminal.phase != "commit" or terminal.transactionId != transaction_id(
        row["head_change_key"]
    ):
        raise ServiceFault("journal_capture_pending")
    return Tombstone(
        row["subject"],
        row["row_key"],
        row["head_change_key"],
        row["head_ordinal"],
        terminal,
        row["facts"],
    )


class RelayReclaimer:
    """Delete relays only through the reclaim function, one saved batch at a time.

    The custodian refuses every other quota reservation while one is open. So a
    batch is saved in SQL before its reservation, and each poll finishes the
    saved batch before it selects another one. The delete, the tombstones, the
    refund and the end of the saved batch share one transaction.
    """

    def __init__(self, store: ControlStore, families: Sequence[RelayFamily] = ()) -> None:
        """Start with no family: each one registers when its delete code lands."""
        self.store = store
        self.families = tuple(families)
        self._instance = UUID(store.settings.instance_id)
        self._cursors: dict[RelayKind, int] = {}
        self._turn = 0

    def reclaim_due(self) -> None:
        """Finish an interrupted batch, then reclaim a bounded number of new ones."""
        saved = self._saved()
        if saved is not None:
            self._finish(saved)
        if not self.families:
            return
        budget = MAX_BATCHES
        # Start at another family on each poll, so a busy one can't starve the rest.
        start = self._turn % len(self.families)
        self._turn += 1
        for family in (*self.families[start:], *self.families[:start]):
            while budget and self._next(family):
                budget -= 1

    def _saved(self) -> _Batch | None:
        with self.store.pools.ordinary.begin() as connection:
            row = connection.execute(
                text("""
                    SELECT operation,relay_kind::text,relay_keys,terminal_hashes
                    FROM control.recovery_relay_reclaim_batch WHERE singleton
                """)
            ).one_or_none()
        if row is None:
            return None
        return _Batch(row[0], cast(RelayKind, row[1]), tuple(row[2]), tuple(row[3]))

    def _next(self, family: RelayFamily) -> bool:
        """Reclaim one page and report whether this family may have more."""
        with self.store.pools.ordinary.begin() as connection:
            page = family.page(connection, self._cursors.get(family.kind, 0), MAX_BATCH_RELAYS)
            chosen, cursor, net = self._choose(connection, family.kind, page)
        if net > 0:
            held = self._held(page.profile, chosen)
            # A relay that custody doesn't hold stays. The next scan sees it again.
            if len(held) == len(chosen):
                batch = _Batch(
                    uuid4(),
                    family.kind,
                    tuple(item.key for item in held),
                    tuple(item.terminal.recordHash for item in held),
                )
                self._save(batch)
                self._finish(batch)
        self._cursors[family.kind] = 0 if cursor is None else cursor
        return cursor is not None

    def _choose(
        self, connection: Connection, kind: RelayKind, page: RelayPage
    ) -> tuple[tuple[RelayCandidate, ...], int | None, int]:
        """Stop before a ninth publisher and estimate what the batch would free."""
        rows = connection.execute(
            text("""
                SELECT relay_key,control_bytes,publisher_id FROM control.recovery_relay_charges
                WHERE relay_kind=CAST(:kind AS control.relay_kind) AND relay_key=ANY(:keys)
            """),
            {"kind": kind, "keys": [item.key for item in page.candidates]},
        ).all()
        ledger = {row[0]: (row[1], row[2]) for row in rows}
        chosen: list[RelayCandidate] = []
        publishers: set[UUID] = set()
        net, cursor = 0, page.cursor
        for item in page.candidates[:MAX_BATCH_RELAYS]:
            charged, publisher = ledger.get(item.key, (item.fixed_bytes, None))
            if publisher is not None and publisher not in publishers:
                if len(publishers) == MAX_BATCH_PUBLISHERS:
                    cursor = chosen[-1].ordinal
                    break
                publishers.add(publisher)
            chosen.append(item)
            net += charged - (TOMBSTONE_BYTES if item.seals else 0)
        return tuple(chosen), cursor, net - self._overhead(connection, len(publishers))

    def _overhead(self, connection: Connection, publishers: int) -> int:
        """Count the accounting relays that a reclaim itself adds."""
        from mycelial.services.recovery_accounting_changes import RELAY_BYTES

        return RELAY_BYTES * (1 + publishers) if self.store.accounting.active(connection) else 0

    @staticmethod
    def _held(profile: Path, chosen: Sequence[RelayCandidate]) -> list[RelayCandidate]:
        """Keep the relays whose exact terminal the custodian returns now."""
        held = []
        with JournalClient(profile, deadline=time.monotonic() + CUSTODY_SECONDS) as client:
            for item in chosen:
                try:
                    state = client.read_transaction(item.transaction_id)
                except ServiceFault as error:
                    if error.code == "journal_not_found":
                        continue
                    raise
                if state.state == "committed" and state.terminalReceipt == item.terminal:
                    held.append(item)
        return held

    def _save(self, batch: _Batch) -> None:
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_relay_reclaim_batch
                        (operation,relay_kind,relay_keys,terminal_hashes)
                    VALUES(:operation,CAST(:kind AS control.relay_kind),:keys,:hashes)
                """),
                self._values(batch),
            )

    @staticmethod
    def _values(batch: _Batch) -> dict[str, Any]:
        return {
            "operation": batch.operation,
            "kind": batch.kind,
            "keys": list(batch.keys),
            "hashes": list(batch.hashes),
        }

    def _finish(self, batch: _Batch) -> None:
        try:
            self._reclaim(batch)
        except _Refused:
            self._abandon(batch)

    def _reclaim(self, batch: _Batch) -> None:
        """Delete, refund and account in one transaction, or change nothing."""
        from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE, bind_quota_owner
        from mycelial.services.store import charge, charge_publisher

        try:
            with self.store.pools.ordinary.begin() as connection:
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                bind_quota_owner(connection, batch.operation, batch.digest)
                quota = connection.info.get(QUOTA_CAPTURE)
                if quota is not None:
                    quota.begin_release()
                # Every reclaim rule runs here, before custody sees a reservation.
                (_, released), *publishers = connection.execute(
                    text("""
                        SELECT publisher_id,released_bytes FROM control.reclaim_relays(
                            CAST(:kind AS control.relay_kind),:keys,:hashes,:operation)
                    """),
                    self._values(batch),
                ).all()
                if released <= self._overhead(connection, len(publishers)):
                    raise _Refused
                charge(connection, -released, 0, admission=False)
                for publisher, amount in publishers:
                    charge_publisher(connection, publisher, -amount, 0)
        except DBAPIError as error:
            # P0001 is a rule raised by the function or a relay trigger, and 23xxx
            # a tombstone over its bounds. Anything else is an outage: keep the batch.
            state = getattr(error.orig, "sqlstate", None) or ""
            if state == "P0001" or state.startswith("23"):
                raise _Refused from None
            raise
        except ServiceFault as error:
            # Only a refund below zero is refused with this code.
            if error.code == "rate_limited":
                raise _Refused from None
            raise

    def _abandon(self, batch: _Batch) -> None:
        """Drop a refused batch without deleting or refunding anything.

        An earlier attempt may have left its quota reservation open in custody,
        which blocks every other storage change. Complete it as a change that
        released nothing and paid only for its own accounting relays.
        """
        from mycelial.services.recovery_quota_accounting import (
            QUOTA_CAPTURE,
            bind_quota_owner,
            quota_change_id,
        )

        with self.store.pools.ordinary.begin() as connection:
            subjects: list[tuple[QuotaKind, UUID]] = []
            if self.store.accounting.active(connection):
                publishers = connection.execute(
                    text("""
                        SELECT DISTINCT publisher_id FROM control.recovery_relay_charges
                        WHERE relay_kind=CAST(:kind AS control.relay_kind)
                            AND relay_key=ANY(:keys) AND publisher_id IS NOT NULL
                        ORDER BY publisher_id
                    """),
                    {"kind": batch.kind, "keys": list(batch.keys)},
                ).scalars()
                subjects = [
                    ("storage", self._instance),
                    *(("publisher", publisher) for publisher in publishers),
                ]
            deadline = time.monotonic() + 2
            unresolved = [
                (kind, subject)
                for kind, subject in subjects
                if self.store.accounting.reserved(
                    connection,
                    quota_change_id(batch.operation, self._instance, kind, subject),
                    deadline=deadline,
                )
            ]
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            quota = connection.info.get(QUOTA_CAPTURE)
            if quota is not None and unresolved:
                bind_quota_owner(connection, batch.operation, batch.digest)
                quota.begin_release()
                for kind, subject in unresolved:
                    quota.settle(connection, kind, subject)
            connection.execute(
                text("DELETE FROM control.recovery_relay_reclaim_batch WHERE operation=:operation"),
                {"operation": batch.operation},
            )
