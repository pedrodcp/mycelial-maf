"""Collect exact quota deltas in the SQL transaction that retains the record."""

from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Literal
from uuid import UUID, uuid5

from sqlalchemy import Connection, RowMapping, text

from mycelial.services.recovery_accounting_change_types import QuotaAccountingState
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.recovery_accounting_changes import AccountingCapture, PreparedAccounting
    from mycelial.services.store import ControlStore

QUOTA_CAPTURE = "mycelial_quota_capture"
QUOTA_CUSTODY_SECONDS = 1.5
MAX_QUOTA_ATTEMPTS = 16
QuotaKind = Literal["storage", "publisher"]


def quota_change_id(owner: UUID, instance: UUID, kind: QuotaKind, subject: UUID) -> UUID:
    """Return the original charge identity for one authenticated owner and quota subject."""
    return uuid5(owner, f"mycelial:quota:v1:{instance}:{kind}:{subject}")


def quota_attempts(change: UUID) -> list[UUID]:
    """Return the identities that one charge can use, in the order of their use.

    Another change can close a reservation that has no SQL change (ticket 66). The
    exact retry then reserves again with the next identity. At most one of these
    identities has a relay in SQL, and callers always name the first one.
    """
    return [
        change,
        *(
            uuid5(change, f"mycelial:quota-attempt:v1:{number}")
            for number in range(2, MAX_QUOTA_ATTEMPTS + 1)
        ),
    ]


@dataclass(frozen=True)
class QuotaOwner:
    """Identify the business operation that owns one group of quota changes."""

    operation: UUID
    request_digest: str | None


def bind_quota_owner(
    connection: Connection, operation: UUID, request_digest: str | None = None
) -> None:
    """Bind the owning operation before its first quota change."""
    transaction = connection.info.get(QUOTA_CAPTURE)
    if transaction is not None:
        transaction.bind(QuotaOwner(operation, request_digest))


def _storage_change_id(store: ControlStore, operation: UUID) -> UUID:
    instance = UUID(store.settings.instance_id)
    return quota_change_id(operation, instance, "storage", instance)


def publish_storage_quota(
    store: ControlStore, operation: UUID, *, deadline: float | None = None
) -> None:
    """Resume the exact owner's storage quota relay after a source commit."""
    store.accounting.publish(_storage_change_id(store, operation), deadline=deadline)


def publish_storage_quota_after_commit(
    store: ControlStore, connection: Connection, operation: UUID
) -> None:
    """Publish an existing owner's exact relay before the source acknowledges the retry."""
    store.accounting.publish_after_commit(connection, _storage_change_id(store, operation))


def require_storage_quota(
    store: ControlStore, connection: Connection, operation: UUID, *, required: bool = False
) -> None:
    """Require the signed terminal for the selected captured storage change."""
    store.accounting.require_change(
        connection, _storage_change_id(store, operation), required=required
    )


def _read(connection: Connection, kind: QuotaKind, subject: UUID) -> QuotaAccountingState:
    totals: RowMapping | None
    if kind == "storage":
        totals = (
            connection.execute(
                text("""
                    SELECT control_bytes-proof_replay_bytes-retention_metadata_bytes
                        AS control_bytes,payload_bytes
                    FROM control.storage_usage FOR UPDATE
                """)
            )
            .mappings()
            .one()
        )
    else:
        totals = (
            connection.execute(
                text("""
                SELECT control_bytes,payload_bytes FROM control.publication_usage
                WHERE principal_id=:principal FOR UPDATE
            """),
                {"principal": subject},
            )
            .mappings()
            .one_or_none()
        )
    return QuotaAccountingState(
        kind=kind,
        controlBytes=totals["control_bytes"] if totals else 0,
        payloadBytes=totals["payload_bytes"] if totals else 0,
    )


class QuotaCaptureTransaction:
    """Reserve quota changes in custody and persist the net effect before SQL commit.

    Custody allows one pending quota owner, and a SQL rollback doesn't close its
    reservation. So an ordinary change is checked at its first charge, but it is
    reserved in ``save``, after every check of the owning operation. An operation that
    is refused then leaves nothing in custody. Two changes are reserved at once:
    a mandatory one, and one in a savepoint, whose owner continues without it when
    custody is unavailable. Nothing commits before its reservation in any case.
    """

    def __init__(self, capture: AccountingCapture) -> None:
        """Bind this collector to one connection transaction and source."""
        self.capture = capture
        self.instance = UUID(capture.store.settings.instance_id)
        self._active: bool | None = None
        self._owner: QuotaOwner | None = None
        self._changes: dict[tuple[QuotaKind, UUID], PreparedAccounting] = {}
        self._savepoint: set[tuple[QuotaKind, UUID]] = set()
        self._publication: dict[UUID, None] = {}
        self._deadline: float | None = None
        self._has_fresh_charge = False
        self._gap = False
        self._release = False

    def begin_release(self) -> None:
        """Let a net release use the safety reserve while still requiring custody.

        Reclaim must run when storage is full. Unlike a mandatory stop it must
        fail, and never commit with a gap, when custody can't record it.
        """
        self._release = True

    def settle(self, connection: Connection, kind: QuotaKind, subject: UUID) -> None:
        """Join an interrupted reservation, to record that it released nothing."""
        self._reserve(connection, kind, subject, _read(connection, kind, subject), mandatory=False)

    def bind(self, owner: QuotaOwner) -> None:
        """Keep the first owning operation across nested charges in the same SQL transaction."""
        if self._owner is None and not self._changes:
            self._owner = owner

    def publish(self, key: UUID) -> None:
        """Publish a nested owner relay only if this transaction commits."""
        self._publication[key] = None

    def mark_gap(self) -> None:
        """Return pending proof after a mandatory SQL transaction commits."""
        self._gap = True

    def custody_deadline(self) -> float:
        """Bound combined reservation I/O while the owner holds its SQL lock."""
        if self._deadline is None:
            self._deadline = time.monotonic() + QUOTA_CUSTODY_SECONDS
        return self._deadline

    def storage_change_id(self) -> UUID | None:
        """Identify the exact storage charge reserved by this owning transaction."""
        if self._owner is None or ("storage", self.instance) not in self._changes:
            return None
        return quota_change_id(self._owner.operation, self.instance, "storage", self.instance)

    def prepare(
        self,
        connection: Connection,
        kind: QuotaKind,
        subject: UUID,
        control: int,
        payload: int,
        limits: tuple[int, int],
        *,
        safety: bool = False,
    ) -> None:
        """Bind the first count before applying any part of the net charge."""
        if not (control or payload):
            return
        if self._active is None:
            self._active = self.capture.active(connection)
        if not self._active:
            return
        owner = self._owner
        if owner is None:
            if not safety:
                raise ServiceFault("journal_capture_pending")
            # Keep the mandatory stop available and make the missing proof visible.
            # This marker can never reserve or complete independent evidence.
            self.capture.retain_gap(
                connection,
                "storage_usage" if kind == "storage" else "publication_usage",
                subject,
                uuid5(self.instance, f"mycelial:quota-gap:v1:{kind}:{subject}"),
            )
            return
        if not safety:
            self._has_fresh_charge = True
        previous = self._changes.get((kind, subject))
        if previous is not None:
            # A mandatory stop can proceed during a gap. Ordinary work within
            # that SQL transaction still requires authoritative accounting.
            if previous.intent is not None:
                if not safety and connection.in_nested_transaction():
                    self._changes[(kind, subject)] = self.capture.reserve(
                        connection, previous, self.custody_deadline()
                    )
                    self._savepoint.add((kind, subject))
                return
            if not safety and previous.receipt is None:
                raise ServiceFault("journal_capture_pending")
            if not safety and previous.mandatory:
                self.capture.require(connection, previous.plan.family, subject)
                self._changes[(kind, subject)] = replace(previous, mandatory=False)
            return
        if len(self._changes) >= 16:
            raise ServiceFault("journal_capacity_exceeded", 429)
        # Publisher and instance quota changes use the same owning order.
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        before = _read(connection, kind, subject)
        control_bytes, payload_bytes = limits
        if kind == "storage":
            staged_bytes = connection.execute(
                text("""
                    SELECT proof_replay_bytes+retention_metadata_bytes FROM control.storage_usage
                """)
            ).scalar_one()
            control_bytes -= staged_bytes
        if not (
            0 <= before.controlBytes + control <= control_bytes
            and 0 <= before.payloadBytes + payload <= payload_bytes
        ):
            raise ServiceFault("rate_limited", 429)
        self._reserve(
            connection,
            kind,
            subject,
            before,
            mandatory=safety,
            defer=not safety and not connection.in_nested_transaction(),
        )

    def _reserve(
        self,
        connection: Connection,
        kind: QuotaKind,
        subject: UUID,
        before: QuotaAccountingState,
        *,
        mandatory: bool,
        defer: bool = False,
    ) -> None:
        owner = self._owner
        if owner is None:
            raise ServiceFault("journal_capture_pending")
        prepared = self.capture.prepare(
            connection,
            "storage_adjustment" if kind == "storage" else "publisher_adjustment",
            subject,
            quota_change_id(owner.operation, self.instance, kind, subject),
            before,
            mandatory=mandatory,
            request_sha256=owner.request_digest,
            owner_operation=owner.operation,
            release=self._release,
            defer=defer,
        )
        if prepared is not None:
            self._changes[(kind, subject)] = prepared
            if prepared.receipt is not None and connection.in_nested_transaction():
                self._savepoint.add((kind, subject))

    def save(self, connection: Connection) -> tuple[list[UUID], bool]:
        """Write each immutable net effect, then return its publication obligations."""
        from mycelial.services.recovery_accounting_changes import RELAY_BYTES
        from mycelial.services.store import charge

        changed = [
            ((kind, subject), prepared)
            for (kind, subject), prepared in self._changes.items()
            if prepared.receipt is not None
            or prepared.intent is not None
            or _read(connection, kind, subject) != prepared.plan.before
        ]
        # The one storage record accounts for both payload/record charges and
        # the cost of retaining the batch's accounting relays. A deferred change
        # gets its receipt below, or the transaction is refused.
        prepaid = len([item for _, item in changed if item.receipt or item.intent]) * RELAY_BYTES
        storage_key: tuple[QuotaKind, UUID] = ("storage", self.instance)
        storage = self._changes.get(storage_key)
        if prepaid and storage is None:
            self.prepare(
                connection,
                "storage",
                self.instance,
                prepaid + RELAY_BYTES,
                0,
                (128 * 1048576 if not self._has_fresh_charge else 124 * 1048576, 256 * 1048576),
                safety=not self._has_fresh_charge,
            )
            storage = self._changes.get(storage_key)
        if prepaid and storage is not None and not any(key == storage_key for key, _ in changed):
            changed.append((storage_key, storage))
            if storage.receipt is not None or storage.intent is not None:
                prepaid += RELAY_BYTES
        lost_capacity = False
        if prepaid:
            try:
                charge(
                    connection,
                    prepaid,
                    0,
                    safety=self._release or not self._has_fresh_charge,
                    admission=False,
                    capture=False,
                )
            except ServiceFault:
                if self._release or self._has_fresh_charge:
                    raise
                lost_capacity = True
        # Reserve last: only the relay rows and the SQL commit can still fail.
        deadline = time.monotonic() + QUOTA_CUSTODY_SECONDS
        # A savepoint that was rolled back released the storage lock with it. Another
        # change could then close its reservation, so check it again under the lock.
        changed = [
            (
                key,
                self.capture.confirm(prepared, deadline)
                if key in self._savepoint and prepared.receipt is not None
                else prepared,
            )
            for key, prepared in changed
        ]
        changed = [
            (
                key,
                prepared
                if prepared.intent is None
                else self.capture.reserve(connection, prepared, deadline),
            )
            for key, prepared in changed
        ]
        keys = []
        gap = False
        for (kind, subject), prepared in changed:
            before = prepared.plan.before
            if not isinstance(before, QuotaAccountingState):
                raise ServiceFault("journal_invalid_request", 400)
            if lost_capacity:
                prepared = replace(prepared, receipt=None, profile=None)
            current = _read(connection, kind, subject)
            control_delta = current.controlBytes - before.controlBytes
            payload_delta = current.payloadBytes - before.payloadBytes
            final = QuotaAccountingState(
                kind=kind,
                controlBytes=current.controlBytes,
                payloadBytes=current.payloadBytes,
                controlCharged=max(control_delta, 0),
                controlReleased=max(-control_delta, 0),
                payloadCharged=max(payload_delta, 0),
                payloadReleased=max(-payload_delta, 0),
            )
            self.capture.save(connection, prepared, final, prepaid=True)
            if prepared.receipt is None:
                gap = True
            else:
                keys.append(UUID(prepared.plan.changeId))
        return list(dict.fromkeys([*keys, *self._publication])), gap or self._gap
