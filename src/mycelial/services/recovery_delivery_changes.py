"""Bind typed delivery changes to independent intent and terminal custody (ticket 48).

This is the shared foundation (WP0) used by the receive, coordinator, event
ingest and requester packages of the ticket 48 delivery matrix. It mirrors
``ChildCapture`` and ``SessionCapture``:

1. ``prepare`` reserves an independently durable, signed intent under the
   caller's owner lock before the owning SQL mutation runs.
2. ``save`` commits an immutable relay row in the same owning transaction, or,
   for a mandatory restriction (a requester stop, an expired event) whose
   custody is unavailable, a sticky gap row.
3. ``publish`` (after commit) obtains the signed terminal and records it,
   before acknowledgement or dependent fresh use.
4. ``require_published``/``require``/``require_change`` deny dependent fresh
   use until the terminal proof exists and authenticates.

Delivery records are signed with the existing ``recovery_journal_profile``
and pinned by their own enrollment (decision 2): owner events reach agents
that have no work profile. Capture stays active once the profile is
configured, the enrollment exists or a delivery gap exists, so removing the
setting cannot silently re-open fresh authority. Records are producer
evidence only: they never grant ``delivery`` scope coverage, and restored work
stays quarantined.

Security constraints: records hold only the closed typed facts of
``recovery_delivery_change_types``. No message or event body, payload
reference, status path, credential, DPoP proof or free-text reason is read
into a record; publisher-chosen strings are kept as SHA-256 digests only.
**A missing receipt never proves non-delivery**: nothing here marks an intent
``recorded``, refunds a queue slot or treats a gap as "not delivered".
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_delivery_change_types import (
    DELIVERY_OPERATIONS,
    STOP_KINDS,
    ClaimFacts,
    DeliveryChangePlan,
    DeliveryFamily,
    DeliveryOperation,
    DeliveryState,
    InboxReceiptState,
    OutboxIntentState,
    QueueDelta,
    QueueFacts,
    SendReceiptFacts,
    delivery_change_key,
    delivery_subject,
    mandatory_rule,
    publisher_digest,
    state_row_id,
)
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    DeliveryChangeCapsule,
    DeliveryChangeIntent,
    JournalClient,
    TransactionState,
    authority_completion_hash,
    canonical,
    delivery_change_binding,
    delivery_change_entities,
    delivery_change_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import (
    QUOTA_CAPTURE,
    bind_quota_owner,
    quota_change_id,
)
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

RELAY_BYTES = 32_768
# Relays are immutable and retained, so a cap on every row would become a
# lifetime cap on the agent's deliveries. Only unpublished relays are bounded
# globally for ordinary work: the publication poll drains them once custody
# returns. Gaps never count here: they are sticky until ticket 49, so counting
# them would turn one custody outage into permanent denial of ordinary work.
MAX_PENDING_RELAYS = 4096
# Gaps have their own global bound (decision 5). It only refuses a
# peer-originated gap on a row that was never written (a V3 stop with no inbox
# row and no existing request or task). A mandatory change of an existing row
# always commits and records its gap, even past this bound.
MAX_GAPS = 4096
# Per-principal budget for such unknown-row gaps: one peer cannot consume more
# than 1/64 of ``MAX_GAPS`` during one outage. The refusal is retryable (429).
MAX_PRINCIPAL_GAPS = 64
MAX_PUBLICATION_BATCH = 16
# ``publish_due`` pages past relays that keep failing, by ordinal, so a stuck
# prefix never blocks later relays. At most this many pages run per call.
MAX_PUBLICATION_PAGES = 16
# Decision 13: X1 adoption runs in pages of at most 16 rows per transaction and
# at most 16 pages per poll, ordered by owning row, so lock holds stay short.
MAX_ADOPTION_BATCH = 16
MAX_ADOPTION_PAGES = 16
# The admitted receipts (V1, V2) whose relay charges the sending peer (ticket 62).
PEER_OPERATIONS = frozenset({"receipt_recorded", "message_received"})
CUSTODY_SECONDS = 0.75
PUBLICATION_SECONDS = 5.0
_NIL = "00000000-0000-0000-0000-000000000000"
# The families swept by X1 adoption; each gets an equal share of the pages.
_ADOPTION_FAMILIES: tuple[DeliveryFamily, ...] = ("inbox", "outbox")
_QUEUE_COLUMNS = {"inbox": "inbox", "outbox": "outbox"}


@dataclass(frozen=True)
class _Profile:
    """The authenticated producer profile and its pinned canonical digest."""

    path: Path
    value: ClientProfile
    digest: str

    def transaction(self, plan: DeliveryChangePlan) -> str:
        """Return the stable custody transaction of one change under this producer."""
        return self.transaction_of(plan.changeId)

    def transaction_of(self, change_id: UUID | str) -> str:
        """Return the custody transaction of a change known only by its key."""
        value = self.value
        return delivery_change_transaction_id(
            value.authorityRef,
            value.streamId,
            value.identity_epoch,
            value.serviceId,
            value.keyId,
            str(change_id),
        )


@dataclass(frozen=True)
class PreparedDelivery:
    """Keep the authenticated intent or the explicitly unresolved mandatory change.

    ``row_id`` is the SQL owning-row key (``receipt_id`` or ``intent_id``).
    ``receipt is None`` means a mandatory change whose custody was unavailable:
    ``save`` then records a sticky gap instead of a relay.
    """

    plan: DeliveryChangePlan
    profile: _Profile | None
    receipt: AppendReceipt | None
    mandatory: bool
    row_id: UUID

    @property
    def key(self) -> UUID:
        """Return the stable change identity to publish after the owning commit."""
        return UUID(self.plan.changeId)


@dataclass(frozen=True)
class DeliveryRelay:
    """One authenticated relay row: its capsule, intent and optional terminal receipt."""

    capsule: DeliveryChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


@dataclass(frozen=True)
class DeliveryHead:
    """The latest published change of one row: the ``before`` and ``parentHash`` to extend.

    ``state`` is the recorded result of that change and ``record_hash`` its
    committed terminal record hash. A dependent change passes them as
    ``before`` and ``parent_hash`` to ``prepare``.
    """

    state: DeliveryState
    record_hash: str


def observe_queue(
    connection: Connection,
    principal: UUID,
    queue: Literal["inbox", "outbox"],
    delta: QueueDelta,
) -> QueueFacts:
    """Build the queue facts of one change after it moved the delivery counters.

    Call this inside the owning transaction, under the storage lock, after the
    change's own ``reserve_queue`` or release ran (or after none, for a delta
    of ``0``). ``delta`` is the change's own signed effect; it must equal the
    operation's frozen delta, which ``save`` checks. The aggregate and
    per-principal counters are observed, never chained (decision 8). A
    principal without a ``delivery_publishers`` row (a safety receipt that
    reserved nothing) is observed as ``0``.
    """
    column = _QUEUE_COLUMNS[queue]
    total = connection.execute(
        text(f"SELECT {column} FROM control.delivery_usage WHERE singleton")  # noqa: S608
    ).scalar_one()
    publisher = connection.execute(
        text(
            f"SELECT {column} FROM control.delivery_publishers "  # noqa: S608
            "WHERE principal_id=:principal"
        ),
        {"principal": principal},
    ).scalar_one_or_none()
    try:
        return QueueFacts(
            queue=queue,
            delta=delta,
            totalAfter=int(total),
            publisherAfter=int(publisher or 0),
        )
    except ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def storage_quota_change(store: ControlStore, owner: UUID) -> str:
    """Return the ticket 44 storage quota change ID of an owning operation.

    Capsules name it as ``quotaChangeId`` when their transaction charged
    storage under ``owner`` (``receipt_id`` for V1-V3, ``uuid5(receipt,
    "process-inbox")`` for P1, ``uuid5(intent, "outbox-enqueue")`` for D1 and
    ``uuid5(receipt, "goal-event-ingest")`` for P2).
    """
    instance = UUID(store.settings.instance_id)
    return str(quota_change_id(owner, instance, "storage", instance))


def bind_delivery_quota(connection: Connection, prepared: PreparedDelivery | None) -> None:
    """Bind the reserved delivery intent as the quota owner of its transaction.

    Every relay charges storage, which needs a quota owner while accounting
    capture is active. Binding is first-wins per transaction, so an owner
    bound earlier (the ticket 44 Q1 owners above) is kept. An unresolved
    mandatory change charges nothing and binds nothing.
    """
    if prepared is None or prepared.receipt is None:
        return
    receipt = prepared.receipt
    bind_quota_owner(connection, UUID(receipt.transactionId), receipt.bindingSha256)


def name_storage_change(
    connection: Connection, plan: DeliveryChangePlan, after: DeliveryState
) -> DeliveryState:
    """Name the ticket 44 storage change this transaction commits (decision 40).

    Called by ``save`` after the relay's own storage charge, so the change
    exists whenever accounting capture is enrolled: every delivery
    transaction that writes a relay commits one storage change, owned by the
    first quota owner bound in the transaction (a ticket 44 Q1 owner, or the
    delivery intent through ``bind_delivery_quota``). A state built before
    that charge (D2, D3, or P1 and P3 with no earlier charge) gets the
    change filled in. A state that already names a change must name this
    one, otherwise the record would point at a change its transaction does
    not commit, and it is refused. ``None`` from the transaction means
    accounting capture is inactive or no owner could be bound (a mandatory
    change during an accounting gap), and the state is kept unchanged.
    """
    quota = connection.info.get(QUOTA_CAPTURE)
    change = quota.storage_change_id() if quota is not None else None
    if change is None:
        return after
    if after.quotaChangeId == str(change):
        return after
    if after.quotaChangeId is not None:
        raise ServiceFault("journal_invalid_request", 400)
    try:
        named = type(after).model_validate(after.model_dump() | {"quotaChangeId": str(change)})
        plan.validate_completion(named)
    except ValidationError, ValueError:
        raise ServiceFault("journal_invalid_request", 400) from None
    return named


def _clock(value: datetime | None) -> str | None:
    """Render a database instant as an explicit UTC clock, or ``None`` if unknown.

    Queries select infinite instants as ``NULL`` (``_finite``), so only real
    clocks reach this point.
    """
    if value is None:
        return None
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _finite(column: str) -> str:
    """Select a timestamptz column as ``NULL`` when it is infinite (fixed names only)."""
    return f"CASE WHEN isfinite({column}) THEN {column} END"


_RELAY_COLUMNS = (
    "change_id,family,subject,row_id,profile_sha256,capsule,intent_receipt,terminal_receipt"
)


class DeliveryCapture:
    """Capture owning delivery SQL without conferring live or restored authority."""

    def __init__(self, store: ControlStore) -> None:
        """Use the source role and recovery journal profile of the installed service."""
        self.store = store
        # X1 adoption cursors per family (decision 41), in memory only.
        self._adoption_lock = threading.Lock()
        self._adoption_cursors: dict[DeliveryFamily, str] = dict.fromkeys(_ADOPTION_FAMILIES, _NIL)

    # -- Activation and enrollment ------------------------------------------------

    def active(self, connection: Connection) -> bool:
        """Keep a previously enrolled or degraded agent fail-closed after restart.

        This never reads the profile itself, so a removed or unreadable profile
        still leaves capture active: ordinary changes then fail closed and
        mandatory restrictions commit with a gap.
        """
        settings = self.store.settings
        if settings.kind != "agent":
            return False
        if settings.recovery_journal_profile is not None:
            return True
        return bool(
            connection.execute(
                text("""
            SELECT EXISTS(SELECT FROM control.recovery_delivery_enrollment)
                OR EXISTS(SELECT FROM control.recovery_delivery_gaps)
        """)
            ).scalar_one()
        )

    def enroll(self) -> None:
        """Pin the configured producer before an installed agent accepts deliveries.

        Enrollment runs in its own transaction so no quota owner binds inside
        an owner's transaction.
        """
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self._profile(connection, enroll=True)

    def _profile(self, connection: Connection, *, enroll: bool = False) -> _Profile:
        """Authenticate the producer profile against this agent and its pinned enrollment.

        The custodian must run under a different UID than this source, so a
        compromised source cannot rewrite its own independent evidence. The
        enrollment pins the profile digest, database role and source UID; any
        later difference denies (``journal_identity_mismatch``).
        """
        settings = self.store.settings
        configured = settings.recovery_journal_profile
        if configured is None:
            raise ServiceFault("journal_profile_required")
        path = Path(configured)
        try:
            profile = ClientProfile.model_validate(protected_json(path, 65_536))
        except OSError, TypeError, ValueError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        actual = connection.execute(
            text("""
            SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user
            FROM control.instance WHERE singleton
        """)
        ).one()
        if (
            tuple(actual[:4])
            != (settings.kind, settings.instance_id, settings.owner_id, settings.network_id)
            or (profile.authorityRef.kind, profile.authorityRef.id) != tuple(actual[:2])
            or profile.authorityRef.kind != "agent"
            or profile.custodianUid == os.getuid()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        digest = hashlib.sha256(canonical(profile)).hexdigest()
        pin = (digest, actual[4], os.getuid())
        if enroll:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_delivery_enrollment
                        (profile_sha256,database_role,source_uid)
                    VALUES (:digest,:role,:uid) ON CONFLICT DO NOTHING
                """),
                {"digest": digest, "role": actual[4], "uid": os.getuid()},
            )
        recorded = connection.execute(
            text("""
            SELECT profile_sha256,database_role,source_uid
            FROM control.recovery_delivery_enrollment WHERE singleton
        """)
        ).one_or_none()
        if recorded is not None and tuple(recorded) != pin:
            raise ServiceFault("journal_identity_mismatch", 403)
        return _Profile(path, profile, digest)

    # -- Row scope and guards -----------------------------------------------------

    @staticmethod
    def _scope(family: DeliveryFamily, row_id: UUID | str) -> dict[str, Any]:
        """Name one owning row by family and journal subject; refuse a malformed key."""
        try:
            subject = delivery_subject(family, row_id)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        return {"family": family, "subject": subject}

    def pending(self, connection: Connection, family: DeliveryFamily, row_id: UUID) -> bool:
        """Check whether an owning row has a sticky gap or an unpublished relay."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_delivery_gaps
                    WHERE family=:family AND subject=:subject)
                OR EXISTS(SELECT FROM control.recovery_delivery_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL)
            """),
                self._scope(family, row_id),
            ).scalar_one()
        )

    def _latest_row(self, connection: Connection, family: DeliveryFamily, row_id: UUID) -> Any:
        """Return the newest relay row of one owning row, unauthenticated (callers validate)."""
        return (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_delivery_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),  # noqa: S608 -- fixed module column list only.
                self._scope(family, row_id),
            )
            .mappings()
            .one_or_none()
        )

    def require(self, connection: Connection, family: DeliveryFamily, row_id: UUID) -> None:
        """Deny while a row has a gap or a pending relay; authenticate its latest relay.

        A row without any relay passes this check. Dependent fresh use of an
        existing inbox or outbox row needs ``require_published`` instead, which
        also refuses an unadopted legacy row.
        """
        if not self.active(connection):
            return
        if self.pending(connection, family, row_id):
            raise ServiceFault("journal_capture_pending")
        # Authenticate the profile first: an active capture without a valid
        # profile denies even a row that has no relay yet.
        profile = self._profile(connection)
        latest = self._latest_row(connection, family, row_id)
        if latest is not None:
            self._validate_relay(latest, profile)

    def require_published(
        self,
        connection: Connection,
        family: DeliveryFamily,
        row_id: UUID,
        *,
        missed: UUID | None = None,
    ) -> DeliveryHead | None:
        """Require the published delivery terminal of an existing row before dependent use.

        This is the V4, V5, P1, P2 and D2 guard (and X1's: an unadopted legacy
        row has no relay and is refused). It denies with
        ``journal_capture_pending`` unless the row's latest relay exists,
        authenticates and carries its signed terminal, and no relay of the row
        is pending. A sticky gap denies, except the V3 gap that a later
        published ``stop_received`` names as ``afterGapChangeId`` (decision 6),
        and the gap of the ``missed`` change that the caller now records itself.
        Returns the head to extend, or ``None`` when capture is inactive.

        A closed row whose relays were reclaimed (ticket 62) passes with its
        signed tombstone and also returns ``None``: nothing can extend it. A
        caller that will extend the row must use ``head``, which refuses it.
        """
        if not self.active(connection):
            return None
        scope = self._scope(family, row_id)
        status = connection.execute(
            text("""
                SELECT (SELECT first_change_id FROM control.recovery_delivery_gaps
                        WHERE family=:family AND subject=:subject),
                    EXISTS(SELECT FROM control.recovery_delivery_changes
                        WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL)
            """),
            scope,
        ).one()
        gap, unpublished = status[0], bool(status[1])
        if unpublished:
            raise ServiceFault("journal_capture_pending")
        profile = self._profile(connection)
        latest = self._latest_row(connection, family, row_id)
        if latest is None:
            if gap is None and self.closed(connection, family, row_id):
                return None
            raise ServiceFault("journal_capture_pending")
        relay = self._validate_relay(latest, profile)
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        if gap not in {None, missed} and relay.capsule.plan.afterGapChangeId != str(gap):
            raise ServiceFault("journal_capture_pending")
        return DeliveryHead(relay.capsule.after, relay.terminal.recordHash)

    def head(
        self,
        connection: Connection,
        family: DeliveryFamily,
        row_id: UUID,
        *,
        missed: UUID | None = None,
    ) -> DeliveryHead | None:
        """Return the latest published change of a row to extend (``before``, ``parent_hash``).

        Same denials as ``require_published``; ``None`` only when capture is
        inactive. A closed, reclaimed row is a conflict, so a caller can never
        mistake it for inactive capture and change it without a record.
        """
        head = self.require_published(connection, family, row_id, missed=missed)
        if head is None and self.active(connection):
            raise ServiceFault("journal_conflict", 409)
        return head

    def closed(self, connection: Connection, family: DeliveryFamily, row_id: UUID) -> bool:
        """Report whether a row ended with an authenticated tombstone (ticket 62).

        Every reader that treats "no relay" as "never captured" must ask this
        first. A tombstone that does not authenticate denies.
        """
        profile = self._profile(connection)
        return (
            retained_head(
                connection,
                "delivery_change",
                self._scope(family, row_id)["subject"],
                profile.value,
                profile.transaction_of,
            )
            is not None
        )

    def latest_state(
        self, connection: Connection, family: DeliveryFamily, row_id: UUID
    ) -> DeliveryState | None:
        """Return the latest published delivery state of a row after requiring its proof."""
        head = self.head(connection, family, row_id)
        return None if head is None else head.state

    # -- Reservation --------------------------------------------------------------

    def prepare(
        self,
        connection: Connection,
        operation: DeliveryOperation,
        row_id: UUID,
        key: UUID,
        before: DeliveryState | None,
        *,
        family: DeliveryFamily | None = None,
        parent_hash: str | None = None,
        after_gap: UUID | None = None,
        proposal: DeliveryState | None = None,
        deadline: float | None = None,
    ) -> PreparedDelivery | None:
        """Reserve under the caller's owner lock with a short custody deadline.

        ``row_id`` is the SQL owning-row key (``receipt_id`` or ``intent_id``).
        ``family`` is needed only for X1 adoption, which may name either.
        Mandatory operations (``stop_received``, ``event_expired``) are
        prepared as mandatory by their frozen rule; callers never choose the
        flag. For a mandatory change a custody or database failure returns an
        unresolved preparation so the restriction still commits with a gap;
        its reads and reservation run in a savepoint so the owner can still
        commit. An ordinary change is refused when custody is unavailable,
        when its row has a pending change or gap, when ``before`` and
        ``parent_hash`` are not the row's published head, or at
        ``MAX_PENDING_RELAYS``; the legacy state stays unchanged. ``None``
        means capture is inactive and the owner keeps legacy behaviour.

        ``after_gap`` names a V3 gap's first change key: the ordinary stop
        receipt recorded on redelivery of a gapped stop with no inbox row
        (decision 6). Use ``stop_after_gap_key`` as its key.
        """
        if not self.active(connection):
            return None
        families = DELIVERY_OPERATIONS[operation][0]
        if family is None:
            if len(families) != 1:
                raise ServiceFault("journal_invalid_request", 400)
            family = families[0]
        mandatory = mandatory_rule(operation) == "always" and after_gap is None
        custody_deadline = time.monotonic() + CUSTODY_SECONDS
        if deadline is not None:
            custody_deadline = min(custody_deadline, deadline)
        scope = self._scope(family, row_id)
        try:
            plan = DeliveryChangePlan(
                operation=operation,
                changeId=str(key),
                family=family,
                subjectId=str(scope["subject"]),
                mandatory=mandatory,
                parentHash=parent_hash,
                afterGapChangeId=None if after_gap is None else str(after_gap),
                before=before,
                proposal=proposal,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            with connection.begin_nested() if mandatory else nullcontext():
                return self._reserve(connection, plan, UUID(str(row_id)), custody_deadline)
        except ServiceFault, OSError, SQLAlchemyError:
            if not mandatory:
                raise
            return PreparedDelivery(plan, None, None, True, UUID(str(row_id)))

    def _reserve(
        self,
        connection: Connection,
        plan: DeliveryChangePlan,
        row_id: UUID,
        custody_deadline: float,
    ) -> PreparedDelivery:
        """Check the row and reserve the intent; every failure propagates to ``prepare``."""
        if time.monotonic() >= custody_deadline:
            raise ServiceFault("journal_unavailable")
        if not plan.mandatory:
            if plan.afterGapChangeId is not None:
                self._require_gap_only(connection, plan, row_id)
            elif plan.parentHash is not None:
                head = self.head(connection, plan.family, row_id)
                if head is None or (head.state, head.record_hash) != (
                    plan.before,
                    plan.parentHash,
                ):
                    raise ServiceFault("journal_conflict", 409)
            else:
                self.require(connection, plan.family, row_id)
                if self.closed(connection, plan.family, row_id):
                    raise ServiceFault("journal_conflict", 409)
            # Only ordinary work is refused at capacity. A mandatory change
            # skips this check so a capacity refusal can never mint a gap.
            if self._pending_count(connection) >= MAX_PENDING_RELAYS:
                raise ServiceFault("journal_capacity_exceeded", 429)
        profile = self._profile(connection, enroll=True)
        intent = DeliveryChangeIntent(
            transactionId=profile.transaction(plan),
            bindingSha256=delivery_change_binding(plan),
            scopes=plan.scopes,
            entities=delivery_change_entities(plan),
            plan=plan,
        )
        with JournalClient(profile.path, deadline=custody_deadline) as client:
            if plan.proposal is not None:
                original = self._original_proposal(client, intent)
                if original is not None:
                    return PreparedDelivery(
                        original[0], profile, original[1], plan.mandatory, row_id
                    )
            receipt = client.reserve_delivery_change(intent)
        return PreparedDelivery(plan, profile, receipt, plan.mandatory, row_id)

    def _require_gap_only(
        self, connection: Connection, plan: DeliveryChangePlan, row_id: UUID
    ) -> None:
        """Allow the after-gap stop only on a gapped row that has no relay at all."""
        found = connection.execute(
            text("""
                SELECT (SELECT first_change_id::text FROM control.recovery_delivery_gaps
                        WHERE family=:family AND subject=:subject),
                    EXISTS(SELECT FROM control.recovery_delivery_changes
                        WHERE family=:family AND subject=:subject)
            """),
            self._scope(plan.family, row_id),
        ).one()
        if found[0] != plan.afterGapChangeId or found[1]:
            raise ServiceFault("journal_capture_pending")
        self._profile(connection)

    @staticmethod
    def _pending_count(connection: Connection) -> int:
        """Count unpublished relays only; published relays and gaps never count."""
        return int(
            connection.execute(
                text("""
                SELECT count(*) FROM control.recovery_delivery_changes
                WHERE terminal_receipt IS NULL
            """)
            ).scalar_one()
        )

    @staticmethod
    def _original_proposal(
        client: JournalClient, intent: DeliveryChangeIntent
    ) -> tuple[DeliveryChangePlan, AppendReceipt] | None:
        """Recover the first proposal after an interrupted pre-SQL transition."""
        try:
            retained = client.read_transaction(intent.transactionId)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return None
            raise
        if (
            not isinstance(retained, TransactionState)
            or retained.deliveryPlan is None
            or retained.deliveryPlan.proposal is None
            or retained.deliveryPlan.model_dump(exclude={"proposal"})
            != intent.plan.model_dump(exclude={"proposal"})
            or retained.terminalReceipt is not None
        ):
            raise ServiceFault("journal_conflict", 409)
        return retained.deliveryPlan, retained.intentReceipt

    # -- Gaps and relays ----------------------------------------------------------

    @staticmethod
    def admit_principal_gap(connection: Connection, principal: UUID) -> None:
        """Refuse a peer-originated gap on a never-written row over its bounds.

        Call this only for a mandatory change whose row does not exist (a V3
        stop with no inbox row and no existing request or task), inside the
        owning transaction and before the owning mutation, so the refusal
        rolls back everything. The refusal is the retryable
        ``journal_capacity_exceeded`` (429); it never records a gap itself.
        Callers hold the principal's publisher row lock, so concurrent stops
        of one principal serialize before the count.
        """
        counts = connection.execute(
            text("""
                SELECT count(*) FILTER (WHERE principal_id=:principal), count(*)
                FROM control.recovery_delivery_gaps
            """),
            {"principal": principal},
        ).one()
        if int(counts[0]) >= MAX_PRINCIPAL_GAPS or int(counts[1]) >= MAX_GAPS:
            raise ServiceFault("journal_capacity_exceeded", 429)

    def retain_gap(
        self,
        connection: Connection,
        family: DeliveryFamily,
        row_id: UUID,
        key: UUID,
        *,
        principal: UUID | None = None,
    ) -> None:
        """Keep an unresolved mandatory change visible after the source commits.

        ``principal`` names the peer whose change created a gap on a row that
        was never written. Such a gap is admitted only within
        ``MAX_PRINCIPAL_GAPS`` and ``MAX_GAPS``; over either bound this raises
        before inserting, so the owning transaction rolls back. Gaps on
        existing rows pass ``None`` and always commit. The gap is sticky
        until ticket 49: its table refuses update, delete and truncate.

        Owners also call this directly, without ``prepare``, for a mandatory
        change whose row has no published head to name as its parent (an
        unadopted, pending or gapped row; decision 24). ``key`` is then the
        change's frozen key from ``delivery_change_key``.
        """
        scope = self._scope(family, row_id) | {"row": UUID(str(row_id)), "change": key}
        if principal is not None:
            self.admit_principal_gap(connection, principal)
        connection.execute(
            text("""
                INSERT INTO control.recovery_delivery_gaps
                    (family,subject,row_id,first_change_id,principal_id)
                VALUES(:family,:subject,:row,:change,:principal) ON CONFLICT DO NOTHING
            """),
            scope | {"principal": principal},
        )

    def save(
        self,
        connection: Connection,
        prepared: PreparedDelivery | None,
        after: DeliveryState,
        *,
        gap_principal: UUID | None = None,
    ) -> None:
        """Commit an immutable relay or durable gap within the owning transaction.

        ``after`` must be the exact typed state the owning SQL committed,
        including its ``observe_queue`` facts. Its ``quotaChangeId`` is set
        here to the ticket 44 storage change that the relay's own charge
        joins when accounting capture is enrolled (``name_storage_change``,
        decision 40). ``gap_principal`` is passed only
        for a peer-originated change on a row that was never written; see
        ``retain_gap``.
        """
        if prepared is None:
            return
        plan, profile, receipt = prepared.plan, prepared.profile, prepared.receipt
        try:
            # Validate even an unresolved mandatory result so a gap cannot hide
            # a non-restricting, regressing or refunding change.
            plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        if UUID(state_row_id(after)) != prepared.row_id:
            raise ServiceFault("journal_invalid_request", 400)
        if profile is None or receipt is None:
            self.retain_gap(
                connection, plan.family, prepared.row_id, prepared.key, principal=gap_principal
            )
            return
        try:
            capsule = DeliveryChangeCapsule(intentHash=receipt.recordHash, plan=plan, after=after)
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        # The relay's storage charge always has a quota owner. A mandatory
        # change keeps ``safety``: its quota gap never blocks the restriction.
        bind_delivery_quota(connection, prepared)
        try:
            with connection.begin_nested() if prepared.mandatory else nullcontext():
                from mycelial.services.store import charge_relay

                charge_relay(
                    connection,
                    "delivery_change",
                    prepared.key,
                    RELAY_BYTES,
                    publisher=self._peer(connection, prepared, after),
                    safety=prepared.mandatory,
                )
                # Decision 40: the capsule names the storage change that this
                # relay charge joined, so it is built after the charge.
                named = name_storage_change(connection, plan, after)
                if named is not after:
                    try:
                        capsule = DeliveryChangeCapsule(
                            intentHash=receipt.recordHash, plan=plan, after=named
                        )
                    except ValidationError:
                        raise ServiceFault("journal_invalid_request", 400) from None
                connection.execute(
                    text("""
                        INSERT INTO control.recovery_delivery_changes
                            (change_id,family,subject,row_id,profile_sha256,mutation_xid,
                             capsule,intent_receipt)
                        VALUES(:change,:family,:subject,:row,:digest,pg_current_xact_id()::text,
                            CAST(:capsule AS jsonb),CAST(:intent AS jsonb))
                    """),
                    self._scope(plan.family, prepared.row_id)
                    | {
                        "change": prepared.key,
                        "row": prepared.row_id,
                        "digest": profile.digest,
                        "capsule": capsule.model_dump_json(),
                        "intent": receipt.model_dump_json(),
                    },
                )
        except ServiceFault, SQLAlchemyError:
            if not prepared.mandatory:
                raise
            self.retain_gap(
                connection, plan.family, prepared.row_id, prepared.key, principal=gap_principal
            )

    @staticmethod
    def _peer(
        connection: Connection, prepared: PreparedDelivery, after: DeliveryState
    ) -> UUID | None:
        """Name the peer agent whose request caused this relay, or ``None``.

        Only an admitted receipt (V1, V2) charges its sender. The later
        processing (P1, P2) is this agent's own work: if it charged the peer, a
        peer at its limit could never have its events processed, so the relays
        that fill its limit could never be reclaimed.
        """
        if prepared.mandatory or prepared.plan.operation not in PEER_OPERATIONS:
            return None
        found = connection.execute(
            text(
                "SELECT principal_id FROM control.principals "
                "WHERE principal_id=:principal AND kind='agent'"
            ),
            {"principal": UUID(after.principalId)},
        ).scalar_one_or_none()
        return None if found is None else UUID(str(found))

    @staticmethod
    def _validate_relay(row: Any, profile: _Profile) -> DeliveryRelay:
        """Authenticate a relay row's receipts, profile, identity and binding, or deny.

        It refuses (``journal_capture_pending``) a row whose capsule or
        receipts don't parse, whose receipts aren't signed by the profile's
        custodian, whose profile, change, family, subject or owning row differ
        from the capsule, whose intent isn't this plan's binding, or whose
        terminal isn't the commit of that exact intent and capsule.
        """
        try:
            capsule = DeliveryChangeCapsule.model_validate(row["capsule"])
            intent = AppendReceipt.model_validate(row["intent_receipt"])
            terminal = (
                None
                if row["terminal_receipt"] is None
                else AppendReceipt.model_validate(row["terminal_receipt"])
            )
        except ValidationError:
            raise ServiceFault("journal_capture_pending") from None
        verify_append_receipt(profile.value, intent)
        if (
            row["profile_sha256"] != profile.digest
            or str(row["change_id"]) != capsule.plan.changeId
            or row["family"] != capsule.plan.family
            or str(row["subject"]) != capsule.plan.subjectId
            or str(row["row_id"]) != state_row_id(capsule.after)
            or intent.phase != "intent"
            or intent.transactionId != profile.transaction(capsule.plan)
            or intent.recordHash != capsule.intentHash
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ServiceFault("journal_capture_pending")
        if terminal is not None:
            verify_append_receipt(profile.value, terminal)
            if (
                terminal.phase != "commit"
                or terminal.transactionId != intent.transactionId
                or terminal.bindingSha256 != intent.bindingSha256
                or terminal.completionSha256 != authority_completion_hash(capsule)
                or terminal.sequence <= intent.sequence
            ):
                raise ServiceFault("journal_capture_pending")
        return DeliveryRelay(capsule, intent, terminal)

    def _load(self, connection: Connection, key: UUID) -> tuple[_Profile, DeliveryRelay] | None:
        """Return the authenticated relay of one change key, or ``None`` if none committed."""
        row = (
            connection.execute(
                text(f"""
                SELECT {_RELAY_COLUMNS}
                FROM control.recovery_delivery_changes WHERE change_id=:change
            """),  # noqa: S608 -- fixed module column list only.
                {"change": key},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        profile = self._profile(connection)
        return profile, self._validate_relay(row, profile)

    def _load_exact(
        self, connection: Connection, key: UUID
    ) -> tuple[_Profile, DeliveryRelay] | None:
        """Like ``_load``, but deny a key that committed as a gap instead of a relay."""
        result = self._load(connection, key)
        if (
            result is None
            and connection.execute(
                text("SELECT 1 FROM control.recovery_delivery_gaps WHERE first_change_id=:key"),
                {"key": key},
            ).scalar_one_or_none()
            is not None
        ):
            raise ServiceFault("journal_capture_pending")
        return result

    def relay(self, connection: Connection, key: UUID) -> DeliveryRelay | None:
        """Return the authenticated relay of one change key, without custody I/O.

        ``None`` means no relay with this key was committed here (or capture is
        inactive). A gapped key denies with ``journal_capture_pending``, and a
        relay that does not authenticate denies; a pending relay is returned
        with ``terminal=None`` so the caller can publish it first.
        """
        if not self.active(connection):
            return None
        result = self._load_exact(connection, key)
        return None if result is None else result[1]

    def require_change(self, connection: Connection, key: UUID, *, required: bool = False) -> None:
        """Verify a retained change before exposing its result, or permit legacy state."""
        if not required and not self.active(connection):
            return
        result = self._load_exact(connection, key)
        if (result is None and required) or (result is not None and result[1].terminal is None):
            raise ServiceFault("journal_capture_pending")

    # -- Publication --------------------------------------------------------------

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        """Publish a committed relay and never repeat the underlying mutation.

        Call this after the owning commit and before acknowledging the change
        (the returned receipt, a 202, a transport call) or its dependent fresh
        use. Retrying it only reports the historical commit; it never reruns a
        handler, re-sends a message, re-admits a receipt or releases a slot.
        """
        with self.store.pools.control.begin() as connection:
            result = self._load_exact(connection, key)
        if result is None or result[1].terminal is not None:
            return
        profile, relay = result
        with JournalClient(profile.path, deadline=deadline) as client:
            receipt = client.commit_intent(relay.intent, relay.capsule)
        with self.store.pools.control.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.recovery_delivery_changes
                    SET terminal_receipt=CAST(:receipt AS jsonb)
                    WHERE change_id=:change AND terminal_receipt IS NULL
                """),
                {"change": key, "receipt": receipt.model_dump_json()},
            )
            stored = self._load(connection, key)
            # Another publisher may have stored this terminal first, and a reclaim
            # may then have deleted the relay. Only a published relay can go.
            if stored is not None and (stored[0] != profile or stored[1].terminal != receipt):
                raise ServiceFault("journal_capture_pending")

    def publish_scope(self, family: DeliveryFamily, row_id: UUID) -> None:
        """Resume a bounded set of committed but unacknowledged changes of one row.

        Deduplicated returns (V4) call this before ``require_published`` so a
        pending relay is published first instead of denying.
        """
        with self.store.pools.control.begin() as connection:
            keys = (
                connection.execute(
                    text("""
                    SELECT change_id FROM control.recovery_delivery_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL
                    ORDER BY ordinal LIMIT :limit
                """),
                    self._scope(family, row_id) | {"limit": MAX_PUBLICATION_BATCH},
                )
                .scalars()
                .all()
            )
        self._publish_each(keys)

    def _publish_each(self, keys: Sequence[UUID]) -> None:
        """Attempt every key, then surface the first failure."""
        failure = self._attempt_each(keys, time.monotonic() + PUBLICATION_SECONDS)
        if failure is not None:
            raise failure

    def _attempt_each(self, keys: Sequence[UUID], deadline: float) -> ServiceFault | OSError | None:
        """Attempt every key within one deadline and return the first failure, if any.

        One permanently failing relay must not block publication of the
        others. A failed key stays pending, so its dependents remain denied.
        """
        failure: ServiceFault | OSError | None = None
        for key in keys:
            try:
                self.publish(key, deadline=deadline)
            except (ServiceFault, OSError) as error:
                if failure is None:
                    failure = error
        return failure

    def publish_due(self) -> None:
        """Resume source relays after interruption without retrying the source mutation.

        Pending relays are read in ordinal pages of ``MAX_PUBLICATION_BATCH``,
        each after the last ordinal of the previous one, so relays that keep
        failing never block later ones. A call runs at most
        ``MAX_PUBLICATION_PAGES`` pages and stops early once a page used its
        whole publication deadline. The first failure is re-raised at the end.
        """
        failure: ServiceFault | OSError | None = None
        after = 0
        for _ in range(MAX_PUBLICATION_PAGES):
            with self.store.pools.control.begin() as connection:
                if not self.active(connection):
                    return
                rows = (
                    connection.execute(
                        text("""
                    SELECT change_id,ordinal FROM control.recovery_delivery_changes
                    WHERE terminal_receipt IS NULL AND ordinal > :after
                    ORDER BY ordinal LIMIT :limit
                """),
                        {"after": after, "limit": MAX_PUBLICATION_BATCH},
                    )
                    .mappings()
                    .all()
                )
            deadline = time.monotonic() + PUBLICATION_SECONDS
            error = self._attempt_each([row["change_id"] for row in rows], deadline)
            if failure is None:
                failure = error
            if len(rows) < MAX_PUBLICATION_BATCH or time.monotonic() >= deadline:
                break
            after = int(rows[-1]["ordinal"])
        if failure is not None:
            raise failure

    # -- X1 adoption ----------------------------------------------------------------

    def adopt_due(self) -> int:
        """Adopt a bounded set of rows committed before delivery enrollment (X1).

        Every ``control.inbox`` and ``control.outbox`` row without a relay or
        gap gets one ``delivery_adopted`` change, key ``uuid5(row,
        "adopted")``, recording its current SQL facts with
        ``origin="pre_enrollment"`` (decision 13). Adoption never changes the
        inbox, outbox or queue counters, claims no original-time custody and
        never reruns a handler or re-sends a message. Rows are visited in
        owning-row order, at most ``MAX_ADOPTION_BATCH`` per transaction and
        ``MAX_ADOPTION_PAGES`` pages per call. A row whose SQL facts do not fit
        the closed types (for example a malformed legacy sender) is skipped
        and stays denied by ``require_published``: fail closed, never guessed.

        Each intent is reserved in a short transaction without the storage
        lock (the plan binds only the row identity, so an exact retry or a
        concurrent sweeper reuses the same intent). Relays are then written in
        one transaction under the storage lock, re-checking that the row still
        has no relay or gap, so two sweepers record one adoption. Returns the
        number of rows adopted.

        Progress and fairness (decision 41): each family keeps its own cursor
        on this instance and gets half of the page budget per call, so the
        inbox can never starve the outbox. The cursor moves past every row the
        sweep visited, including skipped rows, and wraps to the start when a
        family's scan reaches its end, so unfit rows are revisited once per
        cycle instead of filling every page. A custody failure stops that
        family's sweep at the last visited row, so no row is passed over. The
        cursor is in memory only: after a restart the scan starts again from
        the beginning and still progresses, because every poll moves it.
        """
        adopted = 0
        for family in _ADOPTION_FAMILIES:
            count = self._adopt_family(family, MAX_ADOPTION_PAGES // len(_ADOPTION_FAMILIES))
            if count is None:
                return adopted
            adopted += count
        return adopted

    def _adopt_family(self, family: DeliveryFamily, pages: int) -> int | None:
        """Adopt up to ``pages`` pages of one family from its cursor (decision 41).

        Returns the number of rows adopted, or ``None`` when capture is
        inactive. The cursor is read and stored under a lock; the database
        work runs without it, and a concurrent sweep from the same cursor is
        harmless because ``_adopt_page`` records each row once.
        """
        with self._adoption_lock:
            cursor = self._adoption_cursors[family]
        adopted = 0
        try:
            for _ in range(pages):
                rows = self._adoption_page(family, cursor)
                if rows is None:
                    return None
                count, visited = self._adopt_page(family, rows) if rows else (0, None)
                adopted += count
                if visited is not None:
                    cursor = str(visited)
                if rows and visited != rows[-1]:
                    break  # Custody failed mid-page: resume at the next unvisited row.
                if len(rows) < MAX_ADOPTION_BATCH:
                    cursor = _NIL  # End of the table: the next poll starts a new cycle.
                    break
        finally:
            with self._adoption_lock:
                self._adoption_cursors[family] = cursor
        return adopted

    def _adoption_page(self, family: DeliveryFamily, cursor: str) -> list[UUID] | None:
        """Return the next rows without a relay or gap, or ``None`` if capture is inactive."""
        table, column = ("inbox", "receipt_id") if family == "inbox" else ("outbox", "intent_id")
        with self.store.pools.ordinary.begin() as connection:
            if not self.active(connection):
                return None
            return list(
                connection.execute(
                    text(f"""
                    SELECT r.{column} FROM control.{table} r
                    WHERE r.{column} > CAST(:cursor AS uuid)
                    AND NOT EXISTS(SELECT 1 FROM control.recovery_delivery_changes c
                        WHERE c.family=:family AND c.row_id=r.{column})
                    AND NOT EXISTS(SELECT 1 FROM control.recovery_delivery_gaps g
                        WHERE g.family=:family AND g.row_id=r.{column})
                    AND NOT EXISTS(SELECT 1 FROM control.recovery_relay_tombstones t
                        WHERE t.relay_kind='delivery_change' AND t.row_key=r.{column})
                    ORDER BY r.{column} LIMIT :limit
                """),  # noqa: S608 -- fixed module table and column names only.
                    {"cursor": cursor, "family": family, "limit": MAX_ADOPTION_BATCH},
                )
                .scalars()
                .all()
            )

    def _adopt_page(self, family: DeliveryFamily, rows: Sequence[UUID]) -> tuple[int, UUID | None]:
        """Reserve each adoption, write the page's relays together, then publish them.

        Returns the number of rows adopted and the last row visited: a row
        that was reserved or skipped as unfit. A custody failure stops the
        reservation loop, so the last visited row is then before the end of
        the page (``None`` if no row was visited).
        """
        prepared: list[PreparedDelivery] = []
        visited: UUID | None = None
        for row in rows:
            try:
                with self.store.pools.ordinary.begin() as connection:
                    if self._adopted_state(connection, family, row) is None:
                        visited = row
                        continue
                    reserved = self.prepare(
                        connection,
                        "delivery_adopted",
                        row,
                        delivery_change_key(row, "delivery_adopted"),
                        None,
                        family=family,
                    )
            except ServiceFault, OSError, SQLAlchemyError:
                # Custody or the row is unavailable: keep what was reserved and
                # leave the rest for a later poll. Nothing was written.
                break
            visited = row
            if reserved is not None:
                prepared.append(reserved)
        if not prepared:
            return 0, visited
        saved: list[UUID] = []
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            # ``save`` binds the first relay actually written as the page's
            # quota owner, so a skipped row never owns the page's charge.
            for item in prepared:
                if self._has_evidence(connection, family, item.row_id):
                    continue  # Another sweeper or a captured owner recorded it first.
                after = self._adopted_state(connection, family, item.row_id, lock=True)
                if after is None:
                    continue
                self.save(connection, item, after)
                saved.append(item.key)
        try:
            self._publish_each(saved)
        except ServiceFault, OSError:
            pass  # Committed relays stay pending; ``publish_due`` resumes them.
        return len(saved), visited

    @staticmethod
    def _has_evidence(connection: Connection, family: DeliveryFamily, row: UUID) -> bool:
        """Report whether a row already has a relay, a gap or a tombstone (any origin)."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_delivery_changes
                    WHERE family=:family AND row_id=:row)
                OR EXISTS(SELECT FROM control.recovery_delivery_gaps
                    WHERE family=:family AND row_id=:row)
                OR EXISTS(SELECT FROM control.recovery_relay_tombstones
                    WHERE relay_kind='delivery_change' AND row_key=:row)
            """),
                {"family": family, "row": row},
            ).scalar_one()
        )

    def _adopted_state(
        self, connection: Connection, family: DeliveryFamily, row: UUID, *, lock: bool = False
    ) -> DeliveryState | None:
        """Build a row's current SQL facts as an adopted state, or ``None`` if it cannot.

        Only closed facts are selected: the message kind, ID and recipient are
        read from the stored body as single fields, and no body, payload
        reference, status path or reason is ever loaded into a record.
        """
        if family == "inbox":
            return _adopted_inbox(connection, row, lock=lock)
        return _adopted_outbox(connection, row, lock=lock)


class DeliveryRelays:
    """Offer superseded and closed delivery relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "delivery_change"

    def __init__(self, capture: DeliveryCapture) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._capture = capture

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays that no open row needs, in ordinal order.

        A row is closed when its inbox receipt is ``processed`` or its outbox
        intent is ``recorded``. Both are final. The head of an open row stays;
        its earlier relays may go. A closed row's head is offered only together
        with every relay that the row still has, because a tombstone replaces
        them all. A row with a gap or an unpublished relay is left alone.
        """
        if not self._capture.active(connection):
            return RelayPage(Path(), (), None)
        profile = self._capture._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                    SELECT {_RELAY_COLUMNS},ordinal,NOT superseded AS head,(
                        SELECT count(*) FROM control.recovery_delivery_changes e
                        WHERE e.family=c.family AND e.subject=c.subject
                            AND e.ordinal<c.ordinal) AS earlier
                    FROM control.recovery_delivery_changes c CROSS JOIN LATERAL (
                        SELECT EXISTS(SELECT FROM control.recovery_delivery_changes n
                            WHERE n.family=c.family AND n.subject=c.subject
                                AND n.ordinal>c.ordinal) AS superseded) later
                    WHERE c.ordinal>:after
                        AND NOT EXISTS(SELECT FROM control.recovery_delivery_changes p
                            WHERE p.family=c.family AND p.subject=c.subject
                                AND p.terminal_receipt IS NULL)
                        AND (superseded OR EXISTS(SELECT FROM control.inbox i
                                WHERE c.family='inbox' AND i.receipt_id=c.row_id
                                    AND i.state='processed')
                            OR EXISTS(SELECT FROM control.outbox o
                                WHERE c.family='outbox' AND o.intent_id=c.row_id
                                    AND o.state='recorded'))
                        AND NOT EXISTS(SELECT FROM control.recovery_delivery_gaps g
                            WHERE g.family=c.family AND g.subject=c.subject)
                    ORDER BY c.ordinal LIMIT :limit
                """),  # noqa: S608 -- fixed module column list only.
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        offered: dict[tuple[str, UUID], int] = {}
        candidates = []
        for row in rows:
            subject = (row["family"], row["subject"])
            if row["head"] and offered.get(subject, 0) != row["earlier"]:
                continue  # An earlier relay is on another page: seal on a later scan.
            offered[subject] = offered.get(subject, 0) + 1
            relay = self._capture._validate_relay(row, profile)
            if relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    row["change_id"],
                    row["ordinal"],
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                    bool(row["head"]),
                )
            )
        cursor = int(rows[-1]["ordinal"]) if len(rows) == limit else None
        return RelayPage(profile.path, tuple(candidates), cursor)


def _adopted_inbox(connection: Connection, row: UUID, *, lock: bool) -> InboxReceiptState | None:
    """Read one inbox row's closed facts for X1 adoption."""
    lock_clause = " FOR UPDATE OF i" if lock else ""
    facts = (
        connection.execute(
            text(
                "SELECT i.receipt_id,i.principal_id,i.channel,i.source_id,i.external_id,"  # noqa: S608
                "i.body_sha256,i.sequence,i.state,i.disposition,"
                f"{_finite('i.history_delete_by')} AS history_delete_by,"
                "coalesce(i.receipt->>'receivedAt',i.receipt->>'recordedAt') AS received_at,"
                "i.receipt->'typeRef' AS type_ref,p.body->>'kind' AS message_kind "
                "FROM control.inbox i LEFT JOIN payload.deliveries p ON p.id=i.receipt_id "
                "WHERE i.receipt_id=:row" + lock_clause
            ),
            {"row": row},
        )
        .mappings()
        .one_or_none()
    )
    if facts is None:
        return None
    try:
        principal = facts["principal_id"]
        queue = observe_queue(connection, principal, "inbox", 0)
        values: dict[str, Any] = {
            "receiptId": str(facts["receipt_id"]),
            "principalId": str(principal),
            "channel": facts["channel"],
            "bodySha256": facts["body_sha256"],
            "receiptSequence": int(facts["sequence"]),
            "receivedAt": facts["received_at"],
            "historyDeleteBy": _clock(facts["history_delete_by"]),
            "state": facts["state"],
            "disposition": facts["disposition"],
            "origin": "pre_enrollment",
            "queue": queue,
        }
        if facts["channel"] == "event":
            if facts["type_ref"] is None:
                return None
            values |= {
                "sourceSha256": publisher_digest(facts["source_id"]),
                "eventSha256": publisher_digest(facts["external_id"]),
                "typeSha256": publisher_digest(facts["type_ref"]),
                "safety": False,
            }
        else:
            kind = facts["message_kind"]
            values |= {
                "senderAgentId": facts["source_id"],
                "messageId": facts["external_id"],
                "messageKind": kind,
                "safety": None if kind is None else kind in STOP_KINDS,
            }
        return InboxReceiptState.model_validate(values)
    except ServiceFault, ValidationError, TypeError, ValueError:
        return None


def _adopted_outbox(connection: Connection, row: UUID, *, lock: bool) -> OutboxIntentState | None:
    """Read one outbox row's closed facts for X1 adoption."""
    lock_clause = " FOR UPDATE OF o" if lock else ""
    facts = (
        connection.execute(
            text(
                "SELECT o.intent_id,o.principal_id,o.body_sha256,o.state,o.claim_generation,"  # noqa: S608
                f"{_finite('o.claim_until')} AS claim_until,o.attempt_generation,"
                f"{_finite('o.collected_at')} AS collected_at,"
                f"{_finite('o.history_delete_by')} AS history_delete_by,"
                "o.receipt->>'receiptId' AS receipt_id,o.receipt->>'commandId' AS command_id,"
                "o.receipt->>'bodySha256' AS receipt_sha256,"
                "o.receipt->>'recordedAt' AS recorded_at,"
                "p.body->>'messageId' AS message_id,p.body->>'kind' AS message_kind,"
                "p.body->>'recipientAgentId' AS recipient_id "
                "FROM control.outbox o LEFT JOIN payload.deliveries p ON p.id=o.intent_id "
                "WHERE o.intent_id=:row" + lock_clause
            ),
            {"row": row},
        )
        .mappings()
        .one_or_none()
    )
    if facts is None:
        return None
    try:
        principal = facts["principal_id"]
        claim = None
        if facts["state"] != "pending":
            claim = ClaimFacts(
                coordinatorGeneration=int(facts["claim_generation"]),
                claimUntil=_clock(facts["claim_until"]),
            )
        receipt = None
        if facts["state"] == "recorded":
            receipt = SendReceiptFacts(
                receiptId=facts["receipt_id"],
                commandId=facts["command_id"],
                bodySha256=facts["receipt_sha256"],
                recordedAt=facts["recorded_at"],
            )
        return OutboxIntentState(
            intentId=str(facts["intent_id"]),
            principalId=str(principal),
            messageId=facts["message_id"],
            messageKind=facts["message_kind"],
            recipientAgentId=facts["recipient_id"],
            bodySha256=facts["body_sha256"],
            collectedAt=_clock(facts["collected_at"]),
            historyDeleteBy=_clock(facts["history_delete_by"]),
            state=facts["state"],
            attempt=int(facts["attempt_generation"]),
            claim=claim,
            receipt=receipt,
            origin="pre_enrollment",
            queue=observe_queue(connection, principal, "outbox", 0),
        )
    except ServiceFault, ValidationError, TypeError, ValueError:
        return None
