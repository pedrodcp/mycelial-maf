"""Commit authenticated receipts independently of later business decisions.

Owner and peer event ingress require exact registered source/type grants.
Peer events additionally require fresh online membership; message ingress is an
internal boundary for the owning work consumer.
No receipt in this module asserts acceptance, execution, or stopping.

Ticket 48 WP1 (delivery matrix rows V1-V5) binds every new inbox receipt to an
independently durable delivery change: the intent is reserved before the
owning SQL (``prepare_receipt``, decision 7), the relay is saved in the same
transaction as the inbox row (``save_receipt``), and the signed terminal is
published before the receipt is returned or used. Records carry only closed
facts; publisher-chosen source, event and type identifiers are kept as
SHA-256 digests (decision 12), and no body, payload reference or status path
is read into a record. A missing receipt never proves non-delivery.
Decisions 32 to 35 record the ``delivery=`` plumbing and the 202 ordering,
gapped-stop dedup denial, the per-principal gap serialization and the
post-commit check of a safety redelivery; decision 37 keeps a released inbox
slot unused until its release terminal is published.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.event_configuration_retention import EventSourceRetention
from mycelial.services.history_retention import pin_history
from mycelial.services.peer_access import require_peer
from mycelial.services.recovery_delivery_change_types import (
    DeliveryOperation,
    InboxReceiptState,
    delivery_change_key,
    publisher_digest,
    queue_delta,
    stop_after_gap_key,
)
from mycelial.services.recovery_delivery_changes import (
    RELAY_BYTES,
    PreparedDelivery,
    observe_queue,
)
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE, bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import PUBLISHER_CONTROL_LIMIT, ControlStore, charge
from mycelial.services.wire import decode_body

if TYPE_CHECKING:
    from mycelial.services.authority import LiveAuthority

ReceiptOperation = Literal["receipt_recorded", "message_received", "stop_received"]


@dataclass(frozen=True)
class EventSubmission:
    """Carry bounded validated source identity and canonical content."""

    source_id: str
    event_id: str
    body: dict[str, Any]
    sha256: str


def event_submission(content: bytes) -> EventSubmission:
    """Validate the fixed event envelope without treating source claims as authority."""
    body = decode_body(content)
    validate_record("EventSubmission", body)
    if any(len(body[field]) > 256 for field in ("sourceId", "eventId")) or any(
        len(body["typeRef"][field]) > 256 for field in ("name", "version")
    ):
        raise ServiceFault("invalid_request", 400)
    return EventSubmission(
        body["sourceId"], body["eventId"], body, hashlib.sha256(rfc8785.dumps(body)).hexdigest()
    )


class DeliveryStore:
    """Keep durable inbox/outbox identities and all admission charges in one transaction."""

    def __init__(self, store: ControlStore) -> None:
        """Use ordinary pools for publishers and reserve control reads for owners."""
        self.store = store

    def admission(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        channel: Literal["event", "message"],
        source: str,
        external: str,
        body_sha256: str,
    ) -> RecordAdmission:
        """Choose the actual stable inbox identity after the owner authenticates its sender."""
        identifier = connection.execute(
            text(
                "SELECT receipt_id FROM control.inbox WHERE principal_id=:principal "
                "AND channel=:channel AND source_id=:source AND external_id=:external"
            ),
            {
                "principal": identity.principal_id,
                "channel": channel,
                "source": source,
                "external": external,
            },
        ).scalar_one_or_none()
        if identifier is None:
            identifier = record_id(
                "inbox",
                self.store.settings.instance_id,
                [str(identity.principal_id), channel, source, external],
            )
        binding = hashlib.sha256(
            rfc8785.dumps([str(identity.principal_id), channel, source, external, body_sha256])
        ).hexdigest()
        return RecordAdmission("inbox", str(identifier), binding)

    def receive_event(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Record one registered owner event before returning its original receipt."""
        return self._receive_event(identity, content)

    def receive_peer_event(
        self, identity: AuthenticatedIdentity, content: bytes, authority: LiveAuthority | None
    ) -> dict[str, Any]:
        """Require fresh peer membership and an exact operator-installed source/type grant."""
        if authority is None:
            raise ServiceFault("authority_unavailable")
        return self._receive_event(identity, content, authority=authority)

    def _event_authorize(
        self, connection: Connection, identity: AuthenticatedIdentity, peer: bool
    ) -> UUID | None:
        if peer:
            return require_peer(self.store, connection, identity, "peer:event:publish")
        self.store.authorize(
            connection, identity.principal_id, "owner:event:publish", identity.receiver_id
        )
        return None

    def _receive_event(
        self,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        authority: LiveAuthority | None = None,
    ) -> dict[str, Any]:
        event = event_submission(content)
        peer = authority is not None
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                sender = self._event_authorize(connection, identity, peer)
                source = {
                    "principal": identity.principal_id,
                    "source": event.source_id,
                    "name": event.body["typeRef"]["name"],
                    "version": event.body["typeRef"]["version"],
                }
                grant = EventSourceRetention(self.store).schema(connection, source)
            # Expensive validation is outside the transaction and bounded separately.
            from mycelial.services.signal_events import validate_signal_source

            validate_signal_source(grant)
            validate_instance(grant, event.body["payload"])

            permit = (
                authority.verify(sender, UUID(self.store.settings.instance_id))
                if authority and sender
                else None
            )

            def authorize(connection: Connection) -> None:
                self._event_authorize(connection, identity, peer)
                if authority and permit:
                    authority.assert_current(connection, permit)
                self.store.assert_identity_current(connection, identity)
                if EventSourceRetention(self.store).schema(connection, source) != grant:
                    raise ServiceFault("forbidden", 403)

            with self.store.pools.ordinary.begin() as connection:
                authorize(connection)
                admission = self.admission(
                    connection, identity, "event", event.source_id, event.event_id, event.sha256
                )
            prepare_records(self.store, (admission,), authorize)
            permit = (
                authority.verify(sender, UUID(self.store.settings.instance_id))
                if authority and sender
                else None
            )
            # V1 (decision 7): reserve the delivery intent next to the first-bound
            # record, before the owning SQL, under the refreshed membership permit
            # (``authorize`` reads it late). A deduplicated event reserves nothing.
            delivery = self.prepare_receipt(UUID(admission.key), "receipt_recorded", authorize)
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self._event_authorize(connection, identity, peer)
                if authority and permit:
                    authority.assert_current(connection, permit)
                # Source expiry/policy changes serialize with the actual receipt.
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                current = EventSourceRetention(self.store).schema(connection, source)
                if current != grant:
                    raise ServiceFault("forbidden", 403)
                result = self._receive(
                    connection,
                    identity,
                    "event",
                    event.source_id,
                    event.event_id,
                    event.body,
                    event.sha256,
                    delivery=delivery,
                )
            actual = RecordAdmission("inbox", result["receiptId"], admission.binding)
            publish_records(self.store, (actual,))
            receipt_id = UUID(result["receiptId"])
            # V1/V4: publish the receipt's delivery terminal (a new one, or a
            # deduplicated one still pending) before the 202 acknowledges it.
            self.publish_receipt(receipt_id)
            with self.store.pools.ordinary.begin() as connection:
                authorize(connection)
                require_record(self.store, connection, "inbox", result["receiptId"])
                self.store.delivery_changes.require_published(connection, "inbox", receipt_id)
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def receive_message(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
    ) -> dict[str, Any]:
        """Retain control-only envelopes; generic delivery cannot admit unbound work content."""
        return self._receive_peer_message(connection, identity, content, safety=safety)

    def _receive_work_message(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Record WorkStore's validated transaction without exposing a generic wire bypass.

        Content-bearing kinds additionally require the exact immutable request
        payload/disclosure association or input-transfer binding written by WorkStore
        in this transaction. This method does not create acceptance or authority.
        ``delivery`` is the V2/V3 intent reserved by ``WorkStore._prepare_inbox``;
        WorkStore saves its relay once the receipt is processed.
        """
        return self._receive_peer_message(
            connection, identity, content, safety=safety, validated_work=True, delivery=delivery
        )

    def _receive_peer_message(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
        validated_work: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        body = decode_body(content)
        validate_record("ProtocolMessage", body)
        principal = (
            connection.execute(
                text("SELECT * FROM control.principals WHERE principal_id=:id AND enabled"),
                {"id": identity.principal_id},
            )
            .mappings()
            .one_or_none()
        )
        scopes = {
            "work.request": "peer:work:request",
            "work.withdraw": "peer:work:request",
            "request.decision": "peer:task:report",
            "task.cancel": "peer:task:cancel",
            "task.input": "peer:task:input",
            "task.report": "peer:task:report",
        }
        if (
            principal is None
            or principal["kind"] != "agent"
            or "peer:message:deliver" not in principal["scopes"]
            or scopes[body["kind"]] not in principal["scopes"]
            or body["senderAgentId"] != str(principal["agent_id"])
            or body["networkId"] != str(principal["network_id"])
            or body["networkId"] != self.store.settings.network_id
            or body["recipientAgentId"] != self.store.settings.instance_id
            or str(identity.receiver_id) != self.store.settings.instance_id
        ):
            raise ServiceFault("forbidden", 403)
        require_schema(connection, runtime=True)
        if body["kind"] not in {"work.withdraw", "task.cancel"}:
            if not validated_work:
                raise ServiceFault("content_reference_required", 403)
            if body["kind"] == "work.request":
                proof = connection.execute(
                    text(
                        "SELECT 1 FROM control.work_requests r JOIN control.disclosure_offers o "
                        "ON o.receipt_id=r.disclosure_receipt_id AND o.sender_id=r.requester_id "
                        "WHERE r.requester_id=:sender AND r.request_id=:request "
                        "AND r.request_sha256=:digest"
                    ),
                    {
                        "sender": UUID(body["senderAgentId"]),
                        "request": UUID(body["payload"]["requestId"]),
                        "digest": hashlib.sha256(rfc8785.dumps(body["payload"])).hexdigest(),
                    },
                ).scalar_one_or_none()
            elif body["kind"] == "task.input":
                proof = connection.execute(
                    text(
                        "SELECT 1 FROM control.work_tasks t JOIN payload.work_tasks p "
                        "USING(task_id) WHERE t.requester_id=:sender AND t.task_id=:task "
                        "AND t.input_received AND t.input_sha256=:digest AND "
                        "p.provenance->'input'->>'transferId'=:message"
                    ),
                    {
                        "sender": UUID(body["senderAgentId"]),
                        "task": UUID(body["payload"]["taskRef"]["taskId"]),
                        "digest": hashlib.sha256(
                            rfc8785.dumps(body["payload"]["delivery"])
                        ).hexdigest(),
                        "message": body["messageId"],
                    },
                ).scalar_one_or_none()
            else:
                proof = None
            if proof is None:
                raise ServiceFault("content_reference_required", 403)
        return self._receive(
            connection,
            identity,
            "message",
            body["senderAgentId"],
            body["messageId"],
            body,
            hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
            safety=safety,
            delivery=delivery,
        )

    def _receive(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        channel: Literal["event", "message"],
        source: str,
        external_id: str,
        body: dict[str, Any],
        digest: str,
        *,
        safety: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Commit one inbox receipt, or return the original one for a redelivery.

        This is the one SQL owner of an inbox receipt (delivery matrix section
        1). Callers own the transaction and the acknowledgement, and publish
        the receipt's delivery terminal after commit (``publish_receipt``).

        ``delivery`` is the intent reserved before this transaction
        (``prepare_receipt``, decision 7). While delivery capture is active an
        ordinary receipt without it is refused (``journal_capture_pending``),
        and a safety (stop) receipt records a sticky gap instead (decision 6).
        Event receipts (V1) save their relay here; message receipts (V2/V3)
        are saved by ``WorkStore._receipt`` after it processes them.

        A redelivery (V4) never reserves or records anything new. An ordinary
        redelivery is refused while the row has no relay at all (an unadopted
        legacy row or a gap); a pending relay is published by the caller
        before the historical receipt is returned.
        """
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        self.store.assert_identity_current(connection, identity)
        key = {
            "principal": identity.principal_id,
            "channel": channel,
            "source": source,
            "external": external_id,
        }
        existing = (
            connection.execute(
                text(
                    "SELECT receipt_id,body_sha256,receipt FROM control.inbox "
                    "WHERE principal_id=:principal "
                    "AND channel=:channel AND source_id=:source AND external_id=:external"
                ),
                key,
            )
            .mappings()
            .one_or_none()
        )
        if existing is not None:
            return self._redelivered(connection, existing, digest, safety=safety)
        receipt_id = UUID(
            self.admission(connection, identity, channel, source, external_id, digest).key
        )
        operation: ReceiptOperation = (
            "receipt_recorded"
            if channel == "event"
            else "stop_received"
            if safety
            else "message_received"
        )
        delivery = self._owned_delivery(connection, delivery, receipt_id, operation, safety=safety)
        bind_quota_owner(connection, receipt_id, digest)
        collected = datetime.now(UTC)
        now = collected.isoformat().replace("+00:00", "Z")
        sequence = connection.execute(
            text(
                "UPDATE control.delivery_usage SET receipt_sequence=receipt_sequence+1 "
                "WHERE singleton RETURNING receipt_sequence"
            )
        ).scalar_one()
        receipt = self._receipt_document(
            channel,
            receipt_id,
            source,
            external_id,
            body,
            digest,
            recorded_at=now,
            sequence=sequence,
            receiver_id=identity.receiver_id,
        )
        metadata: dict[str, Any] = {
            **key,
            "principal": str(identity.principal_id),
            "sha256": digest,
            "receipt": receipt,
        }
        encoded = rfc8785.dumps(body)
        # A charge reserves its change in custody at once, and a rollback does not
        # undo it. Do each check that can refuse this receipt before the charge.
        if not safety:
            self._require_published_releases(connection, identity.principal_id)
            reserve_queue(connection, identity.principal_id, "inbox")
            if delivery is not None:
                self._require_publisher_room(connection, identity.principal_id)
        history_until = self._history_bound(connection, channel, body, collected)
        first_until = complete_record(
            self.store, connection, "inbox", str(receipt_id), encoded, metadata, until=history_until
        )
        if first_until is not None:
            history_until = min(history_until, first_until)
        charge(connection, len(rfc8785.dumps(metadata)) + 512, len(encoded), safety=safety)
        connection.execute(
            text("INSERT INTO payload.deliveries VALUES (:id,CAST(:body AS jsonb))"),
            {"id": receipt_id, "body": encoded.decode()},
        )
        connection.execute(
            text(
                "INSERT INTO control.inbox(receipt_id,principal_id,channel,source_id,external_id,"
                "body_sha256,receipt,sequence,state,history_delete_by) "
                "VALUES (:id,:principal,:channel,:source,:external,"
                ":digest,CAST(:receipt AS jsonb),:sequence,:state,:history_until)"
            ),
            {
                **key,
                "id": receipt_id,
                "digest": digest,
                "receipt": rfc8785.dumps(receipt).decode(),
                "sequence": sequence,
                "history_until": history_until,
                "state": "processed" if safety else "pending",
            },
        )
        if delivery is None and safety and self.store.delivery_changes.active(connection):
            # Decision 6/7: a stop receipt without a reserved intent still
            # commits; the missing proof stays visible as a sticky gap.
            self.store.delivery_changes.retain_gap(
                connection, "inbox", receipt_id, delivery_change_key(receipt_id, "stop_received")
            )
        elif channel == "event":
            self.save_receipt(connection, delivery, receipt_id, safety=False)
        connection.execute(text("SELECT pg_notify('mycelial_delivery','')"))
        return receipt

    def _redelivered(
        self,
        connection: Connection,
        existing: RowMapping,
        digest: str,
        *,
        safety: bool,
    ) -> dict[str, Any]:
        """Return the original receipt of a redelivery (V4), never a new one.

        A different body under the same identity is a conflict (409). An
        ordinary redelivery first requires published quota evidence and the
        receipt's own delivery evidence (``require_receipt_evidence``), so a
        deduplicated return never acknowledges an unproven receipt. A safety
        redelivery is checked after commit instead: raising inside its
        savepoint would be mistaken for a capture outage (decision 35).
        """
        if existing["body_sha256"] != digest:
            raise ServiceFault("conflict", 409)
        if not safety:
            self.store.require_quota_publication(connection)
            self.require_receipt_evidence(connection, existing["receipt_id"])
        return dict(existing["receipt"])

    @staticmethod
    def _receipt_document(
        channel: Literal["event", "message"],
        receipt_id: UUID,
        source: str,
        external_id: str,
        body: dict[str, Any],
        digest: str,
        *,
        recorded_at: str,
        sequence: int,
        receiver_id: UUID,
    ) -> dict[str, Any]:
        """Build the public receipt stored on the inbox row and returned to the caller.

        Event receipts carry the event identity, type and receipt sequence;
        message receipts carry the command identity and the status path. This
        is the caller-facing document only: delivery capture records never hold
        ``statusPath`` or publisher strings (decision 12).
        """
        if channel == "event":
            return {
                "receiptId": str(receipt_id),
                "eventRef": {"sourceId": source, "eventId": external_id},
                "typeRef": body["typeRef"],
                "bodySha256": digest,
                "receivedAt": recorded_at,
                "receiptSequence": sequence,
                "processingState": "pending",
            }
        return {
            "receiptId": str(receipt_id),
            "commandId": external_id,
            "bodySha256": digest,
            "recordedAt": recorded_at,
            "state": "recorded",
            "statusPath": f"/v1/agents/{receiver_id}/receipts/{external_id}",
        }

    def _history_bound(
        self,
        connection: Connection,
        channel: Literal["event", "message"],
        body: dict[str, Any],
        collected: datetime,
    ) -> datetime:
        """Return the earliest time the receipt's history may be kept until.

        The configured history retention is pinned first. An event's
        ``expiresAt``, a ``work.request``'s request ``delete_by`` and a
        ``task.input``'s ``input_delete_by`` can only shorten it, so a receipt
        never outlives the content it refers to.
        """
        history_until = pin_history(
            connection, collected, self.store.settings.history_retention_seconds
        )
        if channel == "event" and body.get("expiresAt"):
            history_until = min(history_until, datetime.fromisoformat(body["expiresAt"]))
        if channel == "message" and body["kind"] == "work.request":
            source_until = connection.execute(
                text(
                    "SELECT delete_by FROM control.work_requests WHERE requester_id=:sender "
                    "AND request_id=:request"
                ),
                {
                    "sender": UUID(body["senderAgentId"]),
                    "request": UUID(body["payload"]["requestId"]),
                },
            ).scalar_one()
            history_until = min(history_until, source_until)
        elif channel == "message" and body["kind"] == "task.input":
            source_until = connection.execute(
                text("SELECT input_delete_by FROM control.work_tasks WHERE task_id=:task"),
                {"task": UUID(body["payload"]["taskRef"]["taskId"])},
            ).scalar_one()
            history_until = min(history_until, source_until)
        return history_until

    def _require_published_releases(self, connection: Connection, principal: UUID) -> None:
        """Refuse a new inbox slot while a release of this publisher lacks its terminal.

        P1, P2 and P3 release one inbox slot (queue delta ``-1``) in the
        transaction that commits their relay, and publish the terminal only
        after commit. A new receipt reserving the freed slot in that window
        would record queue facts that run ahead of the release proof
        (decision 37). The receipt is refused with the retryable
        ``journal_capture_pending`` until the publication poll, or the
        releasing owner, publishes the terminal; the exact retry reuses its
        reserved intent (decision 17). Gaps never release a slot (decision 25),
        so only unpublished relays can block. Call under the storage lock,
        which every releasing owner also holds, so the check cannot race a
        release. The query is bounded by the unpublished-relay index
        (``MAX_PENDING_RELAYS``). Inactive capture keeps the legacy path.
        """
        if not self.store.delivery_changes.active(connection):
            return
        blocked = connection.execute(
            text(
                "SELECT 1 FROM control.recovery_delivery_changes c "
                "JOIN control.inbox i ON i.receipt_id=c.row_id "
                "WHERE c.family='inbox' AND c.terminal_receipt IS NULL "
                "AND i.principal_id=:principal "
                "AND c.capsule->'after'->'queue'->>'delta'='-1' LIMIT 1"
            ),
            {"principal": principal},
        ).scalar_one_or_none()
        if blocked is not None:
            raise ServiceFault("journal_capture_pending")

    @staticmethod
    def _require_publisher_room(connection: Connection, principal: UUID) -> None:
        """Refuse a peer whose budget cannot hold the receipt's relay.

        ``charge_relay`` applies the same limit, but only after it charged storage.
        Call under the storage lock, which every publisher charge also holds.
        """
        full = connection.execute(
            text(
                "SELECT 1 FROM control.publication_usage u JOIN control.principals p "
                "USING(principal_id) WHERE u.principal_id=:principal AND p.kind='agent' "
                "AND u.control_bytes+:relay>:limit"
            ),
            {"principal": principal, "relay": RELAY_BYTES, "limit": PUBLISHER_CONTROL_LIMIT},
        ).scalar_one_or_none()
        if full is not None:
            raise ServiceFault("rate_limited", 429)

    def _owned_delivery(
        self,
        connection: Connection,
        delivery: PreparedDelivery | None,
        receipt_id: UUID,
        operation: ReceiptOperation,
        *,
        safety: bool,
    ) -> PreparedDelivery | None:
        """Check the reserved intent belongs to this new receipt before any mutation.

        Returns the intent to save, or ``None`` for a safety receipt that must
        record a gap. An ordinary receipt without a matching intent is refused
        while capture is active, so nothing is written (decision 7).
        """
        if delivery is not None and (
            delivery.row_id != receipt_id or delivery.plan.operation != operation
        ):
            if not safety:
                raise ServiceFault("journal_conflict", 409)
            delivery = None
        if delivery is None and not safety and self.store.delivery_changes.active(connection):
            raise ServiceFault("journal_capture_pending")
        return delivery

    def prepare_receipt(
        self,
        receipt_id: UUID,
        operation: ReceiptOperation,
        guard: Callable[[Connection], None],
    ) -> PreparedDelivery | None:
        """Reserve the delivery intent of a new inbox receipt before its owning SQL.

        Called next to ``prepare_records`` (decision 7) after ``guard`` re-checks
        the caller's current authority. The key is ``uuid5(receiptId,
        operation)`` (decision 17), so an exact retry after interrupted SQL
        reuses the same intent. A receipt that already has an inbox row is a
        redelivery (V4) and reserves nothing: a spent identity is never
        re-admitted. A stop whose earlier delivery left only a gap reserves the
        ordinary after-gap stop instead (decisions 6 and 20). ``None`` means
        capture is inactive or nothing needs reserving. An ordinary
        reservation raises when custody is unavailable; a mandatory one returns
        an unresolved intent so the stop still commits with a gap.
        """
        capture = self.store.delivery_changes
        with self.store.pools.ordinary.begin() as connection:
            guard(connection)
            if self._inbox_exists(connection, receipt_id):
                return None
            key = delivery_change_key(receipt_id, operation)
            after_gap = (
                self._stop_gap(connection, receipt_id) if operation == "stop_received" else None
            )
            if after_gap is not None:
                key = stop_after_gap_key(receipt_id)
            return capture.prepare(
                connection, operation, receipt_id, key, None, after_gap=after_gap
            )

    @staticmethod
    def _inbox_exists(connection: Connection, receipt_id: UUID) -> bool:
        """Report whether an inbox row already holds this receipt identity."""
        return bool(
            connection.execute(
                text("SELECT EXISTS(SELECT FROM control.inbox WHERE receipt_id=:id)"),
                {"id": receipt_id},
            ).scalar_one()
        )

    @staticmethod
    def _stop_gap(connection: Connection, receipt_id: UUID) -> UUID | None:
        """Return the first change key of a V3 gap left on a receipt, if any."""
        found = connection.execute(
            text(
                "SELECT first_change_id FROM control.recovery_delivery_gaps "
                "WHERE family='inbox' AND row_id=:id"
            ),
            {"id": receipt_id},
        ).scalar_one_or_none()
        return None if found is None else UUID(str(found))

    @staticmethod
    def _relay_exists(connection: Connection, receipt_id: UUID) -> bool:
        """Report whether a delivery relay or its tombstone records this inbox receipt."""
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT FROM control.recovery_delivery_changes "
                    "WHERE family='inbox' AND row_id=:id) "
                    "OR EXISTS(SELECT FROM control.recovery_relay_tombstones "
                    "WHERE relay_kind='delivery_change' AND row_key=:id)"
                ),
                {"id": receipt_id},
            ).scalar_one()
        )

    def receipt_evidence(self, connection: Connection, receipt_id: UUID) -> bool:
        """Report whether a receipt already has an inbox row, a relay or a gap."""
        return (
            self._inbox_exists(connection, receipt_id)
            or self._relay_exists(connection, receipt_id)
            or self._stop_gap(connection, receipt_id) is not None
        )

    def require_receipt_evidence(self, connection: Connection, receipt_id: UUID) -> None:
        """Refuse an in-transaction redelivery of a receipt that has no relay (V4).

        An unadopted legacy row (X1) and a gap-only row cannot be returned. A
        pending relay passes here; the caller publishes it after commit and
        then requires its terminal (``require_published``) before returning.
        """
        capture = self.store.delivery_changes
        if capture.active(connection) and not self._relay_exists(connection, receipt_id):
            raise ServiceFault("journal_capture_pending")

    def save_receipt(
        self,
        connection: Connection,
        delivery: PreparedDelivery | None,
        receipt_id: UUID,
        *,
        safety: bool,
    ) -> None:
        """Save the relay of a receipt created in this transaction (V1, V2 or V3).

        Call after the owning SQL left the inbox row in its final state for
        this transaction (pending for V1; processed and released for V2; the
        processed safety row for V3). Nothing is saved without an intent, or
        when a concurrent winner already recorded this receipt (its relay, or a
        gap other than the one an after-gap stop names); the loser then
        returns the winner's receipt. A mandatory intent without custody
        records the sticky gap inside ``save``.
        """
        if delivery is None:
            return
        gap = self._stop_gap(connection, receipt_id)
        if self._relay_exists(connection, receipt_id) or (
            gap is not None and str(gap) != delivery.plan.afterGapChangeId
        ):
            return
        after = self.receipt_state(connection, delivery.plan.operation, receipt_id, safety=safety)
        self.store.delivery_changes.save(connection, delivery, after)

    def receipt_state(
        self,
        connection: Connection,
        operation: DeliveryOperation,
        receipt_id: UUID,
        *,
        safety: bool,
    ) -> InboxReceiptState:
        """Build the closed delivery facts of one committed inbox row.

        The row is read back inside the owning transaction, so the record is
        exactly what SQL committed: the receipt sequence, the original receipt
        clock and history bound, the state and the queue counters observed
        under the storage lock (decision 8). Publisher-chosen event source,
        event and type identifiers are digested (decision 12). Only the message
        kind is read from the stored body; no body, payload reference or
        ``statusPath`` enters the record.
        """
        row = (
            connection.execute(
                text(
                    "SELECT i.receipt_id,i.principal_id,i.channel,i.source_id,i.external_id,"
                    "i.body_sha256,i.sequence,i.state,i.history_delete_by,"
                    "coalesce(i.receipt->>'receivedAt',i.receipt->>'recordedAt') AS received_at,"
                    "i.receipt->'typeRef' AS type_ref,p.body->>'kind' AS message_kind,"
                    "EXISTS(SELECT FROM control.recovery_retention_records r "
                    "WHERE r.record_kind='inbox' AND r.record_id=i.receipt_id) AS first_bound "
                    "FROM control.inbox i LEFT JOIN payload.deliveries p ON p.id=i.receipt_id "
                    "WHERE i.receipt_id=:id"
                ),
                {"id": receipt_id},
            )
            .mappings()
            .one()
        )
        quota = connection.info.get(QUOTA_CAPTURE)
        quota_change = quota.storage_change_id() if quota is not None else None
        values: dict[str, Any] = {
            "receiptId": str(row["receipt_id"]),
            "principalId": str(row["principal_id"]),
            "channel": row["channel"],
            "bodySha256": row["body_sha256"],
            "receiptSequence": int(row["sequence"]),
            "receivedAt": row["received_at"],
            "historyDeleteBy": _utc(row["history_delete_by"]),
            "state": row["state"],
            "safety": safety,
            "firstBoundRecordId": str(row["receipt_id"]) if row["first_bound"] else None,
            "quotaChangeId": None if quota_change is None else str(quota_change),
            "queue": observe_queue(
                connection, row["principal_id"], "inbox", queue_delta(operation)
            ),
        }
        if row["channel"] == "event":
            values |= {
                "sourceSha256": publisher_digest(row["source_id"]),
                "eventSha256": publisher_digest(row["external_id"]),
                "typeSha256": publisher_digest(row["type_ref"]),
            }
        else:
            values |= {
                "senderAgentId": row["source_id"],
                "messageId": row["external_id"],
                "messageKind": row["message_kind"],
            }
        try:
            return InboxReceiptState.model_validate(values)
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def publish_receipt(self, receipt_id: UUID) -> None:
        """Publish a receipt's committed delivery relays after the owning commit.

        Called before a receipt is acknowledged or returned again (V1-V4).
        It only reports the historical commit: it never re-admits the receipt,
        reruns a handler or moves a queue slot.
        """
        self.store.delivery_changes.publish_scope("inbox", receipt_id)

    def read_owner_receipt(
        self, identity: AuthenticatedIdentity, command_id: UUID
    ) -> dict[str, Any]:
        """Read only the submitter's receipt or an authorised owner's peer receipt."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.authorize(
                    connection, identity.principal_id, "owner:records:read", identity.receiver_id
                )
                rows = (
                    connection.execute(
                        text(
                            "SELECT receipt_id,receipt FROM control.inbox WHERE channel='message' "
                            "AND external_id=:command LIMIT 2"
                        ),
                        {"command": str(command_id)},
                    )
                    .mappings()
                    .all()
                )
                # Principal-scoped IDs can collide. An ambiguous owner lookup must
                # not accidentally select another submitter's receipt.
                if len(rows) != 1:
                    raise ServiceFault("not_found", 404)
                # V5: a receipt is shown only after its delivery terminal is
                # published; a pending, gapped or unadopted receipt is denied.
                self.store.delivery_changes.require_published(
                    connection, "inbox", rows[0]["receipt_id"]
                )
                return dict(rows[0]["receipt"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def read_peer_receipt(
        self, identity: AuthenticatedIdentity, command_id: UUID
    ) -> dict[str, Any]:
        """Read only a message receipt of the calling peer; it tells nothing about the work.

        Another peer's identifier has the same answer as an unknown one.
        """
        from mycelial.services.peer_access import require_peer

        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, "peer:task:read")
                row = (
                    connection.execute(
                        text(
                            "SELECT receipt_id,receipt FROM control.inbox WHERE channel='message' "
                            "AND principal_id=:principal AND source_id=:sender "
                            "AND external_id=:command"
                        ),
                        {
                            "principal": identity.principal_id,
                            "sender": str(sender),
                            "command": str(command_id),
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise ServiceFault("not_found", 404)
                # V5: a receipt is shown only after its delivery terminal is published.
                self.store.delivery_changes.require_published(
                    connection, "inbox", row["receipt_id"]
                )
                return dict(row["receipt"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None


def _utc(value: datetime) -> str:
    """Render a committed database instant as an explicit UTC clock."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def reserve_queue(
    connection: Connection, principal: UUID, queue: Literal["inbox", "outbox"]
) -> None:
    """Reserve bounded outstanding rows under the shared storage lock."""
    connection.execute(
        text(
            "INSERT INTO control.delivery_publishers(principal_id) VALUES (:id) "
            "ON CONFLICT DO NOTHING"
        ),
        {"id": principal},
    )
    if queue not in {"inbox", "outbox"}:
        raise ValueError("invalid_queue")
    increments = {
        "inbox": int(queue == "inbox"),
        "outbox": int(queue == "outbox"),
        "principal": principal,
    }
    accepted = connection.execute(
        text(
            "UPDATE control.delivery_usage SET inbox=inbox+:inbox,outbox=outbox+:outbox "
            "WHERE singleton AND inbox+:inbox<=10000 AND outbox+:outbox<=10000 RETURNING singleton"
        ),
        increments,
    ).scalar_one_or_none()
    publisher = connection.execute(
        text(
            "UPDATE control.delivery_publishers SET inbox=inbox+:inbox,outbox=outbox+:outbox "
            "WHERE principal_id=:principal AND inbox+:inbox<=1000 AND outbox+:outbox<=1000 "
            "RETURNING principal_id"
        ),
        increments,
    ).scalar_one_or_none()
    if accepted is None or publisher is None:
        raise ServiceFault("rate_limited", 429)
