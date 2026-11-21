"""Commit authenticated receipts independently of later business decisions.

Owner and peer event ingress require exact registered source/type grants.
Peer events additionally require fresh online membership; message ingress is an
internal boundary for the owning work consumer.
No receipt in this module asserts acceptance, execution, or stopping.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.event_configuration_retention import EventSourceRetention
from mycelial.services.history_retention import pin_history
from mycelial.services.peer_access import require_peer
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

if TYPE_CHECKING:
    from mycelial.services.authority import LiveAuthority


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
                )
            actual = RecordAdmission("inbox", result["receiptId"], admission.binding)
            publish_records(self.store, (actual,))
            with self.store.pools.ordinary.begin() as connection:
                authorize(connection)
                require_record(self.store, connection, "inbox", result["receiptId"])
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
    ) -> dict[str, Any]:
        """Record WorkStore's validated transaction without exposing a generic wire bypass.

        Content-bearing kinds additionally require the exact immutable request
        payload/disclosure association or input-transfer binding written by WorkStore
        in this transaction. This method does not create acceptance or authority.
        """
        return self._receive_peer_message(
            connection, identity, content, safety=safety, validated_work=True
        )

    def _receive_peer_message(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
        validated_work: bool = False,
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
    ) -> dict[str, Any]:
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
                    "SELECT body_sha256,receipt FROM control.inbox WHERE principal_id=:principal "
                    "AND channel=:channel AND source_id=:source AND external_id=:external"
                ),
                key,
            )
            .mappings()
            .one_or_none()
        )
        if existing is not None:
            if existing["body_sha256"] != digest:
                raise ServiceFault("conflict", 409)
            if not safety:
                self.store.require_quota_publication(connection)
            return dict(existing["receipt"])
        receipt_id = UUID(
            self.admission(connection, identity, channel, source, external_id, digest).key
        )
        bind_quota_owner(connection, receipt_id, digest)
        collected = datetime.now(UTC)
        now = collected.isoformat().replace("+00:00", "Z")
        sequence = connection.execute(
            text(
                "UPDATE control.delivery_usage SET receipt_sequence=receipt_sequence+1 "
                "WHERE singleton RETURNING receipt_sequence"
            )
        ).scalar_one()
        if channel == "event":
            receipt: dict[str, Any] = {
                "receiptId": str(receipt_id),
                "eventRef": {"sourceId": source, "eventId": external_id},
                "typeRef": body["typeRef"],
                "bodySha256": digest,
                "receivedAt": now,
                "receiptSequence": sequence,
                "processingState": "pending",
            }
        else:
            receipt = {
                "receiptId": str(receipt_id),
                "commandId": external_id,
                "bodySha256": digest,
                "recordedAt": now,
                "state": "recorded",
                "statusPath": f"/v1/agents/{identity.receiver_id}/receipts/{external_id}",
            }
        metadata: dict[str, Any] = {
            **key,
            "principal": str(identity.principal_id),
            "sha256": digest,
            "receipt": receipt,
        }
        encoded = rfc8785.dumps(body)
        charge(connection, len(rfc8785.dumps(metadata)) + 512, len(encoded), safety=safety)
        if not safety:
            reserve_queue(connection, identity.principal_id, "inbox")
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
        first_until = complete_record(
            self.store, connection, "inbox", str(receipt_id), encoded, metadata, until=history_until
        )
        if first_until is not None:
            history_until = min(history_until, first_until)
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
        connection.execute(text("SELECT pg_notify('mycelial_delivery','')"))
        return receipt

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
                            "SELECT receipt FROM control.inbox WHERE channel='message' "
                            "AND external_id=:command LIMIT 2"
                        ),
                        {"command": str(command_id)},
                    )
                    .scalars()
                    .all()
                )
                # Principal-scoped IDs can collide. An ambiguous owner lookup must
                # not accidentally select another submitter's receipt.
                if len(rows) != 1:
                    raise ServiceFault("not_found", 404)
                return dict(rows[0])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None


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
