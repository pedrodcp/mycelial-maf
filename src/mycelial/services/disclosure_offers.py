"""Retain authenticated recipient preflights; receipts never replace online authority."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import DisclosureOffer, DisclosureRecipient
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.history_retention import pin_history, require_history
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

OFFER_BYTES = 65536


@dataclass(frozen=True)
class DisclosureAdmission:
    """Bind one fresh online check to an exact retained offer and authenticated sender."""

    receipt_id: UUID
    offer_sha256: str
    sender_id: UUID
    expires_at: datetime
    membership: MembershipPermit
    checked_at: float
    offer: DisclosureOffer = field(repr=False)


class DisclosureInbox:
    """Claim all original decisions using this recipient's own installed credentials."""

    def __init__(
        self,
        store: ControlStore,
        clients: Mapping[UUID, DisclosureClient],
        authority: LiveAuthority | None,
        outgoing_guard: Callable[[Connection], None] | None = None,
    ) -> None:
        """Use only finite operator-selected clients; received offers contain no endpoints."""
        self.store, self.authority = store, authority
        self.outgoing_guard = outgoing_guard
        self.recipient = DisclosureRecipient(UUID(store.settings.instance_id), clients)

    @staticmethod
    def _offer(content: bytes) -> tuple[DisclosureOffer, str]:
        if len(content) > OFFER_BYTES:
            raise ServiceFault("payload_too_large", 413)
        value = decode_body(content)
        validate_record("DisclosureOffer", value)
        encoded = rfc8785.dumps(value)
        if len(encoded) > OFFER_BYTES:
            raise ServiceFault("payload_too_large", 413)
        return DisclosureOffer(
            rfc8785.dumps(value["binding"]), rfc8785.dumps(value["decisions"])
        ), hashlib.sha256(encoded).hexdigest()

    def _membership(self, sender: UUID) -> MembershipPermit:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        return self.authority.verify(sender, UUID(self.store.settings.instance_id))

    def _current(self, connection: Connection, permit: MembershipPermit) -> None:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        self.authority.assert_current(connection, permit)
        if self.outgoing_guard is not None:
            self.outgoing_guard(connection)

    def _load(self, connection: Connection, receipt: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT c.*,p.offer FROM control.disclosure_offers c LEFT JOIN "
                    "payload.disclosure_offers p USING(receipt_id) WHERE receipt_id=:id"
                ),
                {"id": receipt},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        require_record(self.store, connection, "disclosure_offer", str(receipt))
        require_history(
            connection,
            row["received_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            until=row["expires_at"],
        )
        if row["offer"] is None:
            raise ServiceFault("content_expired", 410)
        if hashlib.sha256(rfc8785.dumps(row["offer"])).hexdigest() != row["offer_sha256"]:
            raise ServiceFault("disclosure_unavailable", 403)
        return dict(row)

    @staticmethod
    def _receipt(row: dict[str, Any]) -> dict[str, Any]:
        binding = row["offer"]["binding"]
        receipt = {
            key: binding[key]
            for key in ("actionId", "transferId", "senderAgentId", "recipientAgentId", "dataSha256")
        }
        receipt.update(
            receiptId=str(row["receipt_id"]),
            offerSha256=row["offer_sha256"],
            expiresAt=row["expires_at"].isoformat().replace("+00:00", "Z"),
        )
        validate_record("DisclosureOfferReceipt", receipt)
        return receipt

    def submit(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Reserve receipt history only after all original claims authorize retention."""
        offer, content_digest = self._offer(content)
        binding = offer.binding
        if binding["recipientAgentId"] != self.store.settings.instance_id:
            raise ServiceFault("forbidden", 403)
        identifier = record_id(
            "disclosure_offer",
            self.store.settings.instance_id,
            [binding["senderAgentId"], binding["actionId"]],
        )
        with self.store.pools.ordinary.begin() as connection:
            sender = require_peer(
                self.store,
                connection,
                identity,
                "peer:disclosure:request",
                agent=binding["senderAgentId"],
            )
            prior = (
                connection.execute(
                    text(
                        "SELECT receipt_id,offer_sha256 FROM control.disclosure_offers "
                        "WHERE sender_id=:sender AND action_id=:action"
                    ),
                    {"sender": sender, "action": UUID(binding["actionId"])},
                )
                .mappings()
                .one_or_none()
            )
            if prior is not None:
                if prior["offer_sha256"] != content_digest:
                    raise ServiceFault("conflict", 409)
                identifier = prior["receipt_id"]
        ends = self.recipient.claim(offer)
        permit = self._membership(sender)

        def authorize(connection: Connection) -> None:
            require_peer(
                self.store,
                connection,
                identity,
                "peer:disclosure:request",
                agent=binding["senderAgentId"],
            )
            self._current(connection, permit)

        records = (
            RecordAdmission(
                "disclosure_offer",
                str(identifier),
                content_digest,
                OFFER_BYTES,
                (ends,),
                offer.decisions,
            ),
        )
        prepare_records(self.store, records, authorize)
        # Capture can take time. The owning path makes fresh original claims afterward.
        result = self._submit(identity, content, identifier)
        actual = UUID(result["receiptId"])
        publish_records(
            self.store, (RecordAdmission("disclosure_offer", str(actual), content_digest),)
        )
        with self.store.pools.ordinary.begin() as connection:
            require_peer(
                self.store,
                connection,
                identity,
                "peer:disclosure:request",
                agent=binding["senderAgentId"],
            )
            return self._receipt(self._load(connection, actual))

    def _submit(
        self, identity: AuthenticatedIdentity, content: bytes, identifier: UUID
    ) -> dict[str, Any]:
        """Claim original retention authority before retaining a receipt; never refresh age."""
        offer, digest = self._offer(content)
        binding = offer.binding
        if binding["recipientAgentId"] != self.store.settings.instance_id:
            raise ServiceFault("forbidden", 403)
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(
                    self.store,
                    connection,
                    identity,
                    "peer:disclosure:request",
                    agent=binding["senderAgentId"],
                )
                existing = (
                    connection.execute(
                        text(
                            "SELECT receipt_id,offer_sha256 FROM control.disclosure_offers "
                            "WHERE sender_id=:sender AND action_id=:action"
                        ),
                        {"sender": sender, "action": UUID(binding["actionId"])},
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["offer_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    row = self._load(connection, existing["receipt_id"])
                else:
                    row = None
            # A partial set of claims conveys no receipt or permission. Repeating
            # the exact request safely resumes only idempotent original claims.
            checked_at = time.monotonic()
            ends = self.recipient.claim(offer)
            permit = self._membership(sender)
            with self.store.pools.ordinary.begin() as connection:
                require_peer(
                    self.store, connection, identity, "peer:disclosure:request", agent=str(sender)
                )
                self._current(connection, permit)
                if time.monotonic() - checked_at >= 5:
                    raise ServiceFault("authority_expired", 403)
                existing = (
                    connection.execute(
                        text(
                            "SELECT receipt_id,offer_sha256 FROM control.disclosure_offers "
                            "WHERE sender_id=:sender AND action_id=:action"
                        ),
                        {"sender": sender, "action": UUID(binding["actionId"])},
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["offer_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    row = self._load(connection, existing["receipt_id"])
                    ends = min(ends, row["expires_at"])
                else:
                    received_at = datetime.now(UTC)
                    row = {
                        "receipt_id": identifier,
                        "sender_id": sender,
                        "action_id": UUID(binding["actionId"]),
                        "offer_sha256": digest,
                        "expires_at": ends,
                        "offer": {"binding": binding, "decisions": offer.decisions},
                        "received_at": received_at,
                        "history_delete_by": pin_history(
                            connection, received_at, self.store.settings.history_retention_seconds
                        ),
                    }
                    first_until = complete_record(
                        self.store,
                        connection,
                        "disclosure_offer",
                        str(identifier),
                        rfc8785.dumps(row["offer"]),
                        offer.decisions,
                        until=min(ends, row["history_delete_by"]),
                    )
                    if first_until is not None:
                        row["history_delete_by"] = min(row["history_delete_by"], first_until)
                    bind_quota_owner(connection, uuid5(identifier, "disclosure-offer"), digest)
                    charge(connection, 2048, len(rfc8785.dumps(row["offer"])))
                    connection.execute(
                        text(
                            "INSERT INTO control.disclosure_offers(receipt_id,sender_id,action_id,"
                            "offer_sha256,expires_at,received_at,history_delete_by) "
                            "VALUES (:receipt_id,:sender_id,"
                            ":action_id,:offer_sha256,:expires_at,:received_at,:history_delete_by)"
                        ),
                        row,
                    )
                    connection.execute(
                        text(
                            "INSERT INTO payload.disclosure_offers VALUES "
                            "(:id,CAST(:offer AS jsonb))"
                        ),
                        {"id": row["receipt_id"], "offer": rfc8785.dumps(row["offer"]).decode()},
                    )
                if datetime.now(UTC) >= ends:
                    raise ServiceFault("authority_expired", 403)
                connection.execute(
                    text(
                        "UPDATE control.disclosure_offers SET expires_at=:ends WHERE receipt_id=:id"
                    ),
                    {"ends": ends, "id": row["receipt_id"]},
                )
                row["expires_at"] = ends
                return self._receipt(row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def authorize(
        self, identity: AuthenticatedIdentity, receipt: UUID, digest: str
    ) -> DisclosureAdmission:
        """Recheck every original online before a protected delivery transaction starts."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, "peer:message:deliver")
                row = self._load(connection, receipt)
                if row["sender_id"] != sender:
                    raise ServiceFault("not_found", 404)
                if row["offer"]["binding"]["dataSha256"] != digest:
                    raise ServiceFault("disclosure_binding_changed", 403)
                offer, _ = self._offer(rfc8785.dumps(row["offer"]))
            checked_at = time.monotonic()
            ends = min(row["expires_at"], self.recipient.verify(offer))
            membership = self._membership(sender)
            result = DisclosureAdmission(
                receipt, row["offer_sha256"], sender, ends, membership, checked_at, offer
            )
            with self.store.pools.ordinary.begin() as connection:
                self.assert_current(connection, identity, result)
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def assert_current(
        self, connection: Connection, identity: AuthenticatedIdentity, permit: DisclosureAdmission
    ) -> None:
        """Fence known local withdrawal/expiry under the caller's durable admission lock."""
        sender = require_peer(
            self.store, connection, identity, "peer:message:deliver", agent=str(permit.sender_id)
        )
        self._current(connection, permit.membership)
        row = self._load(connection, permit.receipt_id)
        if (
            time.monotonic() - permit.checked_at >= 5
            or row["sender_id"] != sender
            or row["offer_sha256"] != permit.offer_sha256
            or datetime.now(UTC) >= min(row["expires_at"], permit.expires_at)
        ):
            raise ServiceFault("disclosure_unavailable", 403)
