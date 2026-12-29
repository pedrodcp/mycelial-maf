"""Replay deliveries: received receipts, outgoing messages and queue places.

A processed receipt stays processed. A claimed send without a signed receipt stays
uncertain, because a missing receipt never proves that nothing arrived.
"""

from __future__ import annotations

from collections.abc import Iterator
from functools import partial

from mycelial.services.recovery_delivery_change_types import InboxReceiptState, OutboxIntentState
from mycelial.services.recovery_journal import DeliveryChangeCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_row_replay import Row, RowReplay, intent_order, restore_conflict

_KEYS = {"inbox": ("receipt_id",), "outbox": ("intent_id",)}
_OUTBOX_RANK = {"pending": 0, "uncertain": 1, "recorded": 2}


def _inbox(row: Row | None, after: InboxReceiptState) -> Row:
    """Keep one receipt; a processed one never becomes pending again."""
    if row is None:
        row = {
            "receipt_id": after.receiptId,
            "principal_id": after.principalId,
            "channel": after.channel,
            # An event has only digests of its publisher's own names.
            "source_id": after.senderAgentId,
            "external_id": after.messageId,
            "body_sha256": after.bodySha256,
            "sequence": after.receiptSequence,
            "state": after.state,
            "claim_generation": None,
            "claim_until": None,
            "history_delete_by": after.historyDeleteBy,
            "disposition": after.disposition,
            "receipt": {
                "receiptId": after.receiptId,
                "bodySha256": after.bodySha256,
                "receivedAt": after.receivedAt,
                "receiptSequence": after.receiptSequence,
                "processingState": after.state,
            },
        }
    if (row["principal_id"], row["channel"], row["body_sha256"], row["sequence"]) != (
        after.principalId,
        after.channel,
        after.bodySha256,
        after.receiptSequence,
    ):
        raise restore_conflict()
    if after.state == "processed" and row["state"] != "processed":
        row.update(state="processed", disposition=after.disposition)
        if isinstance(row["receipt"], dict):
            row["receipt"]["processingState"] = "processed"
    return row


def _outbox(row: Row | None, after: OutboxIntentState) -> Row:
    """Keep the newest attempt; only a signed receipt records a send."""
    if row is None:
        row = {
            "intent_id": after.intentId,
            "principal_id": after.principalId,
            "body_sha256": after.bodySha256,
            "state": "pending",
            "due_at": None,
            "claim_generation": None,
            "claim_until": None,
            "attempt_generation": 0,
            "collected_at": after.collectedAt,
            "history_delete_by": after.historyDeleteBy,
            "receipt": None,
        }
    if (row["principal_id"], row["body_sha256"]) != (after.principalId, after.bodySha256):
        raise restore_conflict()
    if _OUTBOX_RANK[row["state"]] > _OUTBOX_RANK[after.state] or (
        row["attempt_generation"] > after.attempt
    ):
        return row
    row.update(state=after.state, attempt_generation=after.attempt)
    if after.claim is not None:
        row.update(
            claim_generation=after.claim.coordinatorGeneration, claim_until=after.claim.claimUntil
        )
    if after.receipt is not None:
        receipt = after.receipt.model_dump() | {"state": "recorded"}
        held = row["receipt"]
        if held is not None and held.get("receiptId") != after.receipt.receiptId:
            raise restore_conflict()
        row["receipt"] = held or receipt
    return row


class DeliveryReplay(RowReplay):
    """Prepare delivery rows and queue places before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Apply each committed change to its row, and keep each place in the queue."""
        super().__init__(_KEYS)
        self._sequence = 0
        order = intent_order(snapshot)
        for signed in snapshot.suffix:
            self.guard()
            capsule = signed.record.data
            if signed.record.phase != "commit" or not isinstance(capsule, DeliveryChangeCapsule):
                continue
            position = order.get(str(signed.record.transactionId), signed.record.sequence)
            after = capsule.after
            if isinstance(after, InboxReceiptState):
                self._sequence = max(self._sequence, after.receiptSequence)
                self.add("inbox", (after.receiptId,), partial(_inbox, after=after), order=position)
            else:
                self.add("outbox", (after.intentId,), partial(_outbox, after=after), order=position)
        self.run(snapshot)
        # The replay releases no place that the baseline held. It adds one for each
        # new item that still waits.
        self._places: dict[str, dict[str, int]] = {}
        for family, row in super().additions():
            if row["state"] not in ("processed", "recorded"):
                held = self._places.setdefault(row["principal_id"], {"inbox": 0, "outbox": 0})
                held[family] += 1
        self._waiting = {
            queue: sum(held[queue] for held in self._places.values()) for queue in _KEYS
        }

    def project(self, family: str, row: Row) -> Row:
        """Return the replayed row; it sends and processes nothing."""
        if family == "delivery_usage":
            return {
                **row,
                "receipt_sequence": max(row["receipt_sequence"], self._sequence),
                **{queue: row[queue] + self._waiting[queue] for queue in _KEYS},
            }
        if family == "delivery_publishers":
            held = self._places.pop(row["principal_id"], None)
            return row if held is None else {**row, **{q: row[q] + held[q] for q in _KEYS}}
        return super().project(family, row)

    def additions(self) -> Iterator[tuple[str, Row]]:
        """Yield new items, and the queue row of each new publisher."""
        yield from super().additions()
        for principal in sorted(self._places):
            yield "delivery_publishers", {"principal_id": principal, **self._places[principal]}
