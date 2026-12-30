"""The search by identity must find the same records as a walk over all records."""

from __future__ import annotations

import random
import re
from pathlib import Path
from typing import Any, get_args
from uuid import uuid4

import pytest
from pydantic import BaseModel

from mycelial.services import recovery_journal_custodian
from mycelial.services.recovery_journal import (
    AuthorityRef,
    EntityRef,
    FenceCapsule,
    IntentRequest,
    JournalRecord,
    SignedRecord,
)
from mycelial.services.recovery_journal_ledger import (
    Entries,
    StoredEntry,
    Transaction,
    Transactions,
    identities,
    identity_key,
)

AGENT, SERVICE, STREAM = str(uuid4()), str(uuid4()), str(uuid4())
HOLDERS = [str(uuid4()) for _ in range(3)]


def _entry(sequence: int, transaction: str, holder: str, intent_hash: str | None) -> StoredEntry:
    change: dict[str, Any] = {
        "kind": "coordinator_fenced",
        "beforeGeneration": sequence,
        "afterGeneration": sequence + 1,
        "holderId": holder,
    }
    entities = [EntityRef(family="coordinator", id=AGENT)]
    data = (
        IntentRequest(
            transactionId=transaction,
            bindingSha256="b" * 64,
            scopes=["fencing"],
            entities=entities,
        )
        if intent_hash is None
        else FenceCapsule(intentHash=intent_hash, **change)
    )
    record = JournalRecord(
        authorityRef=AuthorityRef(kind="agent", id=AGENT),
        streamId=STREAM,
        epoch=1,
        sequence=sequence,
        previousHash="0" * 64,
        keyId="record-1",
        transactionId=transaction,
        producerServiceId=SERVICE,
        producerKeyId="producer-1",
        phase="intent" if intent_hash is None else "commit",
        scopes=["fencing"],
        entities=entities,
        bindingSha256="b" * 64,
        data=data,
    )
    return StoredEntry(
        signed=SignedRecord(record=record, signature="A" * 88, recordHash=f"{sequence:064x}")
    )


def _history(entries: Entries, transactions: Transactions) -> list[str]:
    """Interleave six transactions; the last two stay open."""
    names = [str(uuid4()) for _ in range(6)]
    order = [(0, 0), (1, 0), (0, 1), (2, 0), (3, 0), (2, 1), (1, 1), (4, 0), (3, 1), (5, 0)]
    intents: dict[int, str] = {}
    for sequence, (number, phase) in enumerate(order, start=1):
        entry = _entry(
            sequence, names[number], HOLDERS[number % 3], intents[number] if phase else None
        )
        entries.append(entry)
        if phase:
            transactions.finish(names[number], entry)
        else:
            intents[number] = entry.signed.recordHash
            transactions.begin(names[number], entry)
    return names


def test_the_index_agrees_with_a_walk_over_all_records() -> None:
    entries, transactions = Entries(), Transactions()
    names = _history(entries, transactions)
    everything = [transactions[name] for name in names]
    for key in [*HOLDERS, *names, AGENT, SERVICE, str(uuid4())]:
        expected = [
            value
            for value in everything
            if any(
                key in entry.signed.record.data.model_dump_json()
                for entry in (value.intent, value.terminal)
                if entry is not None
            )
        ]
        assert transactions.naming(key) == expected
    # Two identities of one transaction give it one time.
    assert transactions.naming(HOLDERS[0], names[0]) == [everything[0], everything[3]]
    assert [name for name, _ in transactions.open()] == names[4:]
    assert transactions.unresolved == 2
    for entry in entries:
        assert entries.by_hash(entry.signed.recordHash) == entry
        assert entries.hash_at(entry.signed.record.sequence) == entry.signed.recordHash
    assert entries.by_hash("f" * 64) is None
    transactions.abort(names[5])
    assert names[5] not in transactions and transactions.naming(names[5]) == []


def _walked_complete_at(transactions: list[Transaction], head: int) -> tuple[int, int]:
    """Calculate the complete prefix as version one of the custodian did, with a full walk."""
    spans = [
        (
            value.intent.signed.record.sequence,
            value.terminal.signed.record.sequence if value.terminal is not None else None,
        )
        for value in transactions
        if value.intent.signed.record.sequence <= head
    ]
    waiting = [start for start, end in spans if end is None or end > head]
    cut = min(waiting, default=head + 1)
    for start, end in reversed(spans):
        if start < cut and (end is None or end >= cut):
            cut = start
    return cut - 1, len(waiting)


@pytest.mark.parametrize("seed", range(20))
def test_completeness_agrees_with_a_full_walk(seed: int) -> None:
    chance = random.Random(seed)  # noqa: S311 -- repeatable test order.
    transactions = Transactions()
    order: list[str] = []
    waiting: list[tuple[str, str]] = []
    for sequence in range(1, 41):
        if waiting and chance.random() < 0.5:
            name, intent_hash = waiting.pop(chance.randrange(len(waiting)))
            transactions.finish(name, _entry(sequence, name, HOLDERS[0], intent_hash))
        else:
            name = str(uuid4())
            entry = _entry(sequence, name, HOLDERS[0], None)
            transactions.begin(name, entry)
            waiting.append((name, entry.signed.recordHash))
            order.append(name)
    everything = [transactions[name] for name in order]
    for head in range(1, 41):
        assert transactions.complete_at(head) == _walked_complete_at(everything, head)


def _models(annotation: Any, found: set[type[BaseModel]]) -> set[type[BaseModel]]:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        if annotation not in found:
            found.add(annotation)
            for item in annotation.model_fields.values():
                _models(item.annotation, found)
    for argument in get_args(annotation):
        _models(argument, found)
    return found


def test_no_record_type_can_hide_an_identity_from_the_index() -> None:
    models = _models(JournalRecord.model_fields["data"].annotation, set())
    assert len(models) > 100
    for model in models:
        for name, item in model.model_fields.items():
            assert item.exclude is not True, (model, name)


def test_a_rule_cannot_walk_over_the_live_transactions_only() -> None:
    source = Path(recovery_journal_custodian.__file__).read_text()
    assert not re.search(r"transactions\.(values|items|keys)\(|transactions\._", source)
    assert not hasattr(Transactions, "values") and not hasattr(Transactions, "__iter__")


def test_only_an_identity_can_be_searched() -> None:
    with pytest.raises(ValueError, match="UUID"):
        identity_key("not-an-identity")
    entry = _entry(1, str(uuid4()), HOLDERS[0], None)
    assert identity_key(AGENT) in identities(entry)
