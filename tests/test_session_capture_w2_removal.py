"""Publish the state removal of a continued job's checkpoint (ticket 47 K4, decision 40).

A continued job saves its checkpoint as one W2 ``checkpoint_saved`` session
change. Its state removal binds that exact published creation, the signing
agent and the reclaimed byte count from the signed ``CheckpointState``, plus
the K1 terminal when a later continuation consumed it (decision 20). The
custodian, the restore reader and the source publisher all refuse a forged
creation or consumption. Payload cleanup never waits for any of it.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid5

import pytest
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from mycelial.services import recovery, recovery_continued_jobs, recovery_worker_checkpoint
from mycelial.services.recovery_journal import (
    AuthorityRef,
    IntentRequest,
    SessionChangeCapsule,
    WorkerCheckpointStateRemovedCapsule,
    checkpoint_creation_id,
    worker_checkpoint_removal_transaction_id,
)
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.recovery_session_change_types import (
    CHECKPOINT_CONTROL_BYTES,
    CheckpointState,
    JobRootLink,
    continuation_change_key,
)
from mycelial.services.restore_journal import _checkpoint_removal_parent
from mycelial.services.settings import ServiceFault
from tests.test_session_capture import END, LATER, LATEST, NOW, PRODUCER_KEY, SERVICE, _id, _plan
from tests.test_session_capture_checkpoint_lifecycle import (
    CONSUMPTION,
    CREATION,
    STATE,
    _Client,
    _creation,
    _Facts,
    _k1,
    _k1_relay,
    _removal,
    _Rows,
)

STATE_BYTES = 10
REFS_SHA256 = recovery_continued_jobs._hash([])


def _saved_state(facts: _Facts, **changes: Any) -> CheckpointState:
    """The signed W2 state, with the decision 40 removal facts bound."""
    values: dict[str, Any] = {
        "checkpointId": facts.checkpoint,
        "jobId": facts.job,
        "taskId": _id(),
        "generation": 2,
        "stateSha256": STATE,
        "inputSha256": "4" * 64,
        "ledgerSha256": "5" * 64,
        "profileSha256": "6" * 64,
        "actionReceiptRefsSha256": REFS_SHA256,
        "createdAt": NOW,
        "deleteBy": END,
        "chargedBytes": CHECKPOINT_CONTROL_BYTES + STATE_BYTES,
        "stateBytes": STATE_BYTES,
        "providerAgentId": facts.agent,
    }
    return CheckpointState.model_validate(values | changes)


def _legacy_state(facts: _Facts) -> CheckpointState:
    """A W2 state without the removal facts (before decision 40)."""
    return _saved_state(facts, stateBytes=None, providerAgentId=None)


def _saved(
    facts: _Facts, state: CheckpointState | None = None, operation: str = "checkpoint_saved"
) -> SessionChangeCapsule:
    plan = _plan(
        "checkpoint_saved",
        None,
        subjectId=facts.checkpoint,
        changeId=str(uuid5(UUID(facts.checkpoint), "checkpoint_saved")),
    )
    if operation != "checkpoint_saved":
        plan = plan.model_copy(update={"operation": operation})
    return SessionChangeCapsule.model_construct(
        kind="session_changed",
        intentHash="7" * 64,
        plan=plan,
        after=state if state is not None else _saved_state(facts),
    )


def _authority(facts: _Facts) -> AuthorityRef:
    return AuthorityRef(kind="agent", id=facts.agent)


def _signed(
    data: Any, record_hash: str, facts: _Facts, *, service: str = SERVICE, agent: str | None = None
) -> Any:
    record = SimpleNamespace(
        producerServiceId=service,
        producerKeyId=PRODUCER_KEY,
        authorityRef=AuthorityRef(kind="agent", id=agent or facts.agent),
        data=data,
    )
    return SimpleNamespace(recordHash=record_hash, record=record)


def _ledger(*signed: Any) -> Any:
    return SimpleNamespace(
        transactions={
            str(index): SimpleNamespace(terminal=SimpleNamespace(signed=value))
            for index, value in enumerate(signed)
        }
    )


# -- Types: the removal facts the W2 record binds -----------------------------------------


def test_checkpoint_state_removal_facts_are_optional_paired_and_match_the_charge() -> None:
    facts = _Facts()
    legacy = _legacy_state(facts).model_dump(mode="json")
    # Omitted when unset, so a state without them keeps its canonical bytes.
    assert "stateBytes" not in legacy and "providerAgentId" not in legacy
    bound = _saved_state(facts).model_dump(mode="json")
    assert (bound["stateBytes"], bound["providerAgentId"]) == (STATE_BYTES, facts.agent)
    for forged in (
        {"chargedBytes": CHECKPOINT_CONTROL_BYTES + STATE_BYTES + 1},
        {"chargedBytes": STATE_BYTES},
        {"stateBytes": None},
        {"providerAgentId": None},
        {"stateBytes": 0, "chargedBytes": CHECKPOINT_CONTROL_BYTES},
        {"providerAgentId": "not-a-uuid"},
    ):
        with pytest.raises(ValidationError):
            _saved_state(facts, **forged)


def test_a_removal_joins_a_saved_creation_with_ticket31_exactness() -> None:
    facts = _Facts()
    assert _removal(facts).matches_saved(_saved(facts))
    tampered: list[dict[str, Any]] = [
        {"providerAgentId": _id()},
        {"jobId": _id()},
        {"stateSha256": "9" * 64},
        {"deleteBy": LATEST},
        {"stateBytes": STATE_BYTES + 1, "chargedBytes": CHECKPOINT_CONTROL_BYTES + 11},
    ]
    for change in tampered:
        assert not _removal(facts).matches_saved(_saved(facts, _saved_state(facts, **change)))
    # A state without the decision 40 facts never joins (fail closed).
    assert not _removal(facts).matches_saved(_saved(facts, _legacy_state(facts)))
    # Another operation or another checkpoint's change never joins.
    assert not _removal(facts).matches_saved(_saved(facts, operation="job_continued"))
    other = _Facts(agent=facts.agent, job=facts.job)
    assert not _removal(facts).matches_saved(_saved(other, _saved_state(facts)))


def test_checkpoint_creation_id_counts_both_creation_kinds_only() -> None:
    facts = _Facts()
    assert checkpoint_creation_id(_creation(facts)) == facts.checkpoint
    assert checkpoint_creation_id(_saved(facts)) == facts.checkpoint
    assert checkpoint_creation_id(_k1(facts)) is None
    assert checkpoint_creation_id(_removal(facts)) is None


# -- Custodian join -----------------------------------------------------------------------


def _custodian(*signed: Any, removal: WorkerCheckpointStateRemovedCapsule) -> None:
    JournalCustodian._checkpoint_removal_parent(_ledger(*signed), removal, SERVICE, PRODUCER_KEY)


def test_custodian_joins_a_w2_removal_and_its_consuming_continuation() -> None:
    facts = _Facts()
    creation = _signed(_saved(facts), CREATION, facts)
    _custodian(creation, removal=_removal(facts))
    consumption = _signed(_k1(facts), CONSUMPTION, facts)
    _custodian(creation, consumption, removal=_removal(facts, CONSUMPTION))
    # K1 rule (decision 20) holds for W2 creations too.
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian(creation, consumption, removal=_removal(facts))
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian(creation, removal=_removal(facts, CONSUMPTION))


@pytest.mark.parametrize(
    "forged", ["hash", "producer", "authority", "legacy", "bytes", "both", "twice", "operation"]
)
def test_custodian_refuses_a_forged_w2_creation(forged: str) -> None:
    facts = _Facts()
    removal = _removal(facts)
    signed: list[Any] = []
    if forged == "hash":
        signed = [_signed(_saved(facts), "e" * 64, facts)]
    elif forged == "producer":
        signed = [_signed(_saved(facts), CREATION, facts, service=_id())]
    elif forged == "authority":
        # Signed for another agent, though its state names the removal's agent.
        signed = [_signed(_saved(facts), CREATION, facts, agent=_id())]
    elif forged == "legacy":
        signed = [_signed(_saved(facts, _legacy_state(facts)), CREATION, facts)]
    elif forged == "bytes":
        removal = removal.model_copy(update={"payloadBytesReclaimed": STATE_BYTES + 1})
        signed = [_signed(_saved(facts), CREATION, facts)]
    elif forged == "both":
        # A ticket 31 and a W2 creation of one checkpoint are ambiguous.
        signed = [
            _signed(_creation(facts), CREATION, facts),
            _signed(_saved(facts), "e" * 64, facts),
        ]
    elif forged == "twice":
        signed = [_signed(_saved(facts), CREATION, facts), _signed(_saved(facts), "e" * 64, facts)]
    else:
        signed = [_signed(_saved(facts, operation="session_replaced"), CREATION, facts)]
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian(*signed, removal=removal)


def test_custodian_refuses_a_forged_consumption_of_a_w2_checkpoint() -> None:
    facts = _Facts()
    creation = _signed(_saved(facts), CREATION, facts)
    for consumption in (
        _signed(_k1(facts), CONSUMPTION, facts, service=_id()),
        _signed(_k1(facts, checkpointCreationRecordHash="9" * 64), CONSUMPTION, facts),
        _signed(_k1(_Facts(agent=facts.agent, checkpoint=facts.checkpoint)), CONSUMPTION, facts),
    ):
        with pytest.raises(ServiceFault, match="^journal_conflict$"):
            _custodian(creation, consumption, removal=_removal(facts, CONSUMPTION))


# -- Restore reader join ------------------------------------------------------------------


def _restore(
    facts: _Facts,
    removal: WorkerCheckpointStateRemovedCapsule,
    creations: list[Any],
    consumptions: list[Any] | None = None,
    *,
    authority: AuthorityRef | None = None,
) -> None:
    stream = authority or _authority(facts)
    record = SimpleNamespace(
        data=removal,
        transactionId=worker_checkpoint_removal_transaction_id(stream, facts.checkpoint),
        producerServiceId=SERVICE,
        producerKeyId=PRODUCER_KEY,
        authorityRef=stream,
    )
    intent = SimpleNamespace(record=SimpleNamespace(data=IntentRequest.model_construct()))
    _checkpoint_removal_parent(
        stream,
        cast(Any, intent),
        cast(Any, record),
        cast(Any, {facts.checkpoint: creations}),
        cast(Any, {facts.checkpoint: consumptions} if consumptions else {}),
    )


def test_restore_reader_joins_a_w2_removal_and_its_consumption() -> None:
    facts = _Facts()
    creation = _signed(_saved(facts), CREATION, facts)
    _restore(facts, _removal(facts), [creation])
    consumption = _signed(_k1(facts), CONSUMPTION, facts)
    _restore(facts, _removal(facts, CONSUMPTION), [creation], [consumption])
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _restore(facts, _removal(facts), [creation], [consumption])


def test_restore_reader_refuses_a_forged_w2_creation() -> None:
    facts = _Facts()
    removal = _removal(facts)
    for creations in (
        [_signed(_saved(facts), "e" * 64, facts)],
        [_signed(_saved(facts), CREATION, facts, service=_id())],
        [_signed(_saved(facts), CREATION, facts, agent=_id())],
        [_signed(_saved(facts, _legacy_state(facts)), CREATION, facts)],
        [_signed(_saved(facts), CREATION, facts), _signed(_saved(facts), CREATION, facts)],
        [_signed(_saved(facts, operation="job_finished"), CREATION, facts)],
    ):
        with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
            _restore(facts, removal, creations)
    # A stream of another agent cannot carry this agent's W2 removal.
    other = AuthorityRef(kind="agent", id=_id())
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _restore(
            facts,
            removal,
            [_signed(_saved(facts), CREATION, facts, agent=other.id)],
            authority=other,
        )


# -- Source publisher ---------------------------------------------------------------------


@dataclass
class _Mappings:
    rows: list[dict[str, Any]]

    def __iter__(self) -> Any:
        return iter(self.rows)

    def one_or_none(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None

    def one(self) -> dict[str, Any]:
        (row,) = self.rows
        return row


@dataclass
class _Connection:
    """Answer the publisher's reads by SQL fragment; optionally fail the marker insert."""

    answers: dict[str, Any]
    statements: list[str] = field(default_factory=list)
    fail_insert: bool = False

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(statement).split())
        self.statements.append(sql)
        if self.fail_insert and sql.startswith("INSERT"):
            self.fail_insert = False
            raise OperationalError(sql, {}, Exception("connection lost"))
        for fragment, answer in self.answers.items():
            if fragment in sql:
                if isinstance(answer, list):
                    return SimpleNamespace(
                        mappings=lambda rows=answer: _Mappings(rows),
                        scalar_one_or_none=lambda: None,
                    )
                return _Rows(answer)
        return SimpleNamespace(
            mappings=lambda: _Mappings([]), scalar_one_or_none=lambda: None, scalar_one=lambda: None
        )


@dataclass
class _Session:
    """The ``store.session`` surface read by the W2 creation and K1 lookups."""

    relays_by_key: dict[UUID, Any]
    published: list[UUID] = field(default_factory=list)
    failure: Exception | None = None

    def relay(self, connection: Any, key: UUID) -> Any:
        return self.relays_by_key.get(key)

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        if self.failure is not None:
            raise self.failure
        self.published.append(key)
        relay = self.relays_by_key.get(key)
        if relay is not None and relay.terminal is None:
            relay.terminal = SimpleNamespace(recordHash=relay.published_hash)

    def pending(self, connection: Any, family: str, subject: UUID) -> bool:
        return any(
            relay.terminal is None for relay in self.relays(connection, cast(Any, family), subject)
        )

    def relays(self, connection: Any, family: str, subject: UUID) -> list[Any]:
        return [
            relay
            for relay in self.relays_by_key.values()
            if relay.capsule.plan.family == family and relay.capsule.plan.subjectId == str(subject)
        ]


def _w2_relay(facts: _Facts, *, published: bool, state: CheckpointState | None = None) -> Any:
    terminal = SimpleNamespace(recordHash=CREATION) if published else None
    return SimpleNamespace(capsule=_saved(facts, state), terminal=terminal, published_hash=CREATION)


def _metadata_row(facts: _Facts, state: CheckpointState) -> dict[str, Any]:
    """The retained control row after payload removal (K5: metadata outlives state)."""
    return {
        "checkpoint_id": UUID(facts.checkpoint),
        "job_id": UUID(facts.job),
        "task_id": UUID(state.taskId),
        "input_sha256": state.inputSha256,
        "ledger_sha256": state.ledgerSha256,
        "profile_sha256": state.profileSha256,
        "delete_by": datetime.fromisoformat(LATER),
        "consumed": state.consumed,
        "content": None,
        "record": {
            "checkpointId": facts.checkpoint,
            "jobId": facts.job,
            "stateSha256": state.stateSha256,
            "createdAt": state.createdAt,
            "actionReceiptRefs": [],
        },
    }


@dataclass
class _Harness:
    facts: _Facts
    session: _Session
    connection: _Connection
    calls: list[tuple[str, Any]]
    store: Any
    profile: Any


def _harness(
    monkeypatch: pytest.MonkeyPatch,
    *,
    creation: Any = None,
    consumed: bool = False,
    reclaimed: int = STATE_BYTES,
    marker: bool = False,
    failure: Exception | None = None,
    profile_agent: str | None = None,
    facts: _Facts | None = None,
) -> _Harness:
    facts = facts or _Facts()
    if creation is None:
        creation = _w2_relay(facts, published=False)
    relays: dict[UUID, Any] = {}
    if creation is not False:
        relays[uuid5(UUID(facts.checkpoint), "checkpoint_saved")] = creation
    if consumed:
        relays[continuation_change_key(facts.checkpoint)] = _k1_relay(facts, published=True)
    session = _Session(relays)
    state = creation.capsule.after if creation is not False else _saved_state(facts)
    candidate = {
        "checkpoint_id": UUID(facts.checkpoint),
        "delete_by": datetime.fromisoformat(LATER),
        "removed_at": datetime.fromisoformat(LATEST),
        "payload_bytes_reclaimed": reclaimed,
    }
    connection = _Connection(
        {
            "FROM control.retention_removals m": [candidate],
            "SELECT consumed FROM control.worker_checkpoints": consumed,
            "LEFT JOIN payload.worker_checkpoints": [_metadata_row(facts, state)],
            "SELECT 1 FROM control.recovery_worker_checkpoint_removals": 1 if marker else None,
        }
    )
    calls: list[tuple[str, Any]] = []
    authority = AuthorityRef(kind="agent", id=profile_agent or facts.agent)
    profile = SimpleNamespace(
        path=Path("/unused"), value=SimpleNamespace(authorityRef=authority), sha256="p" * 64
    )
    module = recovery_worker_checkpoint
    monkeypatch.setattr(module, "require_work_profile", lambda store, connection: True)
    monkeypatch.setattr(module, "work_capture_profile", lambda store, connection: profile)
    monkeypatch.setattr(module, "JournalClient", lambda path: _Client(calls, failure))
    monkeypatch.setattr(module, "verify_append_receipt", lambda value, receipt: None)
    monkeypatch.setattr(module, "bind_quota_owner", lambda *args: None)
    monkeypatch.setattr(module, "charge", lambda *args, **kwargs: None)

    @contextmanager
    def begin() -> Any:
        yield connection

    store = SimpleNamespace(
        pools=SimpleNamespace(ordinary=SimpleNamespace(begin=begin)), session=session
    )
    return _Harness(facts, session, connection, calls, store, profile)


def _inserted(harness: _Harness) -> int:
    return sum(
        sql.startswith("INSERT INTO control.recovery_worker_checkpoint_removals")
        for sql in harness.connection.statements
    )


def test_w2_removal_is_published_after_its_creation_and_bound_to_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    module = recovery_worker_checkpoint
    assert module.checkpoint_removals_pending(h.store) is True
    module.publish_checkpoint_removals(h.store)
    # The pending W2 creation is published first, from its relay only.
    assert h.session.published == [uuid5(UUID(h.facts.checkpoint), "checkpoint_saved")]
    (_, intent), (_, removal) = h.calls
    assert intent.scopes == ["deletion"]
    assert intent.transactionId == worker_checkpoint_removal_transaction_id(
        _authority(h.facts), h.facts.checkpoint
    )
    assert intent.bindingSha256 == removal.transition_binding()
    assert removal.creationRecordHash == CREATION
    assert removal.providerAgentId == h.facts.agent
    assert removal.payloadBytesReclaimed == STATE_BYTES
    assert (removal.originalDeleteBy, removal.deleteBy) == (END, LATER)
    assert removal.consumptionRecordHash is None
    assert removal.matches_saved(_saved(h.facts))
    assert _inserted(h) == 1
    # Only the marker is written: no state, consumption or capacity changes.
    writes = [sql for sql in h.connection.statements if not sql.startswith("SELECT")]
    assert len(writes) == 1


def test_w2_checkpoint_consumed_by_k1_binds_the_continuation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = _Facts()
    h = _harness(monkeypatch, facts=facts, creation=_w2_relay(facts, published=True), consumed=True)
    recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    (_, _), (_, removal) = h.calls
    assert removal.consumptionRecordHash == CONSUMPTION
    assert h.session.published == []
    k1 = _k1_relay(facts, published=True).capsule.plan.continuation
    assert removal.matches_consumption(k1)


def test_custody_outage_keeps_a_w2_removal_pending_without_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The creation cannot be published: the removal is never attempted.
    h = _harness(monkeypatch)
    h.session.failure = ServiceFault("journal_unavailable")
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    assert h.calls == [] and _inserted(h) == 0
    assert recovery_worker_checkpoint.checkpoint_removals_pending(h.store) is True
    # Custody is down when the removal itself is reserved.
    facts = _Facts()
    h = _harness(
        monkeypatch,
        facts=facts,
        creation=_w2_relay(facts, published=True),
        failure=OSError("down"),
    )
    row = h.connection.answers["FROM control.retention_removals m"][0]
    with pytest.raises(OSError):
        recovery_worker_checkpoint._publish_removal(h.store, h.profile, row)
    assert _inserted(h) == 0


def test_interrupted_publication_retries_the_same_record_and_marks_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = _Facts()
    h = _harness(monkeypatch, facts=facts, creation=_w2_relay(facts, published=True))
    h.connection.fail_insert = True
    # Custody committed, but the local marker insert was lost.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    first = [value.model_dump() for _, value in h.calls]
    assert _inserted(h) == 1  # attempted, rolled back by the failure
    h.calls.clear()
    recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    # The exact retry reserves the same transaction and binding.
    assert [value.model_dump() for _, value in h.calls] == first
    # With the marker retained, a later retry records no second marker.
    retried = _harness(
        monkeypatch, facts=facts, creation=_w2_relay(facts, published=True), marker=True
    )
    recovery_worker_checkpoint.publish_checkpoint_removals(retried.store)
    assert [value.model_dump() for _, value in retried.calls] == first
    assert _inserted(retried) == 0


@pytest.mark.parametrize("forged", ["legacy", "agent", "bytes", "operation", "missing"])
def test_forged_w2_creation_evidence_stays_pending(
    monkeypatch: pytest.MonkeyPatch, forged: str
) -> None:
    facts = _Facts()
    options: dict[str, Any] = {"facts": facts}
    if forged == "legacy":
        options["creation"] = _w2_relay(facts, published=True, state=_legacy_state(facts))
    elif forged == "agent":
        options["profile_agent"] = _id()
    elif forged == "bytes":
        options["reclaimed"] = STATE_BYTES + 1
    elif forged == "operation":
        relay = _w2_relay(facts, published=True)
        relay.capsule = _saved(facts, operation="job_continued")
        options["creation"] = relay
    else:
        options["creation"] = False
    h = _harness(monkeypatch, **options)
    expected = (
        "checkpoint_capture_required" if forged == "missing" else "checkpoint_evidence_conflict"
    )
    row = h.connection.answers["FROM control.retention_removals m"][0]
    with pytest.raises(ServiceFault, match=f"^{expected}$"):
        recovery_worker_checkpoint._publish_removal(h.store, h.profile, row)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    assert h.calls == [] and _inserted(h) == 0


def test_forged_consumption_of_a_w2_checkpoint_stays_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = _Facts()
    h = _harness(monkeypatch, facts=facts, creation=_w2_relay(facts, published=True))
    # The consumed flag is set but no K1 relay exists under the frozen key.
    h.connection.answers["SELECT consumed FROM control.worker_checkpoints"] = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        recovery_worker_checkpoint.publish_checkpoint_removals(h.store)
    assert h.calls == [] and _inserted(h) == 0


def test_publish_checkpoint_publishes_a_w2_creation_through_its_session_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = uuid5(UUID(h.facts.checkpoint), "checkpoint_saved")
    recovery_worker_checkpoint.publish_checkpoint(h.store, UUID(h.facts.checkpoint))
    assert h.session.published == [key]
    # An exact retry of a published creation publishes nothing again.
    recovery_worker_checkpoint.publish_checkpoint(h.store, UUID(h.facts.checkpoint))
    assert h.session.published == [key]
    assert all(sql.startswith("SELECT") for sql in h.connection.statements)
    missing = _harness(monkeypatch, creation=False)
    with pytest.raises(ServiceFault, match="^checkpoint_capture_required$"):
        recovery_worker_checkpoint.publish_checkpoint(missing.store, UUID(missing.facts.checkpoint))


# -- W2 producer: binds the removal facts --------------------------------------------------


def test_w2_producer_binds_the_state_byte_count_and_provider_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.test_session_capture import _channel

    facts = _Facts()
    content = b'{"next":3}'
    state = _saved_state(
        facts,
        stateBytes=len(content),
        chargedBytes=CHECKPOINT_CONTROL_BYTES + len(content),
    )
    saved_row = _metadata_row(facts, state) | {"delete_by": datetime(2026, 11, 22, 15, tzinfo=UTC)}
    connection = _Connection(
        {
            "LEFT JOIN payload.worker_checkpoints": [],
            "SELECT * FROM control.worker_checkpoints": [saved_row],
        }
    )
    charges: list[tuple[int, int]] = []
    saved: list[Any] = []
    head = SimpleNamespace(capsule=SimpleNamespace(after=_channel(jobId=facts.job)))
    monkeypatch.setattr(recovery, "continued_head", lambda *args: head)
    monkeypatch.setattr(recovery, "verify_continued_row", lambda *args: None)
    monkeypatch.setattr(recovery, "check_disk", lambda *args, **kwargs: None)
    monkeypatch.setattr(recovery, "bind_change_quota", lambda *args: None)
    monkeypatch.setattr(recovery, "_insert_checkpoint", lambda *args: None)
    monkeypatch.setattr(
        recovery, "charge", lambda connection, control, payload: charges.append((control, payload))
    )
    session = SimpleNamespace(
        relays=lambda *args: [],
        prepare=lambda *args, **kwargs: "prepared",
        save=lambda connection, prepared, after: saved.append(after),
    )
    owner = SimpleNamespace(
        store=SimpleNamespace(session=session, settings=SimpleNamespace(instance_id=facts.agent))
    )
    root = JobRootLink(origin="job_continued", state="published", recordHash="c" * 64)
    chain = SimpleNamespace(link=lambda: (root, "c" * 64))
    snapshot = SimpleNamespace(
        record={"checkpointId": facts.checkpoint}, delete_by=None, handler_sha256="7" * 64
    )
    row = {"job_id": UUID(facts.job), "job": {"generation": 2}}
    recovery.ExecutionRecovery._continued_checkpoint(
        cast(Any, owner),
        cast(Any, connection),
        chain,
        row,
        {"record": {}},
        cast(Any, snapshot),
        content,
        {},
    )
    (after,) = saved
    assert isinstance(after, CheckpointState)
    assert after.stateBytes == len(content)
    assert after.providerAgentId == facts.agent
    assert after.chargedBytes == CHECKPOINT_CONTROL_BYTES + len(content)
    # Decision 53: the handler registration K1 must still match is bound too.
    assert after.handlerSha256 == "7" * 64
    assert charges == [(CHECKPOINT_CONTROL_BYTES, len(content))]
    # The state bytes themselves never enter the record.
    assert content.decode() not in after.model_dump_json()
