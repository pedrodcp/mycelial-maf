"""Retained-checkpoint lifecycle under session capture (ticket 47 WP4: K3, K4, K5).

K3: lazy checkpoint expiry is a denial only. It never consumes, deletes or
releases anything, needs no custody, and restore keeps the captured bound.
K4: a removal observation binds the committed creation and, when a K1
continuation consumed the checkpoint, that exact K1 terminal. W2 creations
cannot be published yet and stay owner-visible as pending.
K5: no source path deletes retained checkpoint, history, decision or evidence
metadata (decision 11).

The K1 relays are seeded through the WP0 types; WP2 implements their producer.
"""

from __future__ import annotations

import hashlib
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest
import rfc8785

from mycelial.services import recovery, recovery_worker_checkpoint
from mycelial.services.recovery_journal import (
    IntentRequest,
    SessionChangeCapsule,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointStateRemovedCapsule,
    worker_checkpoint_removal_transaction_id,
)
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.recovery_session_change_types import (
    CheckpointState,
    SessionChangePlan,
    continuation_change_key,
)
from mycelial.services.restore_checkpoint_projection import CheckpointReplay
from mycelial.services.restore_journal import _checkpoint_removal_parent, _continued_checkpoint
from mycelial.services.settings import ServiceFault
from tests.test_session_capture import (
    AUTHORITY,
    END,
    LATER,
    LATEST,
    NOW,
    PRODUCER_KEY,
    SERVICE,
    _capacity,
    _channel,
    _continuation,
    _evidence,
    _id,
    _plan,
)

STATE = "3" * 64
CREATION = "c" * 64
CONSUMPTION = "d" * 64


@dataclass
class _Facts:
    agent: str = field(default_factory=_id)
    checkpoint: str = field(default_factory=_id)
    job: str = field(default_factory=_id)


def _creation(facts: _Facts) -> WorkerCheckpointCreatedCapsule:
    return WorkerCheckpointCreatedCapsule.model_construct(
        kind="worker_checkpoint_created",
        providerAgentId=facts.agent,
        checkpointId=facts.checkpoint,
        jobId=facts.job,
        stateSha256=STATE,
        deleteBy=END,
        stateBytes=10,
    )


def _removal(facts: _Facts, consumption: str | None = None) -> WorkerCheckpointStateRemovedCapsule:
    return WorkerCheckpointStateRemovedCapsule(
        kind="worker_checkpoint_state_removed",
        intentHash="0" * 64,
        providerAgentId=facts.agent,
        checkpointId=facts.checkpoint,
        jobId=facts.job,
        creationRecordHash=CREATION,
        stateSha256=STATE,
        originalDeleteBy=END,
        deleteBy=LATER,
        removedAt=LATEST,
        payloadBytesReclaimed=10,
        consumptionRecordHash=consumption,
    )


def _continuation_plan(facts: _Facts, **changes: Any) -> SessionChangePlan:
    """A K1 plan that consumed the checkpoint, as WP2's producer will record it."""
    attempt = _id()
    bound = {
        "checkpointId": facts.checkpoint,
        "checkpointCreationRecordHash": CREATION,
        "stateSha256": STATE,
    }
    continuation = _continuation(facts.job, attempt, **(bound | changes))
    after = _channel(
        attemptId=attempt,
        jobState="starting",
        executionObservation="unknown",
        capacity=_capacity(0, 1, 1),
    )
    return _plan(
        "job_continued",
        None,
        changeId=str(continuation_change_key(facts.checkpoint)),
        subjectId=after.jobId,
        continuation=continuation,
    )


def _signed(data: Any, record_hash: str, *, service: str = SERVICE) -> Any:
    record = SimpleNamespace(
        producerServiceId=service,
        producerKeyId=PRODUCER_KEY,
        data=data,
        transactionId=str(uuid4()),
    )
    return SimpleNamespace(recordHash=record_hash, record=record)


def _ledger(*signed: Any) -> Any:
    return SimpleNamespace(
        transactions={
            str(index): SimpleNamespace(terminal=SimpleNamespace(signed=value))
            for index, value in enumerate(signed)
        }
    )


def _k1(facts: _Facts, **changes: Any) -> SessionChangeCapsule:
    return SessionChangeCapsule.model_construct(plan=_continuation_plan(facts, **changes))


# -- K4: the removal record and its journal joins -------------------------------------


def test_unconsumed_removal_record_keeps_the_ticket31_canonical_bytes() -> None:
    facts = _Facts()
    removal = _removal(facts)
    dumped = removal.model_dump(mode="json")
    assert "consumptionRecordHash" not in dumped
    legacy = {key: value for key, value in dumped.items() if key != "intentHash"}
    assert removal.transition_binding() == hashlib.sha256(rfc8785.dumps(legacy)).hexdigest()
    consumed = _removal(facts, CONSUMPTION)
    assert consumed.model_dump(mode="json")["consumptionRecordHash"] == CONSUMPTION
    # The consumption hash is part of the signed binding, not a free annotation.
    assert consumed.transition_binding() != removal.transition_binding()


def test_custodian_binds_a_removal_to_its_creation_and_consuming_continuation() -> None:
    facts = _Facts()
    creation = _signed(_creation(facts), CREATION)
    consumption = _signed(_k1(facts), CONSUMPTION)
    join = JournalCustodian._checkpoint_removal_parent
    # Unconsumed: the removal names no continuation, and may not invent one.
    join(_ledger(creation), _removal(facts), SERVICE, PRODUCER_KEY)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        join(_ledger(creation), _removal(facts, CONSUMPTION), SERVICE, PRODUCER_KEY)
    # Consumed by a committed K1: the removal must name that exact terminal.
    join(_ledger(creation, consumption), _removal(facts, CONSUMPTION), SERVICE, PRODUCER_KEY)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        join(_ledger(creation, consumption), _removal(facts), SERVICE, PRODUCER_KEY)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        join(_ledger(creation, consumption), _removal(facts, "e" * 64), SERVICE, PRODUCER_KEY)


@pytest.mark.parametrize("forged", ["producer", "creation", "state", "job", "two"])
def test_custodian_refuses_a_foreign_or_ambiguous_consumption(forged: str) -> None:
    facts = _Facts()
    creation = _signed(_creation(facts), CREATION)
    changes: dict[str, Any] = {}
    service = SERVICE
    extra: list[Any] = []
    capsule: SessionChangeCapsule
    if forged == "producer":
        service = str(uuid4())
    elif forged == "creation":
        changes = {"checkpointCreationRecordHash": "9" * 64}
    elif forged == "state":
        changes = {"stateSha256": "8" * 64}
    elif forged == "job":
        # The same checkpoint, but continued as if it belonged to another job.
        capsule = _k1(_Facts(agent=facts.agent, checkpoint=facts.checkpoint))
    else:
        extra = [_signed(_k1(facts), "f" * 64)]
    if forged != "job":
        capsule = _k1(facts, **changes)
    consumption = _signed(capsule, CONSUMPTION, service=service)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        JournalCustodian._checkpoint_removal_parent(
            _ledger(creation, consumption, *extra),
            _removal(facts, CONSUMPTION),
            SERVICE,
            PRODUCER_KEY,
        )


def test_custodian_refuses_a_continuation_after_the_state_removal() -> None:
    facts = _Facts()
    plan = _continuation_plan(facts)
    JournalCustodian._checkpoint_not_removed(_ledger(), plan)
    removal = _signed(_removal(facts), "b" * 64)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        JournalCustodian._checkpoint_not_removed(_ledger(removal), plan)
    # The chain check runs it too: with the previous job's committed stop and the
    # checkpoint's committed creation the K1 passes, until the removal commits.
    assert plan.continuation is not None
    stopped = SessionChangeCapsule.model_construct(
        after=_channel(
            jobId=facts.job,
            jobState="stopped",
            sessionState="revoked",
            revokedAt=LATER,
            stopEvidence=_evidence(),
        )
    )
    parents = (
        _signed(stopped, plan.continuation.previousStopRecordHash),
        _signed(_creation(facts), CREATION),
    )
    JournalCustodian._session_chain(_ledger(*parents), plan, None, SERVICE, PRODUCER_KEY)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        JournalCustodian._session_chain(
            _ledger(*parents, removal), plan, None, SERVICE, PRODUCER_KEY
        )
    removed = _ledger(removal)
    # Other checkpoints are unaffected.
    JournalCustodian._checkpoint_not_removed(removed, _continuation_plan(_Facts()))


def test_custodian_refuses_a_removal_of_a_session_created_checkpoint() -> None:
    # K4 gap (decision 19): a W2 ``checkpoint_saved`` creation has no removal
    # join yet, so its removal can never commit (fail-closed).
    facts = _Facts()
    saved = SessionChangeCapsule.model_construct(
        after=CheckpointState(
            checkpointId=facts.checkpoint,
            jobId=facts.job,
            taskId=_id(),
            generation=2,
            stateSha256=STATE,
            inputSha256="4" * 64,
            ledgerSha256="5" * 64,
            profileSha256="6" * 64,
            actionReceiptRefsSha256="8" * 64,
            createdAt=NOW,
            deleteBy=END,
            chargedBytes=10,
        )
    )
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        JournalCustodian._checkpoint_removal_parent(
            _ledger(_signed(saved, CREATION)), _removal(facts), SERVICE, PRODUCER_KEY
        )


def _restore_join(
    facts: _Facts, removal: WorkerCheckpointStateRemovedCapsule, consumptions: list[Any]
) -> None:
    record = SimpleNamespace(
        data=removal,
        transactionId=worker_checkpoint_removal_transaction_id(AUTHORITY, facts.checkpoint),
        producerServiceId=SERVICE,
        producerKeyId=PRODUCER_KEY,
    )
    intent = SimpleNamespace(record=SimpleNamespace(data=IntentRequest.model_construct()))
    creations = {facts.checkpoint: [_signed(_creation(facts), CREATION)]}
    _checkpoint_removal_parent(
        AUTHORITY,
        cast(Any, intent),
        cast(Any, record),
        cast(Any, creations),
        cast(Any, {facts.checkpoint: consumptions} if consumptions else {}),
    )


def test_restore_reader_requires_the_same_consumption_binding() -> None:
    facts = _Facts()
    consumption = _signed(_k1(facts), CONSUMPTION)
    _restore_join(facts, _removal(facts), [])
    _restore_join(facts, _removal(facts, CONSUMPTION), [consumption])
    for removal, consumed in (
        (_removal(facts), [consumption]),
        (_removal(facts, CONSUMPTION), []),
        (_removal(facts, "e" * 64), [consumption]),
        (_removal(facts, CONSUMPTION), [consumption, consumption]),
        (_removal(facts, CONSUMPTION), [_signed(_k1(facts), CONSUMPTION, service=_id())]),
    ):
        with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
            _restore_join(facts, removal, consumed)


def test_restore_reader_refuses_a_continuation_after_the_state_removal() -> None:
    facts = _Facts()
    record = SimpleNamespace(data=_k1(facts))
    assert _continued_checkpoint(cast(Any, record), set()) == facts.checkpoint
    assert _continued_checkpoint(cast(Any, SimpleNamespace(data=_removal(facts))), set()) is None
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _continued_checkpoint(cast(Any, record), {facts.checkpoint})


# -- K4: the source publisher ------------------------------------------------------


@dataclass
class _Mappings:
    rows: list[dict[str, Any]]

    def __iter__(self) -> Any:
        return iter(self.rows)

    def one_or_none(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None


@dataclass
class _Rows:
    value: Any = None
    rows: list[dict[str, Any]] = field(default_factory=list)

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Mappings:
        return _Mappings(self.rows)


@dataclass
class _Connection:
    answers: dict[str, Any] = field(default_factory=dict)
    statements: list[str] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = " ".join(str(statement).split())
        self.statements.append(sql)
        for fragment, answer in self.answers.items():
            if fragment in sql:
                return answer if isinstance(answer, _Rows) else _Rows(answer)
        return _Rows()


@dataclass
class _Session:
    """The WP0 ``store.session`` surface the removal publisher reads."""

    relays: list[Any]
    published: list[UUID] = field(default_factory=list)
    keys: list[UUID] = field(default_factory=list)
    failure: ServiceFault | None = None

    def relay(self, connection: Any, key: UUID) -> Any:
        self.keys.append(key)
        return self.relays[0] if len(self.relays) == 1 else self.relays.pop(0)

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        if self.failure is not None:
            raise self.failure
        self.published.append(key)


def _store(connection: _Connection, session: _Session) -> Any:
    @contextmanager
    def begin() -> Any:
        yield connection

    pools = SimpleNamespace(ordinary=SimpleNamespace(begin=begin))
    return SimpleNamespace(pools=pools, session=session)


def _k1_relay(facts: _Facts, *, published: bool, **changes: Any) -> Any:
    capsule = SimpleNamespace(plan=_continuation_plan(facts, **changes))
    terminal = SimpleNamespace(recordHash=CONSUMPTION) if published else None
    return SimpleNamespace(capsule=capsule, terminal=terminal)


def test_consumption_is_read_by_the_frozen_k1_key_and_needs_no_custody() -> None:
    facts = _Facts()
    checkpoint = UUID(facts.checkpoint)
    connection = _Connection({"SELECT consumed": False})
    session = _Session([None])
    assert (
        recovery_worker_checkpoint._consumption_hash(_store(connection, session), checkpoint)
        is None
    )
    assert session.keys == [uuid5(checkpoint, "continuation")]
    assert session.published == []
    session = _Session([_k1_relay(facts, published=True)])
    connection = _Connection({"SELECT consumed": True})
    store = _store(connection, session)
    assert recovery_worker_checkpoint._consumption_hash(store, checkpoint) == CONSUMPTION
    # Reading never writes: the consumption flag and K1 history are evidence only.
    assert all(sql.startswith("SELECT") for sql in connection.statements)


def test_a_pending_continuation_is_published_once_before_the_removal() -> None:
    facts = _Facts()
    checkpoint = UUID(facts.checkpoint)
    pending, done = _k1_relay(facts, published=False), _k1_relay(facts, published=True)
    session = _Session([pending, done])
    store = _store(_Connection({"SELECT consumed": True}), session)
    assert recovery_worker_checkpoint._consumption_hash(store, checkpoint) == CONSUMPTION
    assert session.published == [continuation_change_key(checkpoint)]
    # Exact retry after publication reuses the committed terminal; nothing reruns.
    session.relays, session.published = [done], []
    assert recovery_worker_checkpoint._consumption_hash(store, checkpoint) == CONSUMPTION
    assert session.published == []


def test_unavailable_custody_keeps_a_consumed_removal_pending() -> None:
    facts = _Facts()
    checkpoint = UUID(facts.checkpoint)
    session = _Session(
        [_k1_relay(facts, published=False)], failure=ServiceFault("journal_unavailable")
    )
    connection = _Connection({"SELECT consumed": True})
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        recovery_worker_checkpoint._consumption_hash(_store(connection, session), checkpoint)
    assert all(sql.startswith("SELECT") for sql in connection.statements)
    # A publication that leaves no terminal stays explicitly pending.
    pending = _k1_relay(facts, published=False)
    session = _Session([pending, pending])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        recovery_worker_checkpoint._consumption_hash(
            _store(_Connection({"SELECT consumed": True}), session), checkpoint
        )


@pytest.mark.parametrize("case", ["consumed_without_k1", "k1_unconsumed", "foreign", "missing"])
def test_conflicting_consumption_evidence_is_refused(case: str) -> None:
    facts = _Facts()
    checkpoint = UUID(facts.checkpoint)
    consumed: Any = True
    relay: Any = _k1_relay(facts, published=True)
    if case == "consumed_without_k1":
        relay = None
    elif case == "k1_unconsumed":
        consumed = False
    elif case == "foreign":
        relay = _k1_relay(_Facts(job=facts.job), published=True)
    else:
        consumed = None
    store = _store(_Connection({"SELECT consumed": consumed}), _Session([relay]))
    with pytest.raises(ServiceFault, match="^checkpoint_evidence_conflict$"):
        recovery_worker_checkpoint._consumption_hash(store, checkpoint)


@dataclass
class _Client:
    """Record the generic removal intent and terminal; optionally fail like an outage."""

    calls: list[tuple[str, Any]]
    failure: Exception | None = None

    def __enter__(self) -> _Client:
        if self.failure is not None:
            raise self.failure
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def reserve_intent(self, request: IntentRequest) -> Any:
        self.calls.append(("intent", request))
        return SimpleNamespace(
            recordHash="1" * 64,
            transactionId=request.transactionId,
            bindingSha256=request.bindingSha256,
        )

    def commit_intent(self, intent: Any, capsule: Any) -> Any:
        self.calls.append(("commit", capsule))
        return SimpleNamespace(
            recordHash="2" * 64,
            transactionId=intent.transactionId,
            bindingSha256=intent.bindingSha256,
            model_dump_json=lambda: "{}",
        )


def _publish(
    monkeypatch: pytest.MonkeyPatch,
    facts: _Facts,
    *,
    consumption: str | None,
    failure: Exception | None = None,
    published: bool = False,
) -> tuple[list[tuple[str, Any]], _Connection]:
    calls: list[tuple[str, Any]] = []
    profile = SimpleNamespace(
        path=Path("/unused"), value=SimpleNamespace(authorityRef=AUTHORITY), sha256="p" * 64
    )
    relay = SimpleNamespace(cap=_creation(facts), terminal=SimpleNamespace(recordHash=CREATION))
    connection = _Connection({"recovery_worker_checkpoint_removals": 1 if published else None})
    module = recovery_worker_checkpoint
    monkeypatch.setattr(module, "publish_checkpoint", lambda store, checkpoint: None)
    monkeypatch.setattr(module, "_relay", lambda connection, checkpoint: relay)
    monkeypatch.setattr(module, "_verify", lambda profile, relay: None)
    monkeypatch.setattr(module, "_consumption_hash", lambda store, checkpoint: consumption)
    monkeypatch.setattr(module, "JournalClient", lambda path: _Client(calls, failure))
    monkeypatch.setattr(module, "verify_append_receipt", lambda value, receipt: None)
    monkeypatch.setattr(module, "work_capture_profile", lambda store, connection: profile)
    monkeypatch.setattr(module, "bind_quota_owner", lambda *args: None)
    monkeypatch.setattr(module, "charge", lambda *args, **kwargs: None)
    row = {
        "checkpoint_id": UUID(facts.checkpoint),
        "delete_by": datetime.fromisoformat(LATER),
        "removed_at": datetime.fromisoformat(LATEST),
        "payload_bytes_reclaimed": 10,
    }
    module._publish_removal(_store(connection, _Session([])), cast(Any, profile), row)
    return calls, connection


def test_removal_publication_binds_the_consuming_continuation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = _Facts()
    calls, connection = _publish(monkeypatch, facts, consumption=CONSUMPTION)
    (_, intent), (_, removal) = calls
    assert intent.scopes == ["deletion"]
    assert intent.transactionId == worker_checkpoint_removal_transaction_id(
        AUTHORITY, facts.checkpoint
    )
    assert removal.consumptionRecordHash == CONSUMPTION
    assert removal.creationRecordHash == CREATION
    assert intent.bindingSha256 == removal.transition_binding()
    # The original bound and the observed earlier bound are both retained.
    assert (removal.originalDeleteBy, removal.deleteBy) == (END, "2026-11-22T13:00:00Z")
    assert any(
        "INSERT INTO control.recovery_worker_checkpoint_removals" in s
        for s in connection.statements
    )
    calls, _ = _publish(monkeypatch, facts, consumption=None)
    assert "consumptionRecordHash" not in calls[1][1].model_dump(mode="json")


def test_removal_publication_outage_and_exact_retry_change_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = _Facts()
    with pytest.raises(OSError):
        _publish(monkeypatch, facts, consumption=CONSUMPTION, failure=OSError("custody down"))
    first, _ = _publish(monkeypatch, facts, consumption=CONSUMPTION)
    retried, connection = _publish(monkeypatch, facts, consumption=CONSUMPTION, published=True)
    # The retry reserves the same transaction and binding, and records no second marker.
    assert [value.model_dump() for _, value in retried] == [
        value.model_dump() for _, value in first
    ]
    assert not any("INSERT" in sql for sql in connection.statements)


def test_session_created_checkpoint_removals_stay_pending_and_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = recovery_worker_checkpoint
    connection = _Connection({"recovery_session_changes s": True})
    store = _store(connection, _Session([]))
    monkeypatch.setattr(module, "require_work_profile", lambda store, connection: True)
    monkeypatch.setattr(module, "work_capture_profile", lambda store, connection: None)
    # No ticket 31 candidates, but a W2 checkpoint's state was removed: never healthy.
    assert module.checkpoint_removals_pending(store) is True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        module.publish_checkpoint_removals(store)
    assert not any(sql.startswith(("INSERT", "UPDATE", "DELETE")) for sql in connection.statements)
    quiet = _Connection({"recovery_session_changes s": False})
    assert module.checkpoint_removals_pending(_store(quiet, _Session([]))) is False
    module.publish_checkpoint_removals(_store(quiet, _Session([])))


# -- K3: lazy checkpoint expiry is a denial only -----------------------------------


def _launch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    delete_by: datetime,
    source_bound: datetime,
    content: bytes | None = b"state",
) -> tuple[recovery.CheckpointLaunch, _Connection, dict[str, Any]]:
    task_id, job_id, holder, checkpoint = uuid4(), uuid4(), uuid4(), uuid4()
    job = {
        "state": "stopped",
        "jobId": str(job_id),
        "agentId": "agent",
        "generation": 1,
        "supervisorEvidenceRef": {"artifactId": str(uuid4())},
    }
    old = {
        "job_id": job_id,
        "task_id": task_id,
        "holder": holder,
        "session_active": False,
        "job": job,
        "session": {"state": "revoked"},
    }
    evidence = {
        "jobId": job["jobId"],
        "agentId": "agent",
        "generation": 1,
        "supervisorId": str(holder),
        "state": "stopped",
    }
    retained = {
        "checkpoint_id": checkpoint,
        "consumed": False,
        "task_id": task_id,
        "job_id": job_id,
        "content": content,
        "delete_by": delete_by,
        "record": {"createdAt": NOW},
        "source_ids": [],
    }
    connection = _Connection(
        {
            "FROM control.worker_jobs": _Rows(rows=[old]),
            "FROM control.worker_evidence": evidence,
            "FROM control.worker_checkpoints c": _Rows(rows=[retained]),
        }
    )
    for name in ("validate_record", "require_not_quarantined", "require_checkpoint_publication"):
        monkeypatch.setattr(recovery, name, lambda *args: None)

    def ledger(*args: Any) -> Any:
        raise ServiceFault("expiry_guard_passed")

    workers = SimpleNamespace(output_expiry=lambda *args: source_bound)
    owner = SimpleNamespace(enabled=lambda: None, store=None, workers=workers, ledger=ledger)
    profile = SimpleNamespace(reference=lambda: {"sha256": "6" * 64})
    launch = recovery.CheckpointLaunch(cast(Any, owner), checkpoint, cast(Any, profile))
    return launch, connection, {"task_id": task_id}


PAST = datetime.now(UTC) - timedelta(seconds=1)
FUTURE = datetime.now(UTC) + timedelta(hours=1)


@pytest.mark.parametrize(
    ("delete_by", "source_bound", "content"),
    [
        # ``delete_by`` elapsed, including a bound shortened by the v0025 trigger.
        (PAST, FUTURE, b"state"),
        # The inherited ``output_expiry`` source bound elapsed first.
        (FUTURE, PAST, b"state"),
        # K5: the payload is gone but the retained metadata still denies.
        (FUTURE, FUTURE, None),
    ],
)
def test_expired_checkpoint_is_refused_without_consuming_or_custody(
    monkeypatch: pytest.MonkeyPatch,
    delete_by: datetime,
    source_bound: datetime,
    content: bytes | None,
) -> None:
    def outage(*args: Any, **kwargs: Any) -> Any:
        raise ServiceFault("journal_unavailable")

    # Expiry needs no custody: an outage changes neither the denial nor its code.
    monkeypatch.setattr("mycelial.services.recovery_journal.JournalClient", outage)
    launch, connection, task = _launch(
        monkeypatch, delete_by=delete_by, source_bound=source_bound, content=content
    )
    with pytest.raises(ServiceFault, match="^checkpoint_unavailable$"):
        launch.validate(cast(Any, connection), task, cast(Any, None))
    # Expiry is a denial only: no consumption, deletion, archive or capacity change.
    assert all(sql.startswith("SELECT") for sql in connection.statements)


def test_unexpired_checkpoint_passes_the_expiry_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    launch, connection, task = _launch(monkeypatch, delete_by=FUTURE, source_bound=FUTURE)
    with pytest.raises(ServiceFault, match="^expiry_guard_passed$"):
        launch.validate(cast(Any, connection), task, cast(Any, None))


def test_restore_keeps_the_captured_bound_and_only_shortens_it() -> None:
    replay = object.__new__(CheckpointReplay)
    identifier = _id()
    replay._removed = {identifier: LATER}
    replay._checkpoints = {}
    later = {"checkpoint_id": identifier, "delete_by": END}
    earlier = {"checkpoint_id": identifier, "delete_by": NOW}
    unknown = {"checkpoint_id": identifier, "delete_by": None}
    assert replay.project("worker_checkpoints", later)["delete_by"] == LATER
    assert replay.project("worker_checkpoints", earlier)["delete_by"] == NOW
    assert replay.project("worker_checkpoints", unknown)["delete_by"] == LATER
    untouched = {"checkpoint_id": _id(), "delete_by": END}
    assert replay.project("worker_checkpoints", untouched) == untouched


# -- K5: no deletion transition for retained metadata (decision 11) ----------------

RETAINED = ("worker_checkpoints", "worker_history", "recovery_decisions", "worker_evidence")
SOURCE = Path(__file__).resolve().parents[1] / "src" / "mycelial"


def test_no_source_path_deletes_retained_checkpoint_metadata() -> None:
    """Decision 11: no DELETE or TRUNCATE of the four retained metadata tables exists.

    The scan covers every Python module and migration (and so every SQL function
    and trigger body) under ``src/mycelial``. Payload cleanup deletes only
    ``payload.worker_checkpoints``, the saved state bytes.
    """
    tables = "|".join(RETAINED)
    destructive = re.compile(
        rf"\b(?:DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+(?:ONLY\s+)?control\.(?:{tables})\b",
        re.IGNORECASE,
    )
    payload = re.compile(r"\bDELETE\s+FROM\s+payload\.worker_checkpoints\b", re.IGNORECASE)
    # The pattern itself catches each destructive form it must refuse.
    for sample in RETAINED:
        assert destructive.search(f"delete from control.{sample}")  # noqa: S608 -- regex sample.
        assert destructive.search(f"TRUNCATE TABLE ONLY control.{sample}")
    assert not destructive.search("DELETE FROM control.recovery_worker_checkpoints")
    files = sorted(SOURCE.rglob("*.py"))
    assert len(files) > 100
    hits = [str(path) for path in files if destructive.search(path.read_text(encoding="utf-8"))]
    assert hits == []
    assert any(payload.search(path.read_text(encoding="utf-8")) for path in files)


def test_runtime_role_has_no_delete_privilege_on_retained_metadata() -> None:
    from mycelial.services.operator import grant_runtime

    statements: list[str] = []
    preparer = SimpleNamespace(quote=lambda value: f'"{value}"')
    connection = SimpleNamespace(
        dialect=SimpleNamespace(identifier_preparer=preparer),
        exec_driver_sql=statements.append,
        execute=lambda statement: _Rows("agent"),
    )
    grant_runtime(cast(Any, connection), "runtime")
    named = [
        statement
        for statement in statements
        if statement.startswith("GRANT")
        and re.search(rf"\bcontrol\.(?:{'|'.join(RETAINED)})\b", statement)
    ]
    assert len(named) >= len(RETAINED)
    for statement in named:
        privileges = statement.split(" ON ", 1)[0]
        assert not re.search(r"\b(DELETE|TRUNCATE|ALL)\b", privileges), statement


# -- WP0 API addition: SessionCapture.relay ------------------------------------------


def test_session_relay_lookup_is_inactive_legacy_safe_and_denies_a_gap() -> None:
    from tests.test_session_capture import _capture
    from tests.test_session_capture import _Connection as _Recorder

    key = uuid4()
    assert _capture(None).relay(cast(Any, _Recorder()), key) is None
    capture = _capture("/nonexistent/session-profile.json")
    relay: Any = SimpleNamespace(terminal=None)
    vars(capture).update(_load_exact=lambda connection, wanted: (None, relay))
    assert capture.relay(cast(Any, _Recorder()), key) is relay
    vars(capture).update(_load_exact=lambda connection, wanted: None)
    assert capture.relay(cast(Any, _Recorder()), key) is None

    def gapped(connection: Any, wanted: UUID) -> Any:
        raise ServiceFault("journal_capture_pending")

    vars(capture).update(_load_exact=gapped)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.relay(cast(Any, _Recorder()), key)
