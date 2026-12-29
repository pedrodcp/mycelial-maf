"""Keep the ticket 47 review fixes fail-closed (code review C-1 to C-5).

- C-1 (decision 52): an exact retry whose only difference is the agent-wide
  capacity counters reuses its retained intent instead of conflicting, and
  records only the change's own capacity delta. Job-local drift still
  conflicts.
- C-2: ``worker_history`` is append-only in schema 80.
- C-3 (decision 53): a W2 checkpoint binds its handler registration digest
  and K1 refuses a continuation under a changed or missing registration.
- C-4: a mandatory change's reads run inside a savepoint, so a database error
  falls back to the gap instead of aborting the owning transaction.
- C-5: ``publish_due`` pages past relays that keep failing.
"""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection
from sqlalchemy.exc import OperationalError

from mycelial.services import recovery as recovery_module
from mycelial.services import recovery_session_changes as session_module
from mycelial.services.recovery_journal import (
    AppendReceipt,
    SessionChangeCapsule,
    SessionChangeIntent,
    TransactionState,
)
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    JobChannelState,
    JobRootLink,
    SessionChangePlan,
)
from mycelial.services.recovery_session_changes import (
    MAX_PUBLICATION_BATCH,
    PreparedSession,
    SessionCapture,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge as _store_charge
from tests.test_session_capture import (
    AUTHORITY,
    HASH,
    LATER,
    PRODUCER_KEY,
    SERVICE,
    STREAM,
    _capacity,
    _channel,
    _Connection,
    _continuation,
    _evidence,
    _id,
    _published,
)

# -- C-1: exact retry after interrupted owning SQL ----------------------------------


@dataclass
class _Custody:
    """An in-memory custodian: identical intents are idempotent, others conflict."""

    transactions: dict[str, tuple[SessionChangeIntent, AppendReceipt]] = field(default_factory=dict)
    committed: set[str] = field(default_factory=set)
    reads: int = 0

    def reserve(self, intent: SessionChangeIntent) -> AppendReceipt:
        existing = self.transactions.get(intent.transactionId)
        if existing is not None:
            if existing[0] != intent:
                raise ServiceFault("journal_conflict", 409)
            return existing[1]
        receipt = AppendReceipt(
            authorityRef=AUTHORITY,
            streamId=STREAM,
            epoch=1,
            transactionId=intent.transactionId,
            phase="intent",
            sequence=len(self.transactions) + 1,
            recordHash=f"{len(self.transactions) + 1:064x}",
            bindingSha256=intent.bindingSha256,
            keyId="record-1",
        )
        self.transactions[intent.transactionId] = (intent, receipt)
        return receipt

    def read(self, transaction: str) -> TransactionState:
        self.reads += 1
        existing = self.transactions.get(transaction)
        if existing is None:
            raise ServiceFault("journal_not_found", 404)
        intent, receipt = existing
        if transaction in self.committed:
            terminal = receipt.model_copy(update={"phase": "commit", "sequence": 99})
            return TransactionState(
                state="committed",
                intentReceipt=receipt,
                terminalReceipt=terminal,
                sessionPlan=intent.plan,
            )
        return TransactionState(
            state="pending", intentReceipt=receipt, terminalReceipt=None, sessionPlan=intent.plan
        )


@pytest.fixture
def custody(monkeypatch: pytest.MonkeyPatch) -> _Custody:
    """Replace the journal client and the storage charge of ``SessionCapture``."""
    state = _Custody()

    class Client:
        def __init__(self, path: Any, *, deadline: float | None = None) -> None:
            del path, deadline

        def __enter__(self) -> Client:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def reserve_session_change(self, intent: SessionChangeIntent) -> AppendReceipt:
            return state.reserve(intent)

        def read_transaction(self, transaction: str) -> TransactionState:
            return state.read(transaction)

    monkeypatch.setattr(session_module, "JournalClient", Client)
    monkeypatch.setattr("mycelial.services.store.charge", lambda *args, **kwargs: None)
    return state


def _profile() -> Any:
    value = SimpleNamespace(
        authorityRef=AUTHORITY,
        streamId=STREAM,
        epoch=1,
        identity_epoch=1,
        serviceId=SERVICE,
        keyId=PRODUCER_KEY,
    )
    return SimpleNamespace(path=Path("/custody.sock"), value=value, sha256="0" * 64)


def _session_capture(*, profile_error: Exception | None = None) -> SessionCapture:
    settings = SimpleNamespace(kind="agent", recovery_journal_profile="/profile.json")
    capture = SessionCapture(cast(Any, SimpleNamespace(settings=settings)))

    def profile(connection: Any, *, enrolled: bool = False) -> Any:
        if profile_error is not None:
            raise profile_error
        return _profile()

    vars(capture).update(
        _profile=profile,
        require=lambda connection, family, subject: None,
        _pending_count=lambda connection: 0,
    )
    return capture


def _saved_capsule(connection: _Connection) -> SessionChangeCapsule:
    inserts = [
        parameters
        for sql, parameters in connection.statements
        if "INSERT INTO control.recovery_session_changes" in sql
    ]
    assert len(inserts) == 1 and inserts[0] is not None
    return SessionChangeCapsule.model_validate(json.loads(inserts[0]["capsule"]))


def _gaps(connection: _Connection) -> list[Any]:
    return [
        parameters
        for sql, parameters in connection.statements
        if "INSERT INTO control.recovery_session_gaps" in sql
    ]


def _lost(running: Any) -> Any:
    return running.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "taskProgress": "recovering",
            "executionObservation": "unknown",
        }
    )


def test_interruption_retry_after_capacity_moved_reuses_its_intent_without_a_gap(
    custody: _Custody,
) -> None:
    capture = _session_capture()
    first = _channel(capacity=_capacity(1, 2, 2))
    subject, key = UUID(first.jobId), uuid4()
    root = _published("worker_launch")
    original = capture.prepare(
        cast(Connection, _Connection()),
        "job_interrupted",
        subject,
        key,
        first,
        root=root,
        parent_hash=HASH,
    )
    assert original is not None and original.receipt is not None
    # The owning SQL rolled back. Another job then launched and one finished.
    moved = first.model_copy(update={"capacity": _capacity(0, 3, 3)})
    connection = _Connection()
    retried = capture.prepare(
        cast(Connection, connection),
        "job_interrupted",
        subject,
        key,
        moved,
        root=root,
        parent_hash=HASH,
    )
    assert isinstance(retried, PreparedSession)
    assert retried.receipt == original.receipt and retried.plan == original.plan
    assert retried.observed_capacity == moved.capacity
    capture.save(cast(Connection, connection), retried, _lost(moved))
    assert _gaps(connection) == []
    capsule = _saved_capsule(connection)
    assert capsule.intentHash == original.receipt.recordHash
    # The record keeps the counters its intent observed and this change's own
    # (zero) delta: an interruption never releases a hold.
    assert capsule.plan.before == first
    assert isinstance(capsule.after, JobChannelState)
    assert capsule.after.capacity == first.capacity
    assert capsule.after == _lost(first)


def test_stop_retry_after_capacity_moved_records_only_its_own_release(
    custody: _Custody,
) -> None:
    capture = _session_capture()
    running = _channel(capacity=_capacity(1, 2, 2))
    subject, key = UUID(running.jobId), uuid4()
    capture.prepare(
        cast(Connection, _Connection()),
        "job_finished",
        subject,
        key,
        running,
        root=_published(),
        parent_hash=HASH,
    )
    moved = running.model_copy(update={"capacity": _capacity(4, 5, 5)})
    connection = _Connection()
    retried = capture.prepare(
        cast(Connection, connection),
        "job_finished",
        subject,
        key,
        moved,
        root=_published(),
        parent_hash=HASH,
    )
    assert retried is not None and retried.plan.before == running
    evidence = _evidence()
    stopped = moved.model_copy(
        update={
            "jobState": "stopped",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "stopEvidence": evidence,
            "capacity": _capacity(4, 4, 4),
        }
    )
    capture.save(cast(Connection, connection), retried, stopped)
    recorded = _saved_capsule(connection).after
    assert isinstance(recorded, JobChannelState) and recorded.capacity == _capacity(1, 1, 1)
    # A delta that releases more than this change's one hold is still refused.
    released_two = stopped.model_copy(update={"capacity": _capacity(4, 3, 3)})
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.save(cast(Connection, _Connection()), retried, released_two)


def test_continuation_retry_after_capacity_moved_reuses_its_intent(custody: _Custody) -> None:
    capture = _session_capture()
    previous, attempt = _id(), _id()
    facts = _continuation(previous, attempt, beforeCapacity=_capacity(2, 0, 0))
    subject, key = uuid4(), uuid4()
    original = capture.prepare(
        cast(Connection, _Connection()), "job_continued", subject, key, None, continuation=facts
    )
    moved = facts.model_copy(update={"beforeCapacity": _capacity(5, 1, 1)})
    retried = capture.prepare(
        cast(Connection, _Connection()), "job_continued", subject, key, None, continuation=moved
    )
    assert original is not None and retried is not None
    assert retried.plan == original.plan and retried.receipt == original.receipt
    assert retried.observed_capacity == _capacity(5, 1, 1)


def test_a_retry_whose_job_local_facts_moved_still_conflicts(custody: _Custody) -> None:
    capture = _session_capture()
    running = _channel()
    subject, key = UUID(running.jobId), uuid4()
    capture.prepare(
        cast(Connection, _Connection()),
        "job_finished",
        subject,
        key,
        running,
        root=_published(),
        parent_hash=HASH,
    )
    # A changed task (here its revision) is job-local: never rebased.
    changed = running.model_copy(update={"taskRevision": 6, "capacity": _capacity(3, 3, 3)})
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.prepare(
            cast(Connection, _Connection()),
            "job_finished",
            subject,
            key,
            changed,
            root=_published(),
            parent_hash=HASH,
        )
    # A mandatory change with the same drift records its gap instead.
    key = uuid4()
    root = _published("worker_launch")
    capture.prepare(
        cast(Connection, _Connection()),
        "job_interrupted",
        subject,
        key,
        running,
        root=root,
        parent_hash=HASH,
    )
    gapped = capture.prepare(
        cast(Connection, _Connection()),
        "job_interrupted",
        subject,
        key,
        changed,
        root=root,
        parent_hash=HASH,
    )
    assert gapped is not None and gapped.receipt is None and gapped.observed_capacity is None


def test_a_committed_retained_transaction_is_never_reused(custody: _Custody) -> None:
    capture = _session_capture()
    running = _channel()
    subject, key = UUID(running.jobId), uuid4()
    first = capture.prepare(
        cast(Connection, _Connection()),
        "job_finished",
        subject,
        key,
        running,
        root=_published(),
        parent_hash=HASH,
    )
    assert first is not None and first.receipt is not None
    custody.committed.add(first.receipt.transactionId)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.prepare(
            cast(Connection, _Connection()),
            "job_finished",
            subject,
            key,
            running.model_copy(update={"capacity": _capacity(3, 3, 3)}),
            root=_published(),
            parent_hash=HASH,
        )


# -- C-4: mandatory reads run in a savepoint ------------------------------------------


def test_a_mandatory_database_error_rolls_back_only_its_savepoint() -> None:
    error = OperationalError("SELECT", {}, Exception("connection reset"))
    capture = _session_capture(profile_error=error)
    running = _channel()
    connection = _Connection()
    uncaptured = JobRootLink(origin="worker_launch", state="uncaptured")
    prepared = capture.prepare(
        cast(Connection, connection),
        "job_interrupted",
        UUID(running.jobId),
        uuid4(),
        running,
        root=uncaptured,
    )
    assert prepared is not None and prepared.receipt is None and prepared.mandatory
    assert connection.savepoints == 1
    # An ordinary change takes no savepoint: its failure aborts its owner.
    ordinary = _Connection()
    with pytest.raises(OperationalError):
        capture.prepare(
            cast(Connection, ordinary),
            "job_finished",
            UUID(running.jobId),
            uuid4(),
            running,
            root=_published(),
            parent_hash=HASH,
        )
    assert ordinary.savepoints == 0


# -- C-5: publication pages past stuck relays ------------------------------------------


@dataclass
class _Relays:
    ordinals: list[int]
    queries: list[int] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(statement).split())
        values = parameters or {}
        if "recovery_session_gaps" in sql and "EXISTS" in sql:
            return SimpleNamespace(scalar_one=lambda: True)
        assert "terminal_receipt IS NULL" in sql and "ORDER BY ordinal" in sql
        after = int(values.get("after", 0)) if "ordinal > :after" in sql else 0
        self.queries.append(after)
        rows = [
            {"change_id": UUID(int=ordinal), "ordinal": ordinal}
            for ordinal in self.ordinals
            if ordinal > after
        ][: values["limit"]]
        return SimpleNamespace(
            mappings=lambda: SimpleNamespace(all=lambda: rows),
            scalars=lambda: SimpleNamespace(all=lambda: [row["change_id"] for row in rows]),
        )


def _publication_capture(relays: _Relays) -> SessionCapture:
    @contextmanager
    def begin() -> Any:
        yield relays

    pool = SimpleNamespace(begin=begin)
    settings = SimpleNamespace(kind="agent", recovery_journal_profile=None)
    return SessionCapture(
        cast(Any, SimpleNamespace(settings=settings, pools=SimpleNamespace(control=pool)))
    )


def test_sixteen_stuck_relays_do_not_block_the_seventeenth() -> None:
    relays = _Relays(list(range(1, MAX_PUBLICATION_BATCH + 2)))
    capture = _publication_capture(relays)
    attempted: list[int] = []

    def publish(key: UUID, *, deadline: float | None = None) -> None:
        attempted.append(key.int)
        if key.int <= MAX_PUBLICATION_BATCH:
            raise ServiceFault("journal_conflict", 409)

    vars(capture)["publish"] = publish
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.publish_due()
    assert attempted == list(range(1, MAX_PUBLICATION_BATCH + 2))
    assert relays.queries == [0, MAX_PUBLICATION_BATCH]


def test_publication_pages_are_bounded_per_call() -> None:
    relays = _Relays(list(range(1, 10_000)))
    capture = _publication_capture(relays)
    attempted: list[int] = []
    vars(capture)["publish"] = lambda key, *, deadline=None: attempted.append(key.int)
    capture.publish_due()
    assert len(relays.queries) == session_module.MAX_PUBLICATION_PAGES
    assert attempted == list(range(1, session_module.MAX_PUBLICATION_PAGES * 16 + 1))


# -- C-2: append-only job history ----------------------------------------------------


def test_schema_80_keeps_worker_history_append_only(monkeypatch: pytest.MonkeyPatch) -> None:
    from mycelial.services.migrations.versions import v0080_session_changes as migration

    statements: list[str] = []
    monkeypatch.setattr(migration, "op", SimpleNamespace(execute=statements.append))
    migration.upgrade()
    sql = " ".join(" ".join(statements).split())
    function = re.search(
        r"CREATE FUNCTION control\.retain_worker_history\(\) RETURNS trigger (.*?) END \$\$;", sql
    )
    assert function is not None
    # The guard refuses unconditionally: no row of the archive is ever exempt.
    body = function.group(1)
    assert "RAISE EXCEPTION 'captured_worker_history_retained'" in body
    assert " IF " not in body and "RETURN" not in body
    assert (
        "CREATE TRIGGER retain_worker_history BEFORE UPDATE OR DELETE ON control.worker_history "
        "FOR EACH ROW EXECUTE FUNCTION control.retain_worker_history();"
    ) in sql
    assert (
        "CREATE TRIGGER retain_worker_histories BEFORE TRUNCATE ON control.worker_history "
        "FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_history();"
    ) in sql
    assert "REVOKE ALL ON FUNCTION control.retain_worker_history() FROM PUBLIC;" in sql


# -- C-3: K1 requires the W2 handler registration ---------------------------------------


def _w2_row(handler_sha256: str | None) -> tuple[dict[str, Any], Any]:
    """A continued job's checkpoint row and its W2 creation state."""
    from mycelial.services import recovery_continued_jobs as continued

    row = {
        "checkpoint_id": uuid4(),
        "job_id": uuid4(),
        "task_id": uuid4(),
        "input_sha256": recovery_module.digest({"value": 1}),
        "ledger_sha256": "5" * 64,
        "profile_sha256": "6" * 64,
        "delete_by": datetime(2026, 11, 23, tzinfo=UTC),
        "consumed": False,
        "content": None,
        "record": {"stateSha256": "3" * 64, "createdAt": LATER, "actionReceiptRefs": []},
    }
    return row, continued.checkpoint_state(row, 2, 8202, handler_sha256=handler_sha256)


@dataclass
class _K1Connection:
    """Serve the checkpoint row to ``checkpoint_creation`` and its record to K1."""

    row: dict[str, Any]

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> Any:
        row = self.row
        return SimpleNamespace(
            mappings=lambda: SimpleNamespace(one_or_none=lambda: row),
            scalar_one=lambda: row["record"],
        )


def _continue_w2(monkeypatch: pytest.MonkeyPatch, handler_sha256: str | None) -> Any:
    """Run K1 over a real W2 ``checkpoint_creation`` under the current registration."""
    from mycelial.services import recovery_continued_jobs as continued
    from mycelial.services import recovery_worker_checkpoint as checkpoints

    row, state = _w2_row(handler_sha256)
    monkeypatch.setattr(checkpoints, "_relay", lambda connection, *, checkpoint: None)
    monkeypatch.setattr(continued, "saved_checkpoint", lambda *args: ("2" * 64, state))
    monkeypatch.setattr(recovery_module, "continued_chain", lambda *args: object())
    monkeypatch.setattr(
        recovery_module, "continued_stop", lambda *args: SimpleNamespace(record_hash="1" * 64)
    )
    owner = SimpleNamespace(store=object(), ledger=lambda connection, task_id: ("5" * 64, []))
    profile = SimpleNamespace(reference=lambda: {"sha256": "6" * 64})
    launch = recovery_module.CheckpointLaunch(
        cast(Any, owner), row["checkpoint_id"], cast(Any, profile)
    )
    old = {
        "job_id": row["job_id"],
        "job": {"generation": 2, "attemptId": _id(), "completeBy": "2026-11-22T15:00:00Z"},
    }
    handler = SimpleNamespace(registration=REGISTRATION)
    return launch.continuation(
        cast(Any, _K1Connection(row)),
        {"task_id": row["task_id"], "input": {"value": 1}},
        old,
        cast(Any, handler),
        {"pending": 1, "running": 0, "return_reserved": 0},
        "2026-11-22T15:00:00Z",
    )


REGISTRATION = {"handlerRef": {"id": "handler", "sha256": "a" * 64}}


def test_k2_continues_a_w2_checkpoint_under_its_unchanged_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current = recovery_module.digest(REGISTRATION)
    facts = _continue_w2(monkeypatch, current)
    assert facts.handlerSha256 == current
    assert facts.beforeCapacity == CapacityFacts(pending=1, running=0, returnReserved=0)


@pytest.mark.parametrize("bound", ["changed", "missing"])
def test_k2_refuses_a_w2_checkpoint_under_a_changed_or_missing_registration(
    monkeypatch: pytest.MonkeyPatch, bound: str
) -> None:
    handler_sha256 = "f" * 64 if bound == "changed" else None
    with pytest.raises(ServiceFault, match="^checkpoint_incompatible$"):
        _continue_w2(monkeypatch, handler_sha256)


def test_a_w2_creation_reports_the_handler_it_was_saved_under() -> None:
    _, bound = _w2_row("7" * 64)
    assert bound.handlerSha256 == "7" * 64
    # Omitted when unset, so earlier canonical bytes are unchanged.
    _, unbound = _w2_row(None)
    assert "handlerSha256" not in unbound.model_dump(mode="json")
    plan = SessionChangePlan(
        operation="checkpoint_saved",
        changeId=str(uuid4()),
        subjectId=bound.checkpointId,
        mandatory=False,
        root=_published(),
        parentHash=HASH,
        before=None,
    )
    plan.validate_completion(bound)


# -- Decision 54: the relay charge has a quota owner -----------------------------------


@dataclass
class _QuotaConnection:
    """Answer the storage and quota statements of ``SessionCapture.save``."""

    info: dict[str, Any] = field(default_factory=dict)
    statements: list[tuple[str, dict[str, Any] | None]] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(statement).split())
        self.statements.append((sql, parameters))
        totals = {"control_bytes": 0, "payload_bytes": 0}
        return SimpleNamespace(
            mappings=lambda: SimpleNamespace(one=lambda: totals),
            scalar_one=lambda: 0,
            scalar_one_or_none=lambda: True,
        )

    @contextmanager
    def begin_nested(self) -> Any:
        yield

    def in_nested_transaction(self) -> bool:
        return False


@dataclass
class _Accounting:
    """Record quota reservations and gaps instead of reaching custody."""

    store: Any = field(
        default_factory=lambda: SimpleNamespace(settings=SimpleNamespace(instance_id=_id()))
    )
    reserved: list[dict[str, Any]] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)

    def active(self, connection: Any) -> bool:
        return True

    def prepare(
        self, connection: Any, family: str, subject: UUID, key: UUID, before: Any, **kw: Any
    ) -> Any:
        self.reserved.append({"family": family, **kw})
        return SimpleNamespace(receipt=object(), plan=SimpleNamespace(changeId=str(key)))

    def retain_gap(self, connection: Any, family: str, subject: UUID, key: UUID) -> None:
        self.gaps.append(family)


def _accounted_connection() -> tuple[_QuotaConnection, _Accounting]:
    from mycelial.services.recovery_quota_accounting import (
        QUOTA_CAPTURE,
        QuotaCaptureTransaction,
    )

    accounting = _Accounting()
    connection = _QuotaConnection()
    connection.info[QUOTA_CAPTURE] = QuotaCaptureTransaction(cast(Any, accounting))
    return connection, accounting


@pytest.mark.parametrize("operation", ["job_finished", "job_interrupted"])
def test_a_session_relay_charge_is_owned_by_its_intent(
    custody: _Custody, operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Use the real storage charge, so the quota collector's owner rule applies.
    monkeypatch.setattr("mycelial.services.store.charge", _store_charge)
    capture = _session_capture()
    running = _channel()
    root = _published("worker_launch" if operation == "job_interrupted" else "job_continued")
    prepared = capture.prepare(
        cast(Connection, _Connection()),
        cast(Any, operation),
        UUID(running.jobId),
        uuid4(),
        running,
        root=root,
        parent_hash=HASH,
    )
    assert prepared is not None and prepared.receipt is not None
    after = (
        _lost(running)
        if operation == "job_interrupted"
        else running.model_copy(
            update={
                "jobState": "stopped",
                "sessionState": "revoked",
                "revokedAt": LATER,
                "stopEvidence": _evidence(),
                "capacity": _capacity(1, 1, 1),
            }
        )
    )
    connection, accounting = _accounted_connection()
    capture.save(cast(Connection, connection), prepared, after)
    # The ordinary change is no longer refused and the mandatory one leaves no
    # quota gap: the storage change is reserved under the session intent.
    assert accounting.gaps == []
    (reserved,) = accounting.reserved
    assert reserved["owner_operation"] == UUID(prepared.receipt.transactionId)
    assert reserved["request_sha256"] == prepared.receipt.bindingSha256
    assert reserved["mandatory"] is prepared.mandatory
    assert any(
        "INSERT INTO control.recovery_session_changes" in sql for sql, _ in connection.statements
    )
