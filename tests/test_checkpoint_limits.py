"""Capture both retention limits of a saved checkpoint (ticket 61).

A policy decrease is already an ``original_retention_floor`` record: restore now
applies it to each checkpoint, and a continuation waits for it. A quarantine gets
its own record, joined to the exact ticket 31 or W2 creation. The denial itself is
mandatory and commits without custody. The real triggers and the sweep run in
``tests/integration/test_recovery_worker_checkpoint_postgres.py``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from mycelial.services import recovery_checkpoint_quarantine as module
from mycelial.services.recovery_journal import (
    AuthorityRef,
    EntityRef,
    IntentRequest,
    JournalRecord,
    OriginalRetentionFloorCapsule,
    WorkerCheckpointQuarantinedCapsule,
    worker_checkpoint_quarantine_transaction_id,
    worker_checkpoint_removal_transaction_id,
)
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.restore_checkpoint_projection import CheckpointReplay
from mycelial.services.restore_journal import _checkpoint_quarantine_parent
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceFault
from tests.test_session_capture import END, LATER, LATEST, NOW, PRODUCER_KEY, SERVICE, _id
from tests.test_session_capture_checkpoint_lifecycle import CREATION, STATE, _creation, _Facts
from tests.test_session_capture_w2_removal import (
    _authority,
    _ledger,
    _legacy_state,
    _saved,
    _saved_state,
    _signed,
)

CREATED = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)


def _quarantine(facts: _Facts, **changes: Any) -> WorkerCheckpointQuarantinedCapsule:
    values: dict[str, Any] = {
        "kind": "worker_checkpoint_quarantined",
        "intentHash": "0" * 64,
        "providerAgentId": facts.agent,
        "checkpointId": facts.checkpoint,
        "jobId": facts.job,
        "creationRecordHash": CREATION,
        "stateSha256": STATE,
        "originalDeleteBy": END,
        "reason": "source_evidence_missing",
        "quarantinedAt": LATER,
    }
    return WorkerCheckpointQuarantinedCapsule.model_validate(values | changes)


# -- The record ---------------------------------------------------------------------------


def test_binding_covers_every_fact_except_the_clock_that_only_sql_can_set() -> None:
    facts = _Facts()
    binding = _quarantine(facts).transition_binding()
    # An interrupted attempt reserved the intent before the quarantine row existed.
    assert _quarantine(facts, quarantinedAt=LATEST).transition_binding() == binding
    assert _quarantine(facts, intentHash="1" * 64).transition_binding() == binding
    for change in (
        {"providerAgentId": _id()},
        {"checkpointId": _id()},
        {"jobId": _id()},
        {"creationRecordHash": "9" * 64},
        {"stateSha256": "9" * 64},
        {"originalDeleteBy": LATEST},
    ):
        assert _quarantine(facts, **change).transition_binding() != binding
    for invalid in ({"reason": "other"}, {"quarantinedAt": "2026-11-22T12:00:00"}, {"state": "x"}):
        with pytest.raises(ValidationError):
            _quarantine(facts, **invalid)


@pytest.mark.parametrize("forged", [None, "transaction", "authority", "entity", "scope"])
def test_journal_record_accepts_only_the_one_exact_transaction(forged: str | None) -> None:
    facts = _Facts()
    authority = _authority(facts)
    capsule = _quarantine(facts)
    values: dict[str, Any] = {
        "authorityRef": authority,
        "streamId": _id(),
        "epoch": 1,
        "sequence": 3,
        "previousHash": "a" * 64,
        "keyId": PRODUCER_KEY,
        "transactionId": worker_checkpoint_quarantine_transaction_id(authority, facts.checkpoint),
        "producerServiceId": SERVICE,
        "producerKeyId": PRODUCER_KEY,
        "phase": "commit",
        "scopes": ["deletion"],
        "entities": [EntityRef(family="worker_checkpoints", id=facts.checkpoint)],
        "bindingSha256": capsule.transition_binding(),
        "data": capsule,
        "recordedAt": LATEST,
    }
    values = {key: value for key, value in values.items() if key in JournalRecord.model_fields}
    if forged == "transaction":
        values["transactionId"] = worker_checkpoint_removal_transaction_id(
            authority, facts.checkpoint
        )
    elif forged == "authority":
        values["authorityRef"] = AuthorityRef(kind="agent", id=_id())
    elif forged == "entity":
        values["entities"] = [EntityRef(family="worker_checkpoints", id=_id())]
    elif forged == "scope":
        values["scopes"] = ["session"]
    if forged is None:
        assert JournalRecord.model_validate(values).data == capsule
    else:
        with pytest.raises(ValidationError):
            JournalRecord.model_validate(values)


# -- Custodian and restore reader ---------------------------------------------------------


def _intent(facts: _Facts, transaction: str, scopes: Any = ("deletion",)) -> IntentRequest:
    return IntentRequest.model_construct(
        transactionId=transaction,
        bindingSha256="b" * 64,
        scopes=list(scopes),
        entities=[EntityRef(family="worker_checkpoints", id=facts.checkpoint)],
    )


def test_custodian_admits_only_the_exact_quarantine_intent() -> None:
    facts = _Facts()
    authority = _authority(facts)
    request = cast(Any, SimpleNamespace(authorityRef=authority))
    transaction = worker_checkpoint_quarantine_transaction_id(authority, facts.checkpoint)
    admit = JournalCustodian._require_checkpoint_retention_intent
    admit(request, _intent(facts, transaction))
    network = cast(Any, SimpleNamespace(authorityRef=AuthorityRef(kind="network", id=facts.agent)))
    other = worker_checkpoint_quarantine_transaction_id(authority, _id())
    for source, intent in (
        (request, _intent(facts, other)),
        (request, _intent(facts, transaction, ("session",))),
        (network, _intent(facts, transaction)),
    ):
        with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
            admit(source, intent)


def _join_custodian(
    facts: _Facts, quarantine: WorkerCheckpointQuarantinedCapsule, creations: list[Any]
) -> None:
    JournalCustodian._checkpoint_quarantine_parent(
        _ledger(*creations), quarantine, SERVICE, PRODUCER_KEY
    )


def _join_restore(
    facts: _Facts, quarantine: WorkerCheckpointQuarantinedCapsule, creations: list[Any]
) -> None:
    authority = _authority(facts)
    record = SimpleNamespace(
        data=quarantine,
        transactionId=worker_checkpoint_quarantine_transaction_id(
            authority, quarantine.checkpointId
        ),
        producerServiceId=SERVICE,
        producerKeyId=PRODUCER_KEY,
    )
    intent = SimpleNamespace(record=SimpleNamespace(data=IntentRequest.model_construct()))
    _checkpoint_quarantine_parent(
        authority, cast(Any, intent), cast(Any, record), {facts.checkpoint: creations}
    )


@pytest.mark.parametrize("join", [_join_custodian, _join_restore])
@pytest.mark.parametrize("make", [_creation, _saved])
def test_quarantine_joins_its_ticket31_or_w2_creation(join: Any, make: Any) -> None:
    facts = _Facts()
    join(facts, _quarantine(facts), [_signed(make(facts), CREATION, facts)])


@pytest.mark.parametrize("join", [_join_custodian, _join_restore])
@pytest.mark.parametrize(
    "forged",
    ["none", "both", "hash", "producer", "authority", "legacy", "job", "state", "bound", "agent"],
)
def test_forged_or_lengthened_quarantine_is_refused(join: Any, forged: str) -> None:
    facts = _Facts()
    creation = _signed(_saved(facts), CREATION, facts)
    creations, quarantine = [creation], _quarantine(facts)
    if forged == "none":
        creations = []
    elif forged == "both":
        creations = [creation, _signed(_creation(facts), "e" * 64, facts)]
    elif forged == "hash":
        creations = [_signed(_saved(facts), "e" * 64, facts)]
    elif forged == "producer":
        creations = [_signed(_saved(facts), CREATION, facts, service=_id())]
    elif forged == "authority":
        creations = [_signed(_saved(facts), CREATION, facts, agent=_id())]
    elif forged == "legacy":
        creations = [_signed(_saved(facts, _legacy_state(facts)), CREATION, facts)]
    elif forged == "job":
        quarantine = _quarantine(facts, jobId=_id())
    elif forged == "state":
        quarantine = _quarantine(facts, stateSha256="9" * 64)
    elif forged == "bound":
        quarantine = _quarantine(facts, originalDeleteBy="2027-11-22T12:00:00Z")
    else:
        quarantine = _quarantine(facts, providerAgentId=_id())
    with pytest.raises(ServiceFault, match="^(journal_conflict|restore_journal_unavailable)$"):
        join(facts, quarantine, creations)


# -- Restore projection -------------------------------------------------------------------


def _floor(seconds: int, content: str = "knowledge") -> OriginalRetentionFloorCapsule:
    return OriginalRetentionFloorCapsule.model_validate(
        {
            "kind": "original_retention_floor",
            "intentHash": "0" * 64,
            "operationId": str(uuid4()),
            "requestBindingSha256": "a" * 64,
            "beforeRetentionRevision": 1,
            "afterRetentionRevision": 2,
            "coveredThroughRetentionRevision": 1,
            "floors": [{"contentClass": content, "maximumSeconds": seconds}],
            "family": "original_and_file_collection",
        }
    )


def _replay(*records: tuple[int, Any]) -> CheckpointReplay:
    suffix = [
        SimpleNamespace(record=SimpleNamespace(phase="commit", sequence=sequence, data=data))
        for sequence, data in records
    ]
    return CheckpointReplay(cast(Any, SimpleNamespace(suffix=suffix)), cast(Any, object()))


def _row(checkpoint: str, delete_by: datetime | None) -> dict[str, Any]:
    return {
        "checkpoint_id": checkpoint,
        "delete_by": None if delete_by is None else delete_by.isoformat(),
        "record": {"createdAt": NOW},
    }


def _bound(replay: CheckpointReplay, row: dict[str, Any]) -> datetime | None:
    value = replay.project("worker_checkpoints", row)["delete_by"]
    return None if value is None else datetime.fromisoformat(value)


def test_restore_applies_the_shortest_knowledge_floor_and_never_lengthens() -> None:
    checkpoint = _id()
    replay = _replay((5, _floor(600)), (7, _floor(3600)), (9, _floor(1, "input")))
    assert _bound(replay, _row(checkpoint, CREATED + timedelta(days=1))) == CREATED + timedelta(
        seconds=600
    )
    earlier = CREATED + timedelta(seconds=30)
    assert _bound(replay, _row(checkpoint, earlier)) == earlier
    assert _bound(replay, _row(checkpoint, None)) == CREATED + timedelta(seconds=600)
    # Another content class shortens no checkpoint.
    late = CREATED + timedelta(days=1)
    assert _bound(_replay((9, _floor(1, "input"))), _row(checkpoint, late)) == late


def test_a_floor_covers_only_checkpoints_created_before_its_terminal() -> None:
    before, after = _id(), _id()
    replay = _replay((5, _floor(600)))
    replay._created = {before: 4, after: 6}
    late = CREATED + timedelta(days=1)
    assert _bound(replay, _row(before, late)) == CREATED + timedelta(seconds=600)
    assert _bound(replay, _row(after, late)) == late


def test_restore_adds_only_the_denial_row_and_keeps_a_baseline_clock() -> None:
    facts, known = _Facts(), _Facts()
    replay = _replay((5, _quarantine(facts)), (6, _quarantine(known)))
    row = _row(facts.checkpoint, CREATED + timedelta(days=1))
    assert replay.project("worker_checkpoints", row) == row
    baseline = {"kind": "worker_checkpoints", "record_key": known.checkpoint, "recorded_at": NOW}
    assert replay.project("retention_quarantine", baseline) == baseline
    # The same key under another kind is a different record and hides nothing.
    foreign = {"kind": "plan_body", "record_key": facts.checkpoint, "recorded_at": NOW}
    assert replay.project("retention_quarantine", foreign) == foreign
    assert list(replay.additions()) == [
        (
            "retention_quarantine",
            {
                "kind": "worker_checkpoints",
                "record_key": facts.checkpoint,
                "recorded_at": LATER,
            },
        )
    ]


# -- Source: the intent precedes the SQL, and the denial never waits for custody -----------


class _Database:
    """Keep the four facts that the publisher's SQL reads and writes."""

    def __init__(self, unknown: list[UUID]) -> None:
        self.unknown = list(unknown)
        self.quarantined: dict[UUID, datetime] = {}
        self.relays: dict[UUID, dict[str, Any]] = {}
        self.events: list[str] = []
        self.fail_relay = False

    def open(self) -> list[UUID]:
        return [value for value in self.unknown if value not in self.quarantined]

    def execute(self, *_: Any) -> None:
        """Take the storage lock; the fixture has one writer."""

    @contextmanager
    def begin(self) -> Iterator[_Database]:
        before = (dict(self.quarantined), {key: dict(row) for key, row in self.relays.items()})
        try:
            yield self
        except BaseException:
            self.quarantined, self.relays = before
            raise


@pytest.fixture
def source(monkeypatch: pytest.MonkeyPatch) -> Any:
    facts = _Facts()
    checkpoint = UUID(facts.checkpoint)
    database = _Database([checkpoint])
    profile = SimpleNamespace(
        path=Path("/unused"), sha256="p" * 64, value=SimpleNamespace(authorityRef=_authority(facts))
    )
    state = SimpleNamespace(facts=facts, database=database, down=False, lose_reply=False)

    class Client:
        def __init__(self, path: Path) -> None:
            if state.down:
                raise ServiceFault("journal_unavailable")

        def __enter__(self) -> Client:
            return self

        def __exit__(self, *_: Any) -> None:
            return None

        def reserve_intent(self, request: IntentRequest) -> Any:
            database.events.append("intent")
            return SimpleNamespace(
                recordHash="1" * 64,
                transactionId=request.transactionId,
                bindingSha256=request.bindingSha256,
            )

        def commit_intent(self, intent: Any, capsule: Any) -> Any:
            assert intent.bindingSha256 == capsule.transition_binding()
            database.events.append("commit")
            if state.lose_reply:
                state.lose_reply = False
                raise ServiceFault("journal_unavailable")
            return capsule

    def insert(connection: _Database, key: UUID, prepared: Any, *, gap: bool) -> None:
        assert key in connection.quarantined and prepared is not None
        if connection.fail_relay:
            raise ServiceFault("rate_limited", 429)
        connection.events.append("relay")
        connection.relays[key] = {"gap": gap, "prepared": prepared, "terminal": None}

    def quarantine(connection: _Database, key: UUID) -> None:
        if key not in connection.quarantined:
            connection.events.append("quarantine")
            connection.quarantined[key] = CREATED

    def record_gap(store: Any, profile: Any, key: UUID) -> None:
        prepared = module._reserve(store, profile, key)
        with database.begin() as connection:
            insert(connection, key, prepared, gap=True)

    def publish(store: Any, profile: Any, key: UUID) -> None:
        prepared = database.relays[key]["prepared"]
        with cast(Any, module).JournalClient(profile.path) as client:
            terminal = client.commit_intent(prepared.intent, prepared.facts)
        database.relays[key]["terminal"] = terminal

    def replace(name: str, value: Any) -> None:
        monkeypatch.setattr(module, name, value)

    replace("require_work_profile", lambda store, connection: True)
    replace("work_capture_profile", lambda store, connection: profile)
    replace("verify_append_receipt", lambda value, receipt: None)
    replace("JournalClient", Client)
    replace("_facts", lambda store, profile, key: _quarantine(facts))
    replace("_lock", lambda store, connection, profile: None)
    replace("_denied", lambda connection, key: key in connection.quarantined)
    replace("_record_gap", record_gap)
    replace("_unknown", lambda connection: connection.open())
    replace("_quarantine", quarantine)
    replace("_insert_relay", insert)
    replace(
        "_unrecorded",
        lambda connection, after=None: [
            v for v in connection.quarantined if v not in connection.relays
        ],
    )
    replace(
        "_unpublished",
        lambda connection, after=None: [
            key for key, row in connection.relays.items() if row["terminal"] is None
        ],
    )
    replace("_publish", publish)
    replace("_bound_gap", lambda connection: False)
    state.store = SimpleNamespace(pools=SimpleNamespace(ordinary=database))
    state.checkpoint = checkpoint
    return state


def test_the_intent_precedes_the_quarantine_and_its_relay(source: Any) -> None:
    module.capture_checkpoint_quarantines(source.store)
    assert source.database.events == ["intent", "quarantine", "relay", "commit"]
    assert source.database.relays[source.checkpoint]["gap"] is False
    assert module.checkpoint_limits_pending(source.store) is False
    module.capture_checkpoint_quarantines(source.store)
    assert len(source.database.events) == 4  # An exact retry repeats nothing.


def test_an_outage_still_quarantines_and_the_gap_stays_after_the_record(source: Any) -> None:
    source.down = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        module.capture_checkpoint_quarantines(source.store)
    # No relay and no charge: a mandatory charge without custody would leave a
    # permanent accounting gap and stop all other work.
    assert source.database.events == ["quarantine"] and not source.database.relays
    assert module.checkpoint_limits_pending(source.store) is True
    source.down = False
    module.capture_checkpoint_quarantines(source.store)
    row = source.database.relays[source.checkpoint]
    assert row["gap"] is True and row["terminal"] is not None
    assert module.checkpoint_limits_pending(source.store) is False


def test_a_relay_that_cannot_commit_never_undoes_the_quarantine(source: Any) -> None:
    source.database.fail_relay = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        module.capture_checkpoint_quarantines(source.store)
    assert source.checkpoint in source.database.quarantined and not source.database.relays
    assert module.checkpoint_limits_pending(source.store) is True
    source.database.fail_relay = False
    module.capture_checkpoint_quarantines(source.store)
    assert source.database.relays[source.checkpoint]["gap"] is True


def test_a_lost_reply_publishes_the_same_record_again(source: Any) -> None:
    source.lose_reply = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        module.capture_checkpoint_quarantines(source.store)
    assert module.checkpoint_limits_pending(source.store) is True
    module.capture_checkpoint_quarantines(source.store)
    assert source.database.events.count("quarantine") == 1
    assert source.database.events.count("commit") == 2


def test_the_facts_come_from_the_published_creation(monkeypatch: pytest.MonkeyPatch) -> None:
    facts = _Facts()
    profile = cast(Any, SimpleNamespace(value=SimpleNamespace(authorityRef=_authority(facts))))
    order: list[str] = []

    @contextmanager
    def begin() -> Iterator[None]:
        yield None

    store = cast(Any, SimpleNamespace(pools=SimpleNamespace(ordinary=SimpleNamespace(begin=begin))))
    monkeypatch.setattr(module, "publish_checkpoint", lambda *args: order.append("creation"))
    monkeypatch.setattr(module, "_relay", lambda connection, checkpoint: None)
    creation = _saved(facts, _saved_state(facts))
    monkeypatch.setattr(module, "_saved_creation", lambda *args: (CREATION, creation))
    built = module._facts(store, profile, UUID(facts.checkpoint))
    assert order == ["creation"]
    assert built.transition_binding() == _quarantine(facts).transition_binding()
    # A creation without its signed agent cannot be named.
    monkeypatch.setattr(
        module, "_saved_creation", lambda *args: (CREATION, _saved(facts, _legacy_state(facts)))
    )
    with pytest.raises(ServiceFault, match="^checkpoint_evidence_conflict$"):
        module._facts(store, profile, UUID(facts.checkpoint))


@pytest.mark.parametrize("pending", [True, False])
def test_a_continuation_waits_for_the_record_of_a_shorter_bound(pending: bool) -> None:
    connection = SimpleNamespace(execute=lambda *args: SimpleNamespace(scalar_one=lambda: pending))
    if pending:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            module.require_recorded_bound(cast(Any, connection), uuid4())
    else:
        module.require_recorded_bound(cast(Any, connection), uuid4())


def test_cleanup_leaves_a_captured_checkpoint_to_the_publisher_only_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured, legacy = _id(), _id()
    monkeypatch.setattr(
        module, "captured_checkpoints", lambda connection, keys: set(keys) & {captured}
    )
    items = [
        {"kind": "checkpoint", "recordKey": key, "sourceKnown": False} for key in (captured, legacy)
    ]
    settings = SimpleNamespace(kind="agent", recovery_journal_profile="/profile")
    sweep = object.__new__(RetentionStore)
    sweep.store, sweep._deferred = cast(Any, SimpleNamespace(settings=settings)), set()
    assert sweep._defer_captured(cast(Any, None), items) == {captured}
    assert sweep._defer_captured(cast(Any, None), []) == set()
    # A blocked publisher must not keep the checkpoint usable.
    assert sweep._defer_captured(cast(Any, None), items) == set()
    settings.recovery_journal_profile = None
    sweep._deferred = set()
    assert sweep._defer_captured(cast(Any, None), items) == set()


def test_schema_86_follows_85_and_exports_no_new_table() -> None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from mycelial.services import control_backup_v85, control_backup_v86, database
    from mycelial.services.control_exports import TABLE_SET_VERSION
    from mycelial.services.migrations.versions import v0086_checkpoint_limits as migration
    from mycelial.services.restore_records import SUPPORTED_CATALOGS

    config = Config()
    config.set_main_option("script_location", str(Path(database.__file__).with_name("migrations")))
    script = ScriptDirectory.from_config(config)
    # A later schema may follow; the reclaim tests check that one head is left.
    assert script.get_heads() == [database.SCHEMA_REVISION]
    revision = script.get_revision("0086_checkpoint_limits")
    assert revision is not None and revision.down_revision == "0085_accounting_reclaim"
    assert SUPPORTED_CATALOGS["0086_checkpoint_limits"] == "control-v86"
    assert TABLE_SET_VERSION == SUPPORTED_CATALOGS[database.SCHEMA_REVISION]
    assert control_backup_v86.TABLES == control_backup_v85.TABLES
    assert set(control_backup_v86.SOURCE_COLUMNS) - set(control_backup_v85.SOURCE_COLUMNS) == {
        "recovery_checkpoint_bound_gaps",
        "recovery_worker_checkpoint_quarantines",
    }
    with pytest.raises(RuntimeError):
        migration.downgrade()
