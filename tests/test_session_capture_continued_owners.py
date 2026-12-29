"""Drive the continued-job owners W1-W5 and I4 through their public methods (ticket 47).

The W-row tests in ``test_session_capture_continuation.py`` exercise
``begin_job_change``/``complete_job_change`` directly. These tests instead run
the owning methods named in the session matrix:

- W1 ``WorkerStore.replace_session/_replace_session``
- W2 ``ExecutionRecovery.checkpoint/_checkpoint``
- W3 ``WorkerStore.finish/_finish``
- W4 ``WorkerStore.return_pending/_return_pending``
- W5 and I4 ``ExecutionRecovery.reconcile_stopped/_reconcile_stopped``

The owners keep their real continued-job helpers (chain resolution, the
source-side head check, the channel projection and ``validate_completion``).
Only the database, custody and unrelated subsystems are scripted:

- ``World`` holds the owning rows. A transaction that raises rolls back every
  row, relay and gap it wrote, as PostgreSQL would.
- ``Custody`` is independent of the source, so it survives a rollback and a
  source restart. It keeps one intent per change key and refuses a different
  plan under a key it already holds (``journal_conflict``), like
  ``JournalClient.reserve_session_change``.
- ``Capture`` is a ``SessionCapture`` whose relay rows live in ``World``. Its
  inherited ``chain`` resolves the K1 root and head from them.

The proof letters follow the matrix legend: S interrupted SQL or publication,
C a concurrent conflicting use with one winner, O custody outage, L source
loss (historical publication from retained metadata, and the restore reader
replaying the signed record with its original identities, clocks and limits).
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy.exc import OperationalError

from mycelial.services import recovery as recovery_module
from mycelial.services import recovery_continued_jobs as continued
from mycelial.services import restore_journal
from mycelial.services import workers as workers_module
from mycelial.services.recovery import CheckpointProfile, ExecutionRecovery
from mycelial.services.recovery_journal import (
    RECORD_DOMAIN,
    AuthorityRef,
    ClientProfile,
    EpochOpenData,
    JournalCheckpoint,
    JournalRecord,
    KeyRegistration,
    SessionChangeCapsule,
    SessionChangeIntent,
    SignedRecord,
    digest,
    session_change_binding,
    session_change_entities,
    session_change_transaction_id,
    sign,
)
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    CheckpointState,
    ContinuationFacts,
    DecisionJobState,
    JobChannelState,
    JobRootLink,
    SessionChangePlan,
    StopEvidenceFacts,
    derived_identity,
    mandatory_rule,
)
from mycelial.services.recovery_session_changes import PreparedSession, SessionCapture
from mycelial.services.recovery_worker_interruption import interrupt_key
from mycelial.services.restore_denials import revoke_restored_credentials
from mycelial.services.settings import ServiceFault
from mycelial.services.work import timestamp
from mycelial.services.workers import WorkerSession, WorkerStore
from mycelial.trusted_process import ProcessOutcome

AGENT = str(uuid4())
COORDINATOR = 3
# A distinctive worker instance: only its SHA-256 digest may reach a record.
INSTANCE = "instance-7f3a"


def _sha(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _token_sha(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _clock(seconds: int) -> str:
    return timestamp(datetime.now(UTC) + timedelta(seconds=seconds))


def _ref() -> dict[str, str]:
    return {"name": "echo", "version": "1", "sha256": "a" * 64}


# -- Scripted source ----------------------------------------------------------------------


class _Result:
    """The few SQLAlchemy result accessors the owners use."""

    def __init__(self, rows: list[Any] | None = None) -> None:
        self.rows = rows or []

    def mappings(self) -> _Result:
        return self

    def one(self) -> Any:
        assert len(self.rows) == 1, self.rows
        return self.rows[0]

    def one_or_none(self) -> Any:
        return self.rows[0] if self.rows else None

    def scalar_one(self) -> Any:
        return self.one()

    def scalar_one_or_none(self) -> Any:
        return self.one_or_none()

    def all(self) -> list[Any]:
        return list(self.rows)


@dataclass
class World:
    """Owning source rows, relays and gaps; one transaction rolls back as a unit."""

    jobs: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    tasks: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    requests: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    capacity: dict[str, int] = field(
        default_factory=lambda: {"pending": 0, "running": 1, "return_reserved": 1}
    )
    evidence: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    checkpoints: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    contents: dict[UUID, bytes] = field(default_factory=dict)
    relays: list[dict[str, Any]] = field(default_factory=list)
    gaps: set[tuple[str, UUID]] = field(default_factory=set)
    charges: list[tuple[int, int]] = field(default_factory=list)
    decisions: list[UUID] = field(default_factory=list)
    # Ordered effects: prepare, sql, commit, rollback, publish.
    events: list[tuple[str, Any]] = field(default_factory=list)
    # SQL fragment -> exception raised once, to interrupt the owning transaction.
    faults: dict[str, Exception] = field(default_factory=dict)

    _STATE = (
        "jobs",
        "tasks",
        "requests",
        "capacity",
        "evidence",
        "checkpoints",
        "contents",
        "relays",
        "gaps",
        "charges",
        "decisions",
    )

    def snapshot(self) -> dict[str, Any]:
        return {name: copy.deepcopy(getattr(self, name)) for name in self._STATE}

    def restore(self, state: dict[str, Any]) -> None:
        for name, value in state.items():
            setattr(self, name, value)

    def sql(self, kind: str) -> int:
        return sum(1 for event, value in self.events if event == "sql" and value == kind)


@dataclass
class Connection:
    """Answer exactly the statements of the owning paths under test."""

    world: World

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        state = self.world.snapshot()
        try:
            yield
        except BaseException:
            self.world.restore(state)
            raise

    def _fault(self, sql: str) -> None:
        for fragment in list(self.world.faults):
            if fragment in sql:
                raise self.world.faults.pop(fragment)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        values = parameters or {}
        world = self.world
        self._fault(sql)
        if "FROM control.storage_usage FOR UPDATE" in sql:
            return _Result()
        if sql.startswith("SELECT * FROM control.worker_jobs WHERE job_id=:"):
            identifier = values["id"] if "id" in values else values["job"]
            row = world.jobs.get(identifier)
            return _Result([copy.deepcopy(row)] if row is not None else [])
        if "FROM control.recovery_worker_launches" in sql:
            return _Result()
        if sql.startswith("SELECT record FROM control.work_tasks WHERE task_id"):
            return _Result([copy.deepcopy(world.tasks[values["id"]]["record"])])
        if "FROM control.work_capacity" in sql and sql.startswith("SELECT"):
            return _Result([dict(world.capacity)])
        if sql.startswith("SELECT record FROM control.worker_evidence"):
            record = world.evidence.get(values["id"])
            return _Result([copy.deepcopy(record)] if record is not None else [])
        if sql.startswith("SELECT j.*,t.record AS task_record FROM control.worker_jobs j"):
            row = world.jobs.get(values["id"])
            if row is None:
                return _Result()
            task = world.tasks[row["task_id"]]["record"]
            return _Result([copy.deepcopy(row) | {"task_record": copy.deepcopy(task)}])
        if sql.startswith("UPDATE control.worker_jobs SET job=CAST(:job AS jsonb),session="):
            world.events.append(("sql", "replace"))
            world.jobs[values["id"]].update(
                job=json.loads(values["job"]),
                session=json.loads(values["session"]),
                session_sha256=values["sha"],
            )
            return _Result()
        if sql.startswith("UPDATE control.worker_jobs SET session_active=false"):
            world.events.append(("sql", "revoke"))
            world.jobs[values["id"]].update(
                session_active=False,
                job=json.loads(values["job"]),
                session=json.loads(values["session"]),
            )
            return _Result()
        if sql.startswith("INSERT INTO control.worker_evidence"):
            if values["id"] in world.evidence:
                raise OperationalError(sql, values, Exception("duplicate evidence"))
            world.evidence[values["id"]] = json.loads(values["record"])
            return _Result()
        if sql.startswith("UPDATE control.work_capacity SET"):
            world.events.append(("sql", "capacity"))
            world.capacity["running"] -= 1
            world.capacity["return_reserved"] -= 1
            world.capacity["pending"] += int(values.get("pending", 0))
            return _Result()
        if sql.startswith("SELECT c.*,p.content FROM control.worker_checkpoints c"):
            row = world.checkpoints.get(values["id"])
            if row is None:
                return _Result()
            return _Result([copy.deepcopy(row) | {"content": world.contents.get(values["id"])}])
        if sql.startswith("INSERT INTO control.worker_checkpoints"):
            world.events.append(("sql", "checkpoint"))
            if values["id"] in world.checkpoints:
                raise OperationalError(sql, values, Exception("duplicate checkpoint"))
            world.checkpoints[values["id"]] = {
                "checkpoint_id": values["id"],
                "task_id": values["task"],
                "job_id": values["job"],
                "record": json.loads(values["record"]),
                "input_sha256": values["input"],
                "ledger_sha256": values["ledger"],
                "profile_sha256": values["profile"],
                "delete_by": values["delete"],
                "source_ids": values["sources"],
                "consumed": False,
            }
            return _Result()
        if sql.startswith("INSERT INTO payload.worker_checkpoints"):
            world.contents[values["id"]] = bytes(values["content"])
            return _Result()
        if sql.startswith("SELECT * FROM control.worker_checkpoints WHERE checkpoint_id"):
            return _Result([copy.deepcopy(world.checkpoints[values["id"]])])
        raise AssertionError(sql)


@dataclass
class Pool:
    world: World

    @contextmanager
    def begin(self) -> Iterator[Connection]:
        state = self.world.snapshot()
        try:
            yield Connection(self.world)
        except BaseException:
            self.world.restore(state)
            self.world.events.append(("rollback", None))
            raise
        self.world.events.append(("commit", None))


AUTHORITY = AuthorityRef(kind="agent", id=AGENT)
STREAM, SERVICE, PRODUCER_KEY = str(uuid4()), str(uuid4()), "producer-1"


@dataclass
class _Journal:
    """The custodian's signed append-only journal for this agent stream."""

    key: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)
    records: list[SignedRecord] = field(default_factory=list)
    intents: dict[str, SignedRecord] = field(default_factory=dict)

    @property
    def public(self) -> str:
        return base64.b64encode(self.key.public_key().public_bytes_raw()).decode("ascii")

    def _append(self, **fields: Any) -> SignedRecord:
        previous = self.records[-1].recordHash if self.records else "0" * 64
        record = JournalRecord(
            authorityRef=AUTHORITY,
            streamId=STREAM,
            epoch=1,
            sequence=len(self.records) + 1,
            previousHash=previous,
            keyId="record-1",
            **fields,
        )
        signed = SignedRecord(
            record=record,
            signature=sign(self.key, RECORD_DOMAIN, record),
            recordHash=digest(RECORD_DOMAIN, record),
        )
        self.records.append(signed)
        return signed

    @classmethod
    def opened(cls) -> _Journal:
        journal = cls()
        journal._append(
            transactionId=None,
            producerServiceId=None,
            producerKeyId=None,
            phase="epoch_open",
            scopes=[],
            entities=[],
            bindingSha256="0" * 64,
            data=EpochOpenData(registryRevision=1),
        )
        return journal

    def _common(self, plan: SessionChangePlan) -> dict[str, Any]:
        transaction = session_change_transaction_id(
            AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId
        )
        return {
            "transactionId": transaction,
            "producerServiceId": SERVICE,
            "producerKeyId": PRODUCER_KEY,
            "scopes": plan.scopes,
            "entities": session_change_entities(plan),
            "bindingSha256": session_change_binding(plan),
        }

    def intent(self, plan: SessionChangePlan) -> SignedRecord:
        common = self._common(plan)
        data = SessionChangeIntent(
            transactionId=common["transactionId"],
            bindingSha256=common["bindingSha256"],
            scopes=plan.scopes,
            entities=session_change_entities(plan),
            plan=plan,
        )
        signed = self._append(phase="intent", data=data, **common)
        self.intents[plan.changeId] = signed
        return signed

    def commit(self, plan: SessionChangePlan, after: Any) -> SignedRecord:
        intent = self.intents[plan.changeId]
        data = SessionChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after)
        return self._append(phase="commit", data=data, **self._common(plan))


# -- Independent custody and the source relay store ----------------------------------------


@dataclass
class Custody:
    """Independent custody: survives source rollback, restart and loss."""

    available: bool = True
    publish_failures: int = 0
    intents: dict[UUID, SessionChangePlan] = field(default_factory=dict)
    journal: _Journal = field(default_factory=_Journal.opened)
    # The appended changes in custody order: ("intent", plan) / ("commit", plan, after).
    log: list[tuple[Any, ...]] = field(default_factory=list)

    def intent(self, plan: SessionChangePlan) -> str:
        """Reserve one intent per key; a different plan under a held key conflicts."""
        key = UUID(plan.changeId)
        retained = self.intents.get(key)
        if retained is not None:
            if retained != plan:
                raise ServiceFault("journal_conflict", 409)
            return self.journal.intents[plan.changeId].recordHash
        self.intents[key] = plan
        self.log.append(("intent", plan))
        return self.journal.intent(plan).recordHash

    def commit(self, plan: SessionChangePlan, after: Any) -> str:
        """Append the signed terminal of a retained intent and return its record hash."""
        self.log.append(("commit", plan, after))
        return self.journal.commit(plan, after).recordHash

    def commits(self, key: UUID) -> int:
        return sum(
            1 for entry in self.log if entry[0] == "commit" and entry[1].changeId == str(key)
        )


class Capture(SessionCapture):
    """A ``SessionCapture`` whose relays and gaps are rows of ``World``."""

    def __init__(self, world: World, custody: Custody) -> None:
        settings = SimpleNamespace(kind="agent", recovery_journal_profile="/fixture.json")
        super().__init__(cast(Any, SimpleNamespace(settings=settings)))
        self.world, self.custody = world, custody

    def active(self, connection: Any) -> bool:
        return True

    def relays(self, connection: Any, family: Any, subject: UUID) -> list[Any]:
        return [
            SimpleNamespace(
                capsule=SimpleNamespace(plan=entry["plan"], after=entry["after"]),
                intent=SimpleNamespace(recordHash=entry["intent"]),
                terminal=None
                if entry["terminal"] is None
                else SimpleNamespace(recordHash=entry["terminal"]),
            )
            for entry in self.world.relays
            if entry["plan"].family == family and entry["plan"].subjectId == str(subject)
        ]

    def pending(self, connection: Any, family: Any, subject: UUID) -> bool:
        return (family, subject) in self.world.gaps or any(
            relay.terminal is None for relay in self.relays(connection, family, subject)
        )

    def require(self, connection: Any, family: Any, subject: UUID) -> None:
        if self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")

    def prepare(
        self,
        connection: Any,
        operation: Any,
        subject: UUID,
        key: UUID,
        before: Any,
        *,
        root: JobRootLink | None = None,
        parent_hash: str | None = None,
        continuation: ContinuationFacts | None = None,
        proposal: Any = None,
        deadline: float | None = None,
    ) -> PreparedSession | None:
        mandatory = mandatory_rule(operation) == "always"
        plan = SessionChangePlan(
            operation=operation,
            changeId=str(key),
            subjectId=str(subject),
            mandatory=mandatory,
            root=root,
            parentHash=parent_hash,
            continuation=continuation,
            before=before,
        )
        self.world.events.append(("prepare", key))
        try:
            if not self.custody.available:
                raise ServiceFault("journal_unavailable")
            if not mandatory:
                self.require(connection, plan.family, subject)
            intent_hash = self.custody.intent(plan)
        except ServiceFault:
            if not mandatory:
                raise
            return PreparedSession(plan, None, None, True)
        receipt = SimpleNamespace(
            transactionId=str(uuid5(key, "transaction")),
            bindingSha256=session_change_binding(plan),
            recordHash=intent_hash,
        )
        return PreparedSession(plan, cast(Any, object()), cast(Any, receipt), mandatory)

    def retain_gap(self, connection: Any, family: Any, subject: UUID, key: UUID) -> None:
        self.world.gaps.add((family, subject))

    def save(self, connection: Any, prepared: PreparedSession | None, after: Any) -> None:
        if prepared is None:
            return
        try:
            prepared.plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        if prepared.receipt is None:
            self.retain_gap(
                connection, prepared.plan.family, UUID(prepared.plan.subjectId), prepared.key
            )
            return
        if any(entry["plan"].changeId == prepared.plan.changeId for entry in self.world.relays):
            raise OperationalError("relay", {}, Exception("duplicate change_id"))
        self.world.relays.append(
            {
                "plan": prepared.plan,
                "after": after,
                "intent": prepared.receipt.recordHash,
                "terminal": None,
            }
        )
        self.world.events.append(("save", prepared.key))

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        """Publish the retained relay only; never repeat the owning mutation."""
        self.world.events.append(("publish", key))
        entry = next(
            (item for item in self.world.relays if item["plan"].changeId == str(key)), None
        )
        if entry is None or entry["terminal"] is not None:
            return
        if not self.custody.available:
            raise ServiceFault("journal_unavailable")
        if self.custody.publish_failures:
            self.custody.publish_failures -= 1
            raise ServiceFault("journal_unavailable")
        entry["terminal"] = self.custody.commit(entry["plan"], entry["after"])

    def publish_due(self) -> None:
        for entry in list(self.world.relays):
            if entry["terminal"] is None:
                self.publish(UUID(entry["plan"].changeId))


# -- The continued job ----------------------------------------------------------------------


@dataclass
class Harness:
    """One continued job, rooted by a published K1, plus its owners."""

    world: World
    custody: Custody
    capture: Capture
    workers: WorkerStore
    recovery: ExecutionRecovery
    job_id: UUID
    task_id: UUID
    session: WorkerSession
    k1_hash: str
    interrupted: list[UUID]

    @property
    def row(self) -> dict[str, Any]:
        return self.world.jobs[self.job_id]

    @property
    def task(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.world.tasks[self.task_id]["record"])

    def relays(self, operation: str | None = None) -> list[dict[str, Any]]:
        return [
            entry
            for entry in self.world.relays
            if operation is None or entry["plan"].operation == operation
        ]

    def restart(self) -> Capture:
        """A new source process over the same retained rows and the same custody."""
        capture = Capture(self.world, self.custody)
        self.workers.store.session = capture
        self.capture = capture
        return capture


def _rows(checkpoint: UUID, holder: UUID) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Build the continued job (generation 2) as K1 commits it, with its task and request."""
    ids = continued.continuation_identities(checkpoint)
    task_id, request_id, requester = uuid4(), uuid4(), uuid4()
    created = _clock(-120)
    complete_by = _clock(3600)
    task_ref = {"agentId": AGENT, "taskId": str(task_id)}
    context = {
        "kind": "task",
        "taskRef": task_ref,
        "rootGoalRef": {"agentId": AGENT, "goalId": str(uuid4())},
        "requestId": str(request_id),
        "operationId": str(uuid4()),
        "completeBy": complete_by,
    }
    job = {
        "jobId": str(ids.job),
        "agentId": AGENT,
        "attemptId": str(uuid4()),
        "generation": 2,
        "context": context,
        "role": "capability",
        "handlerRef": _ref(),
        "launchProfileRef": _ref(),
        "contractRef": {"providerAgentId": AGENT, "name": "echo", "version": "1"}
        | {"sha256": "b" * 64},
        "inputRefs": [],
        "state": "starting",
        "createdAt": created,
        "updatedAt": created,
        "completeBy": complete_by,
    }
    session = {
        "sessionId": str(ids.session),
        "agentId": AGENT,
        "jobId": str(ids.job),
        "generation": 2,
        "context": context,
        "role": "capability",
        "scopes": ["job:input:read", "job:result:write", "job:action:request"],
        "issuedAt": created,
        "expiresAt": complete_by,
        "state": "active",
    }
    row = {
        "job_id": ids.job,
        "task_id": task_id,
        "holder": holder,
        "coordinator_generation": COORDINATOR,
        "session_sha256": "",
        "session_active": True,
        "job": job,
        "session": session,
        "result_id": ids.result,
        "delete_by": datetime.now(UTC) + timedelta(hours=2),
    }
    task = {
        "task_id": task_id,
        "requester_id": requester,
        "request_id": request_id,
        "input": {"value": 1},
        "input_delete_by": datetime.now(UTC) + timedelta(hours=2),
        "record": {
            "revision": 4,
            "taskRef": task_ref,
            "updatedAt": created,
            "lifecycle": "open",
            "progress": "running",
            "waitReasons": [],
            "executionObservation": {"state": "unknown", "observedAt": created},
            "cancellation": {"state": "none", "updatedAt": created, "childrenStopState": "none"},
        },
    }
    request = {
        "request_id": request_id,
        "requester_id": requester,
        "reserved": False,
        "decision": {"decision": "accepted", "taskRef": task_ref},
    }
    return row, task, request


def _seed(world: World, custody: Custody, plan: SessionChangePlan, after: Any) -> str:
    """Retain a published change in custody and its relay in the source."""
    SessionChangeCapsule(intentHash="0" * 64, plan=plan, after=after)  # A valid transition.
    intent = custody.intent(plan)
    terminal = custody.commit(plan, after)
    world.relays.append({"plan": plan, "after": after, "intent": intent, "terminal": terminal})
    return terminal


def _state(world: World, job_id: UUID) -> JobChannelState:
    row = world.jobs[job_id]
    capacity = CapacityFacts(
        pending=world.capacity["pending"],
        running=world.capacity["running"],
        returnReserved=world.capacity["return_reserved"],
    )
    evidence = None
    reference = row["job"].get("supervisorEvidenceRef")
    if reference is not None:
        evidence = world.evidence[UUID(reference["artifactId"])]
    return continued.channel_state(row, world.tasks[row["task_id"]]["record"], capacity, evidence)


def _harness(monkeypatch: pytest.MonkeyPatch, *, running: bool = True) -> Harness:
    """A published K1 root; ``running`` applies the untracked W6 dispatch step."""
    world, custody = World(), Custody()
    capture = Capture(world, custody)
    holder, checkpoint = uuid4(), uuid4()
    row, task, request = _rows(checkpoint, holder)
    token = "token-" + uuid4().hex
    row["session_sha256"] = _token_sha(token)
    world.jobs[row["job_id"]] = row
    world.tasks[task["task_id"]] = task
    world.requests[request["request_id"]] = request
    ids = continued.continuation_identities(checkpoint)
    facts = ContinuationFacts(
        previousJobId=str(uuid4()),
        previousGeneration=1,
        previousStopRecordHash="1" * 64,
        checkpointId=str(checkpoint),
        checkpointCreationRecordHash="2" * 64,
        stateSha256="3" * 64,
        inputSha256="4" * 64,
        ledgerSha256="5" * 64,
        profileSha256="6" * 64,
        handlerSha256="7" * 64,
        actionReceiptRefsSha256="8" * 64,
        attemptId=row["job"]["attemptId"],
        previousCompleteBy=row["job"]["completeBy"],
        completeBy=row["session"]["expiresAt"],
        beforeCapacity=CapacityFacts(pending=1, running=0, returnReserved=0),
    )
    root = SessionChangePlan(
        operation="job_continued",
        changeId=str(ids.key),
        subjectId=str(ids.job),
        mandatory=False,
        continuation=facts,
        before=None,
    )
    k1_hash = _seed(world, custody, root, _state(world, ids.job))
    if running:
        # W6 (decision 9): run_prepared moves starting -> running without a record.
        row["job"].update(state="running", updatedAt=_clock(-60))
        task["record"].update(revision=5)
        task["record"]["executionObservation"].update(state="running", observedAt=_clock(-60))

    pool = Pool(world)
    store = SimpleNamespace(
        session=capture,
        pools=SimpleNamespace(ordinary=pool, control=pool),
        settings=SimpleNamespace(instance_id=AGENT),
    )
    interrupted: list[UUID] = []

    def save_task(connection: Any, saved: dict[str, Any]) -> None:
        world.tasks[saved["task_id"]] = copy.deepcopy(saved)

    def save_request(connection: Any, saved: dict[str, Any]) -> None:
        world.requests[saved["request_id"]] = copy.deepcopy(saved)

    def load_task(connection: Any, task_id: UUID) -> tuple[dict[str, Any], dict[str, Any]]:
        loaded = copy.deepcopy(world.tasks[task_id])
        return loaded, copy.deepcopy(world.requests[loaded["request_id"]])

    def context(connection: Any, opaque: WorkerSession) -> Any:
        # The token and channel predicate of ``WorkerStore.context``; its
        # handler, input and content checks are outside these rows.
        current = world.jobs[opaque.job_id]
        if (
            current["holder"] != holder
            or not current["session_active"]
            or current["session_sha256"] != _token_sha(opaque.token)
            or opaque.generation != current["job"]["generation"]
            or current["job"]["state"] not in {"starting", "running"}
        ):
            raise ServiceFault("job_authority_unavailable", 403)
        return SimpleNamespace(job=copy.deepcopy(current["job"]), inherited_limits=())

    workers = object.__new__(WorkerStore)
    seams = cast(Any, workers)
    seams.store = store
    seams.holder = holder
    seams.work = SimpleNamespace(
        fence=lambda connection, generation: COORDINATOR,
        policy=SimpleNamespace(_lock_authority=lambda connection: None),
        accounting=SimpleNamespace(active=lambda connection: True),
        cancellation=SimpleNamespace(confirm=lambda connection, saved: None),
        _advance_task=lambda connection, loaded: None,
        _save_task=save_task,
        _save=save_request,
    )
    seams._task = load_task
    seams.guard = lambda session: None
    seams.context = context
    seams.output_sources = lambda connection, job: ((), None)
    seams.output_expiry = lambda connection, loaded, kind, created, bound, ids: bound
    seams.catalog = SimpleNamespace(select=lambda ref: SimpleNamespace(registration={"r": 1}))
    seams.interrupted = lambda job_id=None: interrupted.append(job_id)
    seams.running_lock = threading.Lock()

    recovery = ExecutionRecovery(workers, compatibility_only=True)

    def decide(connection: Any, saved: Any, mode: str, reason: str, *, decision_id: Any) -> Any:
        world.decisions.append(decision_id)
        return {"decisionId": str(decision_id)}

    cast(Any, recovery).decision = decide
    cast(Any, recovery).ledger = lambda connection, task_id: ("9" * 64, [])

    for module in (workers_module, recovery_module):
        monkeypatch.setattr(module, "require_work_profile", lambda store, connection: True)
        monkeypatch.setattr(module, "bind_change_quota", _bind_quota)
    monkeypatch.setattr(workers_module, "publish_replacements", lambda store, job: None)
    monkeypatch.setattr(workers_module, "publish_records", lambda store, admissions: None)
    monkeypatch.setattr(
        workers_module, "record_clock", lambda store, connection, kind, task, now: now
    )
    monkeypatch.setattr(
        recovery_module,
        "charge",
        lambda connection, control, payload: world.charges.append((control, payload)),
    )
    monkeypatch.setattr(recovery_module, "check_disk", lambda connection, dispatch: None)

    session = WorkerSession(row["job_id"], token, 2, COORDINATOR)
    return Harness(
        world,
        custody,
        capture,
        workers,
        recovery,
        row["job_id"],
        task["task_id"],
        session,
        k1_hash,
        interrupted,
    )


def _bind_quota(connection: Any, prepared: PreparedSession) -> None:
    # The storage charge binds the reserved intent; never an unresolved one.
    assert prepared.receipt is not None


def _failed() -> ProcessOutcome:
    return ProcessOutcome(execution="failed", reason="worker_failed", worker_instance=INSTANCE)


def _stopped() -> ProcessOutcome:
    return ProcessOutcome(execution="stopped", worker_instance=INSTANCE)


def _key(h: Harness, operation: Any, *, generation: int = 2) -> UUID:
    return continued.change_key(h.job_id, operation, generation, h.row["session"]["sessionId"])


def _published(h: Harness, key: UUID) -> bool:
    entry = next(item for item in h.world.relays if item["plan"].changeId == str(key))
    return entry["terminal"] is not None


# -- W1: WorkerStore.replace_session on a continued job --------------------------------------


def test_w1_owner_publishes_one_replacement_before_returning_and_kills_the_old_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    old_session_id = h.row["session"]["sessionId"]
    key = _key(h, "session_replaced")
    replaced = h.workers.replace_session(h.session)
    # The new channel is the derived next session of generation 3.
    assert replaced.generation == 3 and replaced.token != h.session.token
    assert h.row["session"]["sessionId"] == str(continued.replacement_session_id(h.job_id, 2))
    assert h.row["session_sha256"] == _token_sha(replaced.token)
    (relay,) = h.relays("session_replaced")
    plan = relay["plan"]
    assert plan.changeId == str(key)
    assert plan.root == JobRootLink(origin="job_continued", state="published", recordHash=h.k1_hash)
    assert plan.parentHash == h.k1_hash
    # W6: the before state is the untracked running step of the published K1 head.
    assert plan.before.jobState == "running" and plan.before.sessionId == old_session_id
    # Published after the owning commit and before the token is returned.
    events = [event for event, _ in h.world.events]
    assert events.index("commit") < events.index("publish")
    assert relay["terminal"] is not None
    # The old token stays dead: it cannot replace again or reserve another intent.
    intents = len(h.custody.intents)
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.workers.replace_session(h.session)
    assert len(h.custody.intents) == intents and len(h.relays("session_replaced")) == 1


def test_w1_owner_custody_outage_leaves_the_channel_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    before = copy.deepcopy(h.row)
    h.custody.available = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.replace_session(h.session)
    assert h.row == before and h.relays("session_replaced") == []
    assert h.world.sql("replace") == 0


def test_w1_interrupted_sql_rolls_back_and_the_exact_retry_reuses_the_intent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    before = copy.deepcopy(h.row)
    h.world.faults["UPDATE control.worker_jobs SET job="] = OperationalError("x", {}, Exception())
    with pytest.raises(OperationalError):
        h.workers.replace_session(h.session)
    # The owning transaction rolled back; custody keeps the one intent.
    assert h.row == before and h.relays() == h.relays("job_continued")
    key = _key(h, "session_replaced")
    assert key in h.custody.intents
    replaced = h.workers.replace_session(h.session)
    assert replaced.generation == 3
    assert [UUID(plan.changeId) for plan in h.custody.intents.values()].count(key) == 1
    assert h.custody.commits(key) == 1 and _published(h, key)


def test_w1_publication_interrupted_after_sql_denies_use_until_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = _key(h, "session_replaced")
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.replace_session(h.session)
    # The SQL committed, but the new token was never returned and the relay is pending.
    assert h.row["job"]["generation"] == 3 and not _published(h, key)
    with Pool(h.world).begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            continued.require_continued_job(h.workers.store, cast(Any, connection), h.row, h.task)
    # The old token is dead as well: nothing re-issues a channel.
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.workers.replace_session(h.session)
    sha = h.row["session_sha256"]
    h.capture.publish_due()
    assert _published(h, key) and h.world.sql("replace") == 1 and h.row["session_sha256"] == sha


def test_w1_two_replacements_of_one_generation_have_one_winner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    # Both callers hold the same generation-2 channel; the storage lock orders them.
    winner = h.workers.replace_session(h.session)
    after = copy.deepcopy(h.row)
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.workers.replace_session(WorkerSession(h.job_id, h.session.token, 2, COORDINATOR))
    assert h.row == after and winner.generation == 3
    assert len(h.relays("session_replaced")) == 1 and h.world.sql("replace") == 1


def test_w1_restart_publishes_the_retained_relay_with_its_original_clocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = _key(h, "session_replaced")
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault):
        h.workers.replace_session(h.session)
    (relay,) = h.relays("session_replaced")
    saved = relay["after"]
    row = copy.deepcopy(h.row)
    # A new source process publishes from retained metadata only.
    h.restart().publish_due()
    assert h.custody.log[-1] == ("commit", relay["plan"], saved)
    assert saved.sessionIssuedAt == row["session"]["issuedAt"]
    assert saved.sessionId == row["session"]["sessionId"] and saved.generation == 3
    # No SQL ran again and no token was minted.
    assert h.row == row and h.world.sql("replace") == 1 and _published(h, key)


# -- W2: ExecutionRecovery.checkpoint on a continued job ------------------------------------

PROFILE = CheckpointProfile(handler_ref=_ref(), state_schema={"type": "object"})


def test_w2_owner_custody_outage_saves_and_charges_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.custody.available = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    assert h.world.checkpoints == {} and h.world.contents == {} and h.world.charges == []
    assert h.relays("checkpoint_saved") == []


def test_w2_interrupted_sql_rolls_back_and_the_exact_retry_saves_one_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.world.faults["INSERT INTO payload.worker_checkpoints"] = OperationalError(
        "x", {}, Exception()
    )
    with pytest.raises(OperationalError):
        h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    assert h.world.checkpoints == {} and h.world.charges == []
    (reserved,) = [
        plan for plan in h.custody.intents.values() if plan.family == "worker_checkpoints"
    ]
    record = h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    # The deterministic checkpoint ID reuses the one reserved intent.
    assert record["checkpointId"] == reserved.subjectId
    assert list(h.world.checkpoints) == [UUID(reserved.subjectId)]
    assert h.world.charges == [(8192, len(rfc8785.dumps({"step": 1})))]
    assert h.custody.commits(UUID(reserved.changeId)) == 1


def test_w2_publication_interrupted_after_sql_never_charges_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    (relay,) = h.relays("checkpoint_saved")
    assert relay["terminal"] is None and len(h.world.charges) == 1
    # A K1 of this checkpoint is denied until its creation is published.
    identifier = UUID(relay["plan"].subjectId)
    with Pool(h.world).begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            continued.saved_checkpoint(
                h.workers.store, cast(Any, connection), h.world.checkpoints[identifier]
            )
    # The exact retry acknowledges the saved checkpoint after publishing its relay.
    record = h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    assert record["checkpointId"] == str(identifier)
    assert relay["terminal"] is not None and len(h.world.charges) == 1
    assert h.world.sql("checkpoint") == 1


def test_w2_concurrent_saves_of_one_state_share_one_checkpoint_and_charge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    first = h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    # The loser ran behind the storage lock and rechecks the saved checkpoint.
    second = h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    assert first == second and len(h.world.checkpoints) == 1 and len(h.world.charges) == 1
    assert len(h.relays("checkpoint_saved")) == 1 and h.world.sql("checkpoint") == 1
    # A different state on the same generation is a separate checkpoint.
    other = h.recovery.checkpoint(h.session, {"step": 2}, PROFILE)
    assert other["checkpointId"] != first["checkpointId"] and len(h.world.charges) == 2


def test_w2_retained_creation_publishes_its_original_metadata_without_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault):
        h.recovery.checkpoint(h.session, {"secret": "state-bytes"}, PROFILE)
    (relay,) = h.relays("checkpoint_saved")
    state = relay["after"]
    assert isinstance(state, CheckpointState)
    identifier = UUID(state.checkpointId)
    # Source loss of the payload: only retained metadata remains to publish.
    h.world.contents.clear()
    h.restart().publish_due()
    assert h.custody.log[-1] == ("commit", relay["plan"], state)
    stored = h.world.checkpoints[identifier]
    assert state.deleteBy == timestamp(stored["delete_by"])
    assert state.createdAt == stored["record"]["createdAt"]
    assert state.stateBytes is not None and state.chargedBytes == 8192 + state.stateBytes
    assert "state-bytes" not in state.model_dump_json()
    assert h.world.sql("checkpoint") == 1 and len(h.world.charges) == 1


# -- W3: WorkerStore.finish on a continued job ----------------------------------------------


def test_w3_owner_finish_releases_one_hold_and_publishes_before_acknowledging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = _key(h, "job_finished")
    h.workers.finish(h.session, _failed(), "absent")
    (relay,) = h.relays("job_finished")
    assert relay["plan"].changeId == str(key) and relay["terminal"] is not None
    assert relay["plan"].before.jobState == "running"
    assert h.world.capacity == {"pending": 0, "running": 0, "return_reserved": 0}
    after = relay["after"]
    assert after.stopEvidence.evidenceId == str(continued.stop_evidence_id(h.job_id, 2))
    assert after.stopEvidence.workerInstanceSha256 == hashlib.sha256(INSTANCE.encode()).hexdigest()
    assert INSTANCE not in after.model_dump_json()
    assert h.task["lifecycle"] == "failed" and not h.row["session_active"]


def test_w3_interrupted_sql_rolls_back_every_hold_and_the_retry_releases_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    before = (copy.deepcopy(h.row), copy.deepcopy(h.task), dict(h.world.capacity))
    h.world.faults["UPDATE control.work_capacity"] = OperationalError("x", {}, Exception())
    with pytest.raises(OperationalError):
        h.workers.finish(h.session, _failed(), "absent")
    assert (h.row, h.task, h.world.capacity) == before and h.world.evidence == {}
    key = _key(h, "job_finished")
    assert key in h.custody.intents and h.relays("job_finished") == []
    h.workers.finish(h.session, _failed(), "absent")
    assert h.world.capacity == {"pending": 0, "running": 0, "return_reserved": 0}
    assert h.custody.commits(key) == 1 and len(h.world.evidence) == 1


def test_w3_publication_interrupted_after_sql_keeps_capacity_reuse_denied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = _key(h, "job_finished")
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.finish(h.session, _failed(), "absent")
    assert not _published(h, key)
    with Pool(h.world).begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            continued.require_continued_stop(h.workers.store, cast(Any, connection), h.job_id)
    # The stop cannot be repeated: the channel is revoked.
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.workers.finish(h.session, _failed(), "absent")
    h.restart().publish_due()
    with Pool(h.world).begin() as connection:
        latest = continued.require_continued_stop(h.workers.store, cast(Any, connection), h.job_id)
    assert latest.capacity == CapacityFacts(pending=0, running=0, returnReserved=0)
    assert h.world.sql("capacity") == 1 and h.custody.commits(key) == 1


@pytest.mark.parametrize("first", ["replacement", "finish"])
def test_w3_finish_racing_a_replacement_has_one_winner(
    monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    h = _harness(monkeypatch)
    if first == "replacement":
        h.workers.replace_session(h.session)
        state = copy.deepcopy((h.row, h.task, h.world.capacity))
        with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
            h.workers.finish(h.session, _failed(), "absent")
        assert h.relays("job_finished") == [] and (h.row, h.task, h.world.capacity) == state
    else:
        h.workers.finish(h.session, _failed(), "absent")
        state = copy.deepcopy((h.row, h.task, h.world.capacity))
        with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
            h.workers.replace_session(h.session)
        assert h.relays("session_replaced") == [] and (h.row, h.task, h.world.capacity) == state
    assert len(h.relays()) == 2  # K1 plus the single winner.


# -- W4: WorkerStore.return_pending on a continued job --------------------------------------


def test_w4_owner_returns_one_pending_place_and_publishes_before_acknowledging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.workers.return_pending(h.session, _stopped())
    (relay,) = h.relays("job_returned")
    assert relay["terminal"] is not None and relay["plan"].changeId == str(_key(h, "job_returned"))
    assert h.world.capacity == {"pending": 1, "running": 0, "return_reserved": 0}
    request = next(iter(h.world.requests.values()))
    assert request["reserved"] is True and h.task["progress"] == "recovering"
    assert h.interrupted == []


def test_w4_elapsed_bound_records_a_finish_without_a_pending_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)

    def expire(connection: Any, loaded: dict[str, Any]) -> None:
        loaded["record"].update(lifecycle="expired", revision=loaded["record"]["revision"] + 1)
        for name in ("progress", "waitReasons"):
            loaded["record"].pop(name, None)

    cast(Any, h.workers).work._advance_task = expire
    h.workers.return_pending(h.session, _stopped())
    assert h.relays("job_returned") == [] and len(h.relays("job_finished")) == 1
    assert h.world.capacity == {"pending": 0, "running": 0, "return_reserved": 0}
    assert next(iter(h.world.requests.values()))["reserved"] is False


def test_w4_custody_outage_falls_back_to_the_interruption_and_keeps_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    state = copy.deepcopy((h.row, h.task, h.world.capacity))
    h.custody.available = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.return_pending(h.session, _stopped())
    assert (h.row, h.task, h.world.capacity) == state and h.interrupted == [h.job_id]


def test_w4_interrupted_sql_rolls_back_and_falls_back_to_the_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    state = copy.deepcopy((h.row, h.task, h.world.capacity, h.world.requests))
    h.world.faults["UPDATE control.work_capacity"] = OperationalError("x", {}, Exception())
    with pytest.raises(OperationalError):
        h.workers.return_pending(h.session, _stopped())
    assert (h.row, h.task, h.world.capacity, h.world.requests) == state
    assert h.world.evidence == {} and h.relays("job_returned") == []
    # The intent stays in custody; the caller's own I1 keeps every hold.
    assert _key(h, "job_returned") in h.custody.intents and h.interrupted == [h.job_id]


def test_w4_publication_interrupted_after_sql_is_published_from_the_relay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    key = _key(h, "job_returned")
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.return_pending(h.session, _stopped())
    # The I1 fallback runs, but the channel is already revoked: nothing to restrict.
    assert h.interrupted == [h.job_id] and not h.row["session_active"]
    with Pool(h.world).begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            continued.require_continued_stop(h.workers.store, cast(Any, connection), h.job_id)
    h.restart().publish_due()
    assert _published(h, key) and h.world.sql("capacity") == 1
    assert h.world.capacity == {"pending": 1, "running": 0, "return_reserved": 0}


def test_w4_owner_cancellation_after_the_intent_wins_and_the_return_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.world.faults["UPDATE control.work_capacity"] = OperationalError("x", {}, Exception())
    with pytest.raises(OperationalError):
        h.workers.return_pending(h.session, _stopped())
    key = _key(h, "job_returned")
    assert key in h.custody.intents
    # The owner cancels between the reserved intent and the retried SQL.
    h.task["cancellation"].update(state="requested")
    h.task.update(revision=h.task["revision"] + 1)
    state = copy.deepcopy((h.row, h.task, h.world.capacity, h.world.requests))
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        h.workers.return_pending(h.session, _stopped())
    # The retained intent binds the old task, so the return is refused whole.
    assert (h.row, h.task, h.world.capacity, h.world.requests) == state
    assert h.relays("job_returned") == [] and h.custody.commits(key) == 0


# -- W5 and I4: ExecutionRecovery.reconcile_stopped on a continued job ----------------------


def _interrupt(h: Harness) -> str:
    """Commit and publish the I1 interruption of the running continued channel."""
    before = _state(h.world, h.job_id)
    key = interrupt_key(h.job_id, 2, h.row["session"]["sessionId"])
    plan = SessionChangePlan(
        operation="job_interrupted",
        changeId=str(key),
        subjectId=str(h.job_id),
        mandatory=True,
        root=JobRootLink(origin="job_continued", state="published", recordHash=h.k1_hash),
        parentHash=h.k1_hash,
        before=before,
    )
    revoked = _clock(-30)
    h.row.update(session_active=False)
    h.row["job"].update(state="lost", updatedAt=revoked)
    h.row["session"].update(state="revoked", revokedAt=revoked)
    h.task.update(revision=h.task["revision"] + 1, progress="recovering")
    h.task["executionObservation"].update(state="unknown", observedAt=revoked)
    return _seed(h.world, h.custody, plan, _state(h.world, h.job_id))


def test_w5_owner_binds_the_published_interruption_and_publishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    interrupt_hash = _interrupt(h)
    revoked_at = h.row["session"]["revokedAt"]
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    (relay,) = h.relays("job_stop_reconciled")
    key = _key(h, "job_stop_reconciled")
    assert relay["plan"].changeId == str(key) and relay["terminal"] is not None
    # I4: the parent is the exact published interruption of this channel.
    assert relay["plan"].parentHash == interrupt_hash
    assert relay["after"].revokedAt == revoked_at == relay["plan"].before.revokedAt
    assert h.world.decisions == [derived_identity(key, "reconciled-decision")]
    assert h.world.capacity == {"pending": 1, "running": 0, "return_reserved": 0}


def test_w5_i4_interrupted_sql_rolls_back_and_the_retry_binds_the_same_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    interrupt_hash = _interrupt(h)
    state = copy.deepcopy((h.row, h.task, h.world.capacity, h.world.requests))
    h.world.faults["UPDATE control.work_capacity"] = OperationalError("x", {}, Exception())
    with pytest.raises(OperationalError):
        h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert (h.row, h.task, h.world.capacity, h.world.requests) == state
    assert h.world.decisions == [] and h.world.evidence == {}
    key = _key(h, "job_stop_reconciled")
    reserved = h.custody.intents[key]
    assert reserved.parentHash == interrupt_hash
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    (relay,) = h.relays("job_stop_reconciled")
    assert relay["plan"] == reserved and h.custody.commits(key) == 1
    assert h.world.capacity == {"pending": 1, "running": 0, "return_reserved": 0}


def test_w5_i4_publication_interrupted_after_sql_is_retried_without_repeating_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    _interrupt(h)
    key = _key(h, "job_stop_reconciled")
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert not _published(h, key)
    with Pool(h.world).begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            continued.require_continued_stop(h.workers.store, cast(Any, connection), h.job_id)
    # The exact retry after restart finds the committed change and only publishes it.
    h.restart()
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert _published(h, key) and h.custody.commits(key) == 1
    assert h.world.sql("capacity") == 1 and len(h.world.decisions) == 1


def test_w5_i4_two_reconciliations_have_one_winner_and_a_different_observer_conflicts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    _interrupt(h)
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    state = copy.deepcopy((h.row, h.task, h.world.capacity, h.world.relays))
    # The loser runs behind the row lock: an exact repeat changes nothing.
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert (h.row, h.task, h.world.capacity, h.world.relays) == state
    # A different stop observation of the same channel is a conflict.
    other = ProcessOutcome(execution="stopped", worker_instance="another-instance")
    with pytest.raises(ServiceFault, match="^worker_reconciliation_evidence_conflict$"):
        h.recovery.reconcile_stopped(h.job_id, other)
    assert (h.row, h.task, h.world.capacity, h.world.relays) == state
    assert len(h.world.decisions) == 1 and h.world.sql("capacity") == 1


def test_i4_a_pending_interruption_denies_reconciliation_and_keeps_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    _interrupt(h)
    h.world.relays[-1]["terminal"] = None
    state = copy.deepcopy((h.row, h.task, h.world.capacity))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert (h.row, h.task, h.world.capacity) == state and h.relays("job_stop_reconciled") == []
    assert _key(h, "job_stop_reconciled") not in h.custody.intents


def _miss_the_interruption(h: Harness) -> None:
    """Revoke the channel without a record, as after a planned stop closed its gap."""
    _interrupt(h)
    h.world.relays.pop()


def test_w5_after_a_closed_gap_extends_the_signed_start(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _harness(monkeypatch)
    _miss_the_interruption(h)
    h.world.gaps.add(("worker_jobs", h.job_id))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.recovery.reconcile_stopped(h.job_id, _stopped())
    h.world.gaps.clear()
    revoked_at = h.row["session"]["revokedAt"]
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    (relay,) = h.relays("job_stop_reconciled")
    assert relay["plan"].parentHash == h.k1_hash and relay["terminal"] is not None
    assert (relay["plan"].before.jobState, relay["plan"].before.revokedAt) == ("lost", revoked_at)
    assert h.world.capacity == {"pending": 1, "running": 0, "return_reserved": 0}
    # An exact retry releases nothing again.
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert h.world.sql("capacity") == 1 and len(h.relays("job_stop_reconciled")) == 1


@pytest.mark.parametrize("change", ["job", "session", "generation", "holder", "active"])
def test_w5_after_a_closed_gap_denies_any_other_change(
    monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    h = _harness(monkeypatch)
    _miss_the_interruption(h)
    if change == "job":
        h.row["job"]["attemptId"] = str(uuid4())
    elif change == "session":
        h.row["session"]["expiresAt"] = _clock(9_000)
    elif change == "generation":
        h.row["job"]["generation"] += 1
    elif change == "holder":
        h.row["holder"] = uuid4()
    else:
        h.row["session"]["state"] = "active"
    state = copy.deepcopy((h.row, h.task, h.world.capacity))
    with pytest.raises(ServiceFault, match="_conflict$"):
        h.recovery.reconcile_stopped(h.job_id, _stopped())
    assert (h.row, h.task, h.world.capacity) == state and h.relays("job_stop_reconciled") == []


# -- L: the restore reader over the owners' signed records -----------------------------------


def _public() -> str:
    key = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
    return base64.b64encode(key).decode("ascii")


def _read(monkeypatch: pytest.MonkeyPatch, journal: _Journal, *, signer: str | None = None) -> Any:
    """Run ``read_restore_evidence`` over the signed journal only (the source is gone)."""
    records = journal.records
    key = KeyRegistration(keyId="record-1", publicKey=signer or journal.public, state="active")
    profile = ClientProfile(
        version=1,
        socketPath="/run/custody.sock",
        custodianUid=1,
        authorityRef=AUTHORITY,
        streamId=STREAM,
        epoch=1,
        registryRevision=1,
        serviceId=SERVICE,
        keyId=PRODUCER_KEY,
        signingKeyFile="/producer.key",
        recordKeys=[key],
        checkpointKeys=[KeyRegistration(keyId="checkpoint-1", publicKey=_public(), state="active")],
        minimumCheckpointRevision=0,
        minimumHeadSequence=0,
        minimumHeadHash="0" * 64,
    )
    intents = {s.record.transactionId: s for s in records if s.record.phase == "intent"}
    commits = {s.record.transactionId: s for s in records if s.record.phase == "commit"}
    cut = len(records) + 1
    for transaction, intent in intents.items():
        if transaction not in commits:
            cut = min(cut, intent.record.sequence)

    class _Client:
        def __init__(self, path: Any) -> None:
            pass

        def __enter__(self) -> _Client:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def read_checkpoint(self, challenge: str) -> Any:
            return JournalCheckpoint.model_construct(
                authorityRef=AUTHORITY,
                streamId=STREAM,
                epoch=1,
                checkpointRevision=1,
                headSequence=len(records),
                headHash=records[-1].recordHash,
                completeThrough=cut - 1,
                coverageScopes=[],
                stateRoot=None,
                unresolvedCount=len(intents) - len(commits),
                challenge=challenge,
            )

        def iter_records(self, *, after_sequence: int, limit: int) -> Iterator[SignedRecord]:
            return iter(records[after_sequence : after_sequence + limit])

    monkeypatch.setattr(restore_journal, "_profile", lambda path: (profile, (1,)))
    monkeypatch.setattr(restore_journal, "JournalClient", _Client)
    return restore_journal.read_restore_evidence(cast(Any, "/profile.json"), AUTHORITY)


def _committed(evidence: Any, operation: str) -> list[Any]:
    return [
        signed.record.data
        for signed in evidence.records
        if signed.record.phase == "commit"
        and isinstance(signed.record.data, SessionChangeCapsule)
        and signed.record.data.plan.operation == operation
    ]


def _commit_hash(evidence: Any, operation: str) -> str:
    (signed,) = [
        signed
        for signed in evidence.records
        if signed.record.phase == "commit"
        and isinstance(signed.record.data, SessionChangeCapsule)
        and signed.record.data.plan.operation == operation
    ]
    return cast(str, signed.recordHash)


def _lose_source(h: Harness) -> dict[str, tuple[SessionChangePlan, Any]]:
    """Return the committed source relays, then drop every source row and payload."""
    relays = {entry["plan"].operation: (entry["plan"], entry["after"]) for entry in h.relays()}
    h.world.restore(World().snapshot())
    return relays


def test_l_restore_replays_w1_w2_w3_with_original_identities_clocks_and_limits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    expires_at = h.row["session"]["expiresAt"]
    h.recovery.checkpoint(h.session, {"step": 1}, PROFILE)
    replaced = h.workers.replace_session(h.session)
    h.workers.finish(replaced, _failed(), "absent")
    source = _lose_source(h)
    evidence = _read(monkeypatch, h.custody.journal)
    assert evidence.checkpoint.unresolvedCount == 0
    for operation in ("job_continued", "checkpoint_saved", "session_replaced", "job_finished"):
        (capsule,) = _committed(evidence, operation)
        assert (capsule.plan, capsule.after) == source[operation]
    (w1,) = _committed(evidence, "session_replaced")
    # The replacement keeps the captured channel bound (I6) and the derived identity.
    assert w1.after.expiresAt == w1.plan.before.expiresAt == expires_at
    assert w1.after.sessionId == str(continued.replacement_session_id(h.job_id, 2))
    assert w1.plan.parentHash == _commit_hash(evidence, "job_continued")
    (w3,) = _committed(evidence, "job_finished")
    assert w3.plan.parentHash == _commit_hash(evidence, "session_replaced")
    assert w3.plan.before.generation == 3 and w3.after.revokedAt is not None
    assert w3.plan.before.capacity == CapacityFacts(pending=0, running=1, returnReserved=1)
    assert w3.after.capacity == CapacityFacts(pending=0, running=0, returnReserved=0)
    assert w3.after.stopEvidence.evidenceId == str(continued.stop_evidence_id(h.job_id, 3))
    (w2,) = _committed(evidence, "checkpoint_saved")
    assert w2.after.chargedBytes == 8192 + len(rfc8785.dumps({"step": 1}))
    # Only a registered producer key authenticates the replayed prefix.
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _read(monkeypatch, h.custody.journal, signer=_public())


def test_l_a_terminal_lost_with_the_source_leaves_the_published_prefix_authoritative(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    h.custody.publish_failures = 1
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.workers.return_pending(h.session, _stopped())
    _lose_source(h)
    evidence = _read(monkeypatch, h.custody.journal)
    # W4's intent stays unresolved; no terminal is invented for it.
    pending = evidence.records[-1]
    assert pending.record.phase == "intent"
    assert pending.record.data.plan.operation == "job_returned"
    assert evidence.checkpoint.unresolvedCount == 1
    assert evidence.checkpoint.completeThrough == pending.record.sequence - 1
    assert _committed(evidence, "job_returned") == []
    # The latest published state keeps the running and return holds and an unknown execution.
    (k1,) = _committed(evidence, "job_continued")
    assert k1.after.capacity == CapacityFacts(pending=0, running=1, returnReserved=1)
    assert (k1.after.jobState, k1.after.executionObservation) == ("starting", "unknown")


def test_l_restore_replays_the_interruption_and_the_reconciled_stop_it_authorized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    interrupt_hash = _interrupt(h)
    session_id, revoked_at = h.row["session"]["sessionId"], h.row["session"]["revokedAt"]
    h.recovery.reconcile_stopped(h.job_id, _stopped())
    source = _lose_source(h)
    evidence = _read(monkeypatch, h.custody.journal)
    (i1,) = _committed(evidence, "job_interrupted")
    assert (i1.plan, i1.after) == source["job_interrupted"]
    assert _commit_hash(evidence, "job_interrupted") == interrupt_hash
    # I1: the original channel, generation and revocation clock; every hold kept.
    assert (i1.after.sessionId, i1.after.generation, i1.after.revokedAt) == (
        session_id,
        2,
        revoked_at,
    )
    assert i1.after.capacity == i1.plan.before.capacity
    assert (i1.after.jobState, i1.after.executionObservation) == ("lost", "unknown")
    assert i1.after.stopEvidence is None
    (w5,) = _committed(evidence, "job_stop_reconciled")
    assert (w5.plan, w5.after) == source["job_stop_reconciled"]
    # I4: the reconciled stop names that exact published record and keeps its clock.
    assert w5.plan.parentHash == interrupt_hash
    assert w5.plan.before.revokedAt == w5.after.revokedAt == revoked_at
    assert w5.after.stopEvidence.evidenceId == str(continued.stop_evidence_id(h.job_id, 2))


def test_l_a_restored_running_job_stays_unknown_and_keeps_its_captured_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _harness(monkeypatch)
    # The protected snapshot holds the W6 running row; custody holds only K1.
    snapshot = copy.deepcopy(h.row)
    assert snapshot["job"]["state"] == "running"
    _lose_source(h)
    evidence = _read(monkeypatch, h.custody.journal)
    commits = [s.record.data for s in evidence.records if s.record.phase == "commit"]
    (k1,) = commits
    # W6 has no record: restore never learns "running", let alone a stop.
    assert (k1.after.jobState, k1.after.executionObservation) == ("starting", "unknown")
    assert k1.after.capacity == CapacityFacts(pending=0, running=1, returnReserved=1)
    captured = datetime.fromisoformat(k1.after.expiresAt)
    for revoked, expected in (
        (captured + timedelta(hours=1), captured),  # A later revocation never extends.
        (captured - timedelta(minutes=5), captured - timedelta(minutes=5)),
    ):
        restored = copy.deepcopy(snapshot)
        revoke_restored_credentials("worker_jobs", restored, revoked)
        assert restored["job"] == snapshot["job"]  # Still running; no stop evidence.
        assert restored["session_active"] is False
        assert restored["session"]["state"] == "revoked"
        assert datetime.fromisoformat(restored["session"]["expiresAt"]) == expected


def _decision(**changes: Any) -> DecisionJobState:
    job = str(uuid4())
    values: dict[str, Any] = {
        "jobId": job,
        "role": "policy_check",
        "holderId": str(uuid4()),
        "sessionId": str(uuid4()),
        "quotaOwnerId": str(uuid5(UUID(job), "decision-launch")),
        "handlerSha256": "1" * 64,
        "contextSha256": "2" * 64,
        "jobState": "running",
        "sessionState": "active",
        "occupied": True,
        "outcome": "running",
        "jobSha256": "3" * 64,
        "sessionRecordSha256": "4" * 64,
        "createdAt": "2026-11-22T12:00:00Z",
        "expiresAt": "2026-11-22T15:00:00Z",
    }
    return DecisionJobState.model_validate(values | changes)


@pytest.mark.parametrize("terminal", [True, False])
def test_l_restore_replays_d4_with_the_lost_close_clock_or_keeps_the_slot(
    monkeypatch: pytest.MonkeyPatch, terminal: bool
) -> None:
    custody = Custody()
    running = _decision()
    job = UUID(running.jobId)
    launch = SessionChangePlan(
        operation="decision_prepared",
        changeId=str(uuid5(job, "decision_prepared")),
        subjectId=running.jobId,
        mandatory=False,
        before=None,
    )
    custody.intent(launch)
    launched = custody.commit(launch, running)
    root = JobRootLink(origin="decision_prepared", state="published", recordHash=launched)
    lost = running.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": "2026-11-22T12:30:00Z",
            "outcome": "error",
        }
    )
    close = SessionChangePlan(
        operation="decision_lost",
        changeId=str(uuid5(job, "decision_lost")),
        subjectId=running.jobId,
        mandatory=True,
        root=root,
        parentHash=launched,
        before=running,
    )
    custody.intent(close)
    closed = custody.commit(close, lost)
    reconcile = SessionChangePlan(
        operation="decision_reconciled",
        changeId=str(uuid5(job, "decision_reconciled")),
        subjectId=running.jobId,
        mandatory=False,
        root=root,
        parentHash=closed,
        before=lost,
    )
    reconciled = lost.model_copy(
        update={
            "jobState": "stopped",
            "occupied": False,
            "outcome": "interrupted",
            "stopEvidence": StopEvidenceFacts(
                evidenceId=str(derived_identity(job, "decision-evidence:decision_reconciled")),
                evidenceSha256="5" * 64,
                state="stopped",
                generation=1,
                observedAt="2026-11-22T13:00:00Z",
                workerInstanceSha256="6" * 64,
            ),
        }
    )
    custody.intent(reconcile)
    if terminal:
        custody.commit(reconcile, reconciled)
    evidence = _read(monkeypatch, custody.journal)
    (d3,) = _committed(evidence, "decision_lost")
    assert d3.after == lost and d3.after.occupied
    if terminal:
        (d4,) = _committed(evidence, "decision_reconciled")
        # D4 keeps the original revocation clock of the lost close and the slot is freed
        # only with installed stop evidence.
        assert d4.after == reconciled and d4.after.revokedAt == lost.revokedAt
        assert d4.plan.parentHash == _commit_hash(evidence, "decision_lost")
        assert evidence.checkpoint.unresolvedCount == 0
    else:
        # Without its terminal the D4 intent stays unknown; D3 keeps the slot occupied.
        assert _committed(evidence, "decision_reconciled") == []
        assert evidence.checkpoint.unresolvedCount == 1
        assert evidence.records[-1].record.data.plan == reconcile
