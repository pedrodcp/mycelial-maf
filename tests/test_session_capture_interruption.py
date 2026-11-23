"""Mandatory interruption, the restart sweep and their guards (ticket 47 WP1).

Rows I1, I2, I3, I5, I6 and W6 of the session matrix. The owning methods
(``WorkerStore.interrupted``, ``poll``, the error paths of ``run_prepared`` and
``return_pending``, and ``TaskCancellation.settle_pending``) run against an
in-memory capture that mirrors ``SessionCapture``'s custody contract and a
scripted connection whose transactions roll back on error. The checks cover
ordering (intent before mutation, relay in the owning transaction, terminal
after commit), custody outage (the restriction commits with a gap and
dependents stay denied), interrupted SQL and publication, exact retry and
restart keys, concurrent sweeps, bounded batches, legacy behaviour and the
source-side W6 binding of the exact running row. Real PostgreSQL and custody
behaviour is covered by ``tests/integration/test_recovery_session_interruption_postgres.py``.
"""

from __future__ import annotations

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
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from mycelial.services import workers as workers_module
from mycelial.services.cancellation import TaskCancellation
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    JobChannelState,
    JobRootLink,
    SessionChangePlan,
    mandatory_rule,
)
from mycelial.services.recovery_session_changes import JobChain, PreparedSession
from mycelial.services.recovery_worker_interruption import (
    INTERRUPT_BATCH,
    INTERRUPT_PAGES,
    interrupt_key,
    interruption_published,
    job_channel_state,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.work import timestamp
from mycelial.services.workers import WorkerSession, WorkerStore
from mycelial.trusted_process import ProcessOutcome

AGENT = str(uuid4())
LAUNCH_HASH = "1" * 64
HEAD_HASH = "2" * 64
# A distinctive token verifier: it must never reach a session record.
VERIFIER = "5e" * 32


def _sha(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _clock(seconds: int) -> str:
    return timestamp(datetime.now(UTC) + timedelta(seconds=seconds))


def _ref() -> dict[str, str]:
    return {"name": "echo", "version": "1", "sha256": "a" * 64}


def _job_rows(
    holder: UUID,
    *,
    state: str = "running",
    lifecycle: str = "open",
    cancellation: str = "none",
    expires_in: int = 3600,
    job_id: UUID | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build one valid capability job row and its task, as ``_prepare`` stores them."""
    job_id = job_id or uuid4()
    task_id = uuid4()
    created = _clock(-120)
    complete_by = _clock(expires_in)
    context = {
        "kind": "task",
        "taskRef": {"agentId": AGENT, "taskId": str(task_id)},
        "rootGoalRef": {"agentId": AGENT, "goalId": str(uuid4())},
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "completeBy": complete_by,
    }
    job = {
        "jobId": str(job_id),
        "agentId": AGENT,
        "attemptId": str(uuid4()),
        "generation": 1,
        "context": context,
        "role": "capability",
        "handlerRef": _ref(),
        "launchProfileRef": _ref(),
        "contractRef": {"providerAgentId": AGENT, "name": "echo", "version": "1"}
        | {"sha256": "b" * 64},
        "inputRefs": [],
        "state": state,
        "createdAt": created,
        "updatedAt": created,
        "completeBy": complete_by,
    }
    session = {
        "sessionId": str(uuid4()),
        "agentId": AGENT,
        "jobId": str(job_id),
        "generation": 1,
        "context": context,
        "role": "capability",
        "scopes": ["job:input:read", "job:result:write", "job:action:request"],
        "issuedAt": created,
        "expiresAt": complete_by,
        "state": "active",
    }
    row = {
        "job_id": job_id,
        "task_id": task_id,
        "holder": holder,
        "coordinator_generation": 2,
        "session_sha256": VERIFIER,
        "session_active": True,
        "job": job,
        "session": session,
        "result_id": uuid4(),
        "delete_by": datetime.now(UTC) + timedelta(hours=2),
    }
    record: dict[str, Any] = {
        "revision": 3,
        "updatedAt": created,
        "lifecycle": lifecycle,
        "executionObservation": {
            "state": "running" if state == "running" else "unknown",
            "observedAt": created,
        },
        "cancellation": {"state": cancellation, "updatedAt": created, "childrenStopState": "none"},
    }
    if lifecycle == "open":
        record |= {"progress": "running", "waitReasons": []}
    task = {
        "task_id": task_id,
        "requester_id": uuid4(),
        "request_id": uuid4(),
        "record": record,
    }
    return row, task


# -- In-memory source and capture ------------------------------------------------


@dataclass
class _Result:
    rows: list[dict[str, Any]] = field(default_factory=list)

    def mappings(self) -> _Result:
        return self

    def one(self) -> dict[str, Any]:
        assert len(self.rows) == 1
        return self.rows[0]

    def one_or_none(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None

    def scalar_one_or_none(self) -> Any:
        return next(iter(self.rows[0].values())) if self.rows else None

    def scalar_one(self) -> Any:
        assert len(self.rows) == 1
        return next(iter(self.rows[0].values()))

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.rows)


@dataclass
class QuotaRule:
    """Mirror ``QuotaCaptureTransaction``'s owner rule for one SQL transaction.

    An ordinary charge without an owner fails with ``journal_capture_pending``.
    A safety charge without an owner, or with an owner while quota custody is
    down, records a quota gap; the transaction then raises after commit.
    """

    custody: bool = True
    instance: UUID = field(default_factory=uuid4)
    owner: Any = None
    charges: list[tuple[UUID, bool]] = field(default_factory=list)
    gap: bool = False

    def bind(self, owner: Any) -> None:
        if self.owner is None and not self.charges:
            self.owner = owner

    def prepare(self, kind: str, *, safety: bool) -> None:
        if self.owner is None and not safety:
            raise ServiceFault("journal_capture_pending")
        if self.owner is None or not self.custody:
            self.gap = True
            return
        self.charges.append((self.owner.operation, safety))


@dataclass
class World:
    """Owning rows, capture state and an ordered effect log, with rollback."""

    rows: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    tasks: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    capacity: dict[str, int] = field(
        default_factory=lambda: {"pending": 0, "running": 1, "return_reserved": 1}
    )
    relays: dict[UUID, list[Any]] = field(default_factory=dict)
    gaps: set[tuple[str, UUID]] = field(default_factory=set)
    events: list[tuple[str, Any]] = field(default_factory=list)
    statements: list[str] = field(default_factory=list)
    transactions: int = 0
    selected: list[list[UUID]] = field(default_factory=list)
    # Decision 54: emulate ``RuntimePool``'s quota collector when set.
    accounting: bool = False
    quota_custody: bool = True
    quota_fails_before_commit: bool = False
    quotas: list[QuotaRule] = field(default_factory=list)

    def add(self, row: dict[str, Any], task: dict[str, Any]) -> None:
        self.rows[row["job_id"]] = row
        self.tasks[task["task_id"]] = task

    def by_task(self, task: UUID) -> dict[str, Any]:
        return next(row for row in self.rows.values() if row["task_id"] == task)

    def snapshot(self) -> tuple[Any, ...]:
        return copy.deepcopy((self.rows, self.tasks, self.capacity, self.relays, self.gaps))

    def restore(self, state: tuple[Any, ...]) -> None:
        self.rows, self.tasks, self.capacity, self.relays, self.gaps = state


@dataclass
class Connection:
    world: World
    info: dict[str, Any] = field(default_factory=dict)

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        """Roll back only the savepoint's own effects when its block raises."""
        state = self.world.snapshot()
        try:
            yield
        except BaseException:
            self.world.restore(state)
            self.world.events.append(("savepoint_rollback", None))
            raise

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        values = parameters or {}
        world = self.world
        world.statements.append(sql)
        if "FROM control.storage_usage FOR UPDATE" in sql:
            return _Result()
        if "FROM control.worker_jobs WHERE session_active AND" in sql:
            own = values["id"]
            matches = [
                row
                for row in world.rows.values()
                if row["session_active"]
                and (row["holder"] != values["holder"] or row["job_id"] == own)
            ]
            # Honour the statement's own ordering: the caller's job first, then job ID.
            first = "(job_id=:id) IS TRUE DESC" in sql
            matches.sort(key=lambda row: (first and row["job_id"] != own, str(row["job_id"])))
            page = matches[: values["limit"]]
            world.selected.append([row["job_id"] for row in page])
            return _Result(copy.deepcopy(page))
        if "FROM control.work_capacity" in sql:
            return _Result([dict(world.capacity)])
        if sql.startswith("SELECT EXISTS(SELECT FROM control.worker_jobs WHERE job_id=ANY"):
            wanted = {UUID(value) for value in values["ids"]}
            active = any(row["session_active"] for job, row in world.rows.items() if job in wanted)
            return _Result([{"exists": active}])
        if sql.startswith("UPDATE control.worker_jobs SET session_active=false"):
            row = world.rows[values["id"]]
            row.update(
                session_active=False,
                job=json.loads(values["job"]),
                session=json.loads(values["session"]),
            )
            return _Result()
        if sql.startswith("UPDATE control.worker_jobs SET job="):
            world.rows[values["id"]]["job"] = json.loads(values["job"])
            return _Result()
        if "SELECT job FROM control.worker_jobs WHERE task_id" in sql:
            # The pre-ticket-47 settlement query, kept so a reverted guard fails on behaviour.
            return _Result([{"job": copy.deepcopy(world.by_task(values["task"])["job"])}])
        if "SELECT job_id,job,session FROM control.worker_jobs WHERE task_id" in sql:
            row = world.by_task(values["task"])
            return _Result([copy.deepcopy({key: row[key] for key in ("job_id", "job", "session")})])
        raise AssertionError(sql)


@dataclass
class Pool:
    world: World

    @contextmanager
    def begin(self) -> Iterator[Connection]:
        state = self.world.snapshot()
        self.world.transactions += 1
        connection = Connection(self.world)
        quota = None
        if self.world.accounting:
            quota = QuotaRule(custody=self.world.quota_custody)
            self.world.quotas.append(quota)
            connection.info[QUOTA_CAPTURE] = quota
        try:
            yield connection
            if quota is not None and quota.gap and self.world.quota_fails_before_commit:
                raise ServiceFault("journal_capture_pending")
        except BaseException:
            self.world.restore(state)
            self.world.events.append(("rollback", None))
            raise
        self.world.events.append(("commit", None))
        if quota is not None and quota.gap:
            # ``RuntimePool.begin``: committed, but the quota proof is pending.
            raise ServiceFault("journal_capture_pending")


@dataclass
class FakeSession:
    """Mirror ``SessionCapture``'s custody contract without a journal or database."""

    world: World
    enabled: bool = True
    custody: bool = True
    publishable: bool = True
    prepared: list[SessionChangePlan] = field(default_factory=list)

    def active(self, connection: Any) -> bool:
        return self.enabled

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
        **_: Any,
    ) -> PreparedSession | None:
        if not self.enabled:
            return None
        try:
            plan = SessionChangePlan(
                operation=operation,
                changeId=str(key),
                subjectId=str(subject),
                mandatory=mandatory_rule(operation) == "always",
                root=root,
                parentHash=parent_hash,
                before=before,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        # Custody keeps the intent even if the owning transaction rolls back.
        self.prepared.append(plan)
        self.world.events.append(("prepare", key))
        if not self.custody:
            return PreparedSession(plan, None, None, True)
        receipt = SimpleNamespace(
            transactionId=str(uuid5(key, "transaction")),
            bindingSha256=hashlib.sha256(plan.model_dump_json().encode()).hexdigest(),
        )
        return PreparedSession(plan, cast(Any, object()), cast(Any, receipt), plan.mandatory)

    def retain_gap(self, connection: Any, family: str, subject: UUID, key: UUID) -> None:
        self.world.gaps.add((family, subject))
        self.world.events.append(("gap", key))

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
        # Like ``SessionCapture.save``: the relay's charge goes through the quota
        # collector, as a safety charge for a mandatory change.
        quota = connection.info.get(QUOTA_CAPTURE)
        if quota is not None:
            quota.prepare("storage", safety=prepared.mandatory)
        self.world.relays[prepared.key] = [prepared.plan, after, False]
        self.world.events.append(("save", prepared.key))

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        self.world.events.append(("publish", key))
        if not (self.custody and self.publishable):
            raise ServiceFault("journal_unavailable")
        if key in self.world.relays:
            self.world.relays[key][2] = True

    def publish_due(self) -> None:
        for key, (_, _, published) in list(self.world.relays.items()):
            if not published:
                self.publish(key)

    def pending(self, connection: Any, family: str, subject: UUID) -> bool:
        return (family, subject) in self.world.gaps or any(
            plan.family == family and UUID(plan.subjectId) == subject and not published
            for plan, _, published in self.world.relays.values()
        )

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        if self.enabled and self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")

    def latest_state(self, connection: Any, family: str, subject: UUID) -> Any:
        self.require(connection, family, subject)
        matches = [
            after
            for plan, after, _ in self.world.relays.values()
            if plan.family == family and UUID(plan.subjectId) == subject
        ]
        return matches[-1] if matches else None


def _chain(state: str = "published") -> JobChain:
    if state == "uncaptured":
        return JobChain(JobRootLink(origin="worker_launch", state="uncaptured"), None, None)
    root = JobRootLink.model_validate(
        {"origin": "worker_launch", "state": state, "recordHash": LAUNCH_HASH}
    )
    return JobChain(root, HEAD_HASH if state == "published" else None, 1)


@pytest.fixture
def chain(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Install a controllable ``job_root`` for the owning module."""
    holder: dict[str, Any] = {"chain": _chain(), "calls": 0}

    def resolve(store: Any, connection: Any, job_id: UUID) -> JobChain:
        holder["calls"] += 1
        value = holder["chain"]
        if isinstance(value, Exception):
            raise value
        return cast(JobChain, value)

    monkeypatch.setattr(workers_module, "job_root", resolve)
    return holder


def _workers(world: World, capture: FakeSession, holder: UUID | None = None) -> WorkerStore:
    workers = object.__new__(WorkerStore)
    pool = Pool(world)
    store = SimpleNamespace(session=capture, pools=SimpleNamespace(ordinary=pool, control=pool))

    def save_task(connection: Any, task: dict[str, Any]) -> None:
        world.tasks[task["task_id"]] = copy.deepcopy(task)
        world.events.append(("task", task["record"]["revision"]))

    seams = cast(Any, workers)
    seams.work = SimpleNamespace(fence=lambda connection, generation: 2, _save_task=save_task)
    seams.store = store
    seams.holder = holder or uuid4()
    seams.staging_root = None
    seams.staging = None
    seams.restricted = None
    seams.running_roots = set()
    seams.running_lock = threading.Lock()
    seams._task = lambda connection, task_id: (copy.deepcopy(world.tasks[task_id]), {})
    return workers


def _interruptions(capture: FakeSession) -> list[SessionChangePlan]:
    return [plan for plan in capture.prepared if plan.operation == "job_interrupted"]


# -- I1: the runtime's own job ----------------------------------------------------


def test_own_job_interruption_is_mandatory_bound_and_published_after_commit(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    row, task = _job_rows(workers.holder, cancellation="requested")
    world.add(row, task)
    original = copy.deepcopy(row)
    workers.interrupted(row["job_id"])

    (plan,) = _interruptions(capture)
    key = uuid5(row["job_id"], f"interrupt:1:{row['session']['sessionId']}")
    assert (
        UUID(plan.changeId) == key == interrupt_key(row["job_id"], 1, row["session"]["sessionId"])
    )
    assert plan.mandatory and plan.scopes == ["child", "session"]
    assert plan.root is not None and plan.root.state == "published"
    assert (plan.root.origin, plan.root.recordHash, plan.parentHash) == (
        "worker_launch",
        LAUNCH_HASH,
        HEAD_HASH,
    )
    before = plan.before
    assert isinstance(before, JobChannelState)
    # The before state binds the exact stored job, session and task JSON.
    assert before.jobSha256 == _sha(original["job"])
    assert before.sessionRecordSha256 == _sha(original["session"])
    assert before.taskSha256 == _sha(task["record"]) and before.taskRevision == 3
    stored, after_task = world.rows[row["job_id"]], world.tasks[task["task_id"]]
    _, after, published = world.relays[key]
    assert published
    assert (after.jobState, after.sessionState) == ("lost", "revoked")
    assert (after.sessionId, after.generation) == (before.sessionId, before.generation)
    assert after.expiresAt == original["session"]["expiresAt"]
    assert after.revokedAt == stored["session"]["revokedAt"]
    assert after.capacity == CapacityFacts(pending=0, running=1, returnReserved=1)
    assert after.jobSha256 == _sha(stored["job"]) and after.taskSha256 == _sha(after_task["record"])
    assert (after.taskProgress, after.executionObservation) == ("recovering", "unknown")
    assert after.cancellationState == "unconfirmed" and after.stopEvidence is None
    # Interruption keeps capacity and never proves stopping.
    assert world.capacity == {"pending": 0, "running": 1, "return_reserved": 1}
    assert stored["job"]["state"] == "lost" and "supervisorEvidenceRef" not in stored["job"]
    # Intent before mutation, relay inside the transaction, terminal after commit.
    order = [event for event, _ in world.events]
    assert order == ["prepare", "task", "save", "commit", "publish"]
    # No token verifier, session token or task body reaches the record.
    encoded = plan.model_dump_json() + after.model_dump_json()
    assert VERIFIER not in encoded and "taskRef" not in encoded


def test_custody_outage_commits_the_restriction_with_a_sticky_gap(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world, custody=False)
    workers = _workers(world, capture)
    row, task = _job_rows(workers.holder)
    world.add(row, task)
    workers.interrupted(row["job_id"])
    stored = world.rows[row["job_id"]]
    assert not stored["session_active"] and stored["job"]["state"] == "lost"
    assert world.tasks[task["task_id"]]["record"]["progress"] == "recovering"
    assert ("worker_jobs", row["job_id"]) in world.gaps and not world.relays
    assert world.capacity == {"pending": 0, "running": 1, "return_reserved": 1}
    assert ("publish", UUID(_interruptions(capture)[0].changeId)) not in world.events
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require(None, "worker_jobs", row["job_id"])
    # The gap is sticky: custody returning publishes nothing and keeps dependents denied.
    capture.custody = True
    capture.publish_due()
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require(None, "worker_jobs", row["job_id"])


def test_interrupted_sql_rolls_back_and_an_exact_retry_reuses_the_key_and_ids(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    row, task = _job_rows(workers.holder)
    world.add(row, task)
    seams = cast(Any, workers)
    real_save = seams.work._save_task

    def failing(connection: Any, value: dict[str, Any]) -> None:
        raise OperationalError("UPDATE", {}, Exception("connection lost"))

    seams.work._save_task = failing
    with pytest.raises(OperationalError):
        workers.interrupted(row["job_id"])
    assert world.rows[row["job_id"]]["session_active"] and not world.relays and not world.gaps
    seams.work._save_task = real_save
    workers.interrupted(row["job_id"])
    first, retry = _interruptions(capture)
    # Same key, same before state, same root: custody sees one exact retry.
    assert first == retry
    assert list(world.relays) == [UUID(first.changeId)]
    # A later call is a no-op on the already revoked channel.
    workers.interrupted(row["job_id"])
    assert len(_interruptions(capture)) == 2


def test_publication_failure_leaves_the_relay_pending_until_publish_due(
    chain: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World()
    capture = FakeSession(world, publishable=False)
    workers = _workers(world, capture)
    row, task = _job_rows(workers.holder)
    world.add(row, task)
    workers.interrupted(row["job_id"])
    key = UUID(_interruptions(capture)[0].changeId)
    assert world.relays[key][2] is False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require(None, "worker_jobs", row["job_id"])
    # The next poll resumes publication after its own mandatory sweep.
    for name in (
        "publish_pending_stop",
        "publish_pending_replacement",
        "publish_pending_checkpoint",
        "publish_pending_launch",
    ):
        monkeypatch.setattr(workers_module, name, lambda store: None)
    seams = cast(Any, workers)
    seams.executions = set()
    seams.scheduler = SimpleNamespace(candidates=lambda: [])
    capture.publishable = True
    workers.poll()
    assert world.relays[key][2] is True
    # A repeated publication changes nothing in the source.
    assert world.rows[row["job_id"]]["job"]["state"] == "lost"


def test_unrepresentable_facts_or_an_unauthenticated_root_still_restrict(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    legacy, legacy_task = _job_rows(workers.holder)
    legacy["coordinator_generation"] = 0  # A legacy fact the closed types cannot represent.
    world.add(legacy, legacy_task)
    workers.interrupted(legacy["job_id"])
    assert ("worker_jobs", legacy["job_id"]) in world.gaps
    assert world.rows[legacy["job_id"]]["job"]["state"] == "lost"

    chain["chain"] = ServiceFault("worker_launch_evidence_conflict", 409)
    row, task = _job_rows(workers.holder)
    world.add(row, task)
    workers.interrupted(row["job_id"])
    assert ("worker_jobs", row["job_id"]) in world.gaps and not world.relays
    assert not world.rows[row["job_id"]]["session_active"]


def test_a_database_error_before_the_mutation_still_commits_the_batch_with_a_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Review C-4: a failed read rolls back its savepoint only, never the whole page."""
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    failing, failing_task = _job_rows(uuid4())
    healthy, healthy_task = _job_rows(uuid4())
    world.add(failing, failing_task)
    world.add(healthy, healthy_task)
    reset = OperationalError("SELECT", {}, Exception("connection reset"))

    def resolve(store: Any, connection: Any, job_id: UUID) -> JobChain:
        if job_id == failing["job_id"]:
            raise reset
        return _chain()

    monkeypatch.setattr(workers_module, "job_root", resolve)
    workers.interrupted()
    assert ("savepoint_rollback", None) in world.events
    assert ("commit", None) in world.events and ("rollback", None) not in world.events
    # Both channels are revoked in the same committed page; the failed read
    # falls back to a gap and the other job still gets its relay.
    assert not world.rows[failing["job_id"]]["session_active"]
    assert not world.rows[healthy["job_id"]]["session_active"]
    assert ("worker_jobs", failing["job_id"]) in world.gaps
    assert ("worker_jobs", healthy["job_id"]) not in world.gaps
    assert [UUID(plan.subjectId) for plan in _interruptions(capture)] == [healthy["job_id"]]


# -- I3: unpublished or uncaptured roots -------------------------------------------


@pytest.mark.parametrize("state", ["pending", "uncaptured"])
@pytest.mark.parametrize("custody", [True, False])
def test_unpublished_or_legacy_root_is_marked_and_never_names_a_parent(
    chain: dict[str, Any], state: str, custody: bool
) -> None:
    chain["chain"] = _chain(state)
    world = World()
    capture = FakeSession(world, custody=custody)
    workers = _workers(world, capture)
    row, task = _job_rows(uuid4())
    world.add(row, task)
    workers.interrupted()
    (plan,) = _interruptions(capture)
    assert plan.root is not None and plan.root.state == state and plan.parentHash is None
    assert plan.root.recordHash == (LAUNCH_HASH if state == "pending" else None)
    assert world.rows[row["job_id"]]["job"]["state"] == "lost"
    if custody:
        assert world.relays[UUID(plan.changeId)][2] is True
    else:
        assert ("worker_jobs", row["job_id"]) in world.gaps
    # An unpublished or uncaptured root never authorizes an ordinary dependent.
    with pytest.raises(ServiceFault):
        chain["chain"].require_published()


def test_a_published_root_without_a_parent_is_refused_and_gaps() -> None:
    row, task = _job_rows(uuid4())
    before = job_channel_state(row, task, CapacityFacts(pending=0, running=1, returnReserved=1))
    published = JobRootLink(origin="worker_launch", state="published", recordHash=LAUNCH_HASH)
    with pytest.raises(ValidationError, match="session_parent_required"):
        SessionChangePlan(
            operation="job_interrupted",
            changeId=str(uuid4()),
            subjectId=before.jobId,
            mandatory=True,
            root=published,
            before=before,
        )


# -- I2: the restart sweep ---------------------------------------------------------


def test_restart_sweep_is_bounded_ordered_and_resumes_with_the_same_keys(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    other = uuid4()
    total = INTERRUPT_BATCH * INTERRUPT_PAGES + 5
    for _ in range(total):
        world.add(*_job_rows(other))
    own, own_task = _job_rows(workers.holder)
    world.add(own, own_task)
    workers.interrupted()
    # One poll handles at most 16 pages of 16 jobs, each page in its own transaction.
    assert world.transactions == INTERRUPT_PAGES
    assert all(len(page) <= INTERRUPT_BATCH for page in world.selected)
    revoked = [job for job, row in world.rows.items() if not row["session_active"]]
    assert len(revoked) == INTERRUPT_BATCH * INTERRUPT_PAGES
    ordered = [job for page in world.selected for job in page]
    assert ordered == sorted(ordered, key=str)
    # The runtime's own active job is never swept (only I1 revokes it).
    assert world.rows[own["job_id"]]["session_active"]
    keys = {UUID(plan.changeId) for plan in _interruptions(capture)}
    workers.interrupted()
    assert sum(not row["session_active"] for row in world.rows.values()) == total
    assert (
        {
            interrupt_key(job, 1, row["session"]["sessionId"])
            for job, row in world.rows.items()
            if job != own["job_id"]
        }
        == {UUID(plan.changeId) for plan in _interruptions(capture)}
        >= keys
    )
    assert len(world.relays) == total and all(
        published for _, _, published in world.relays.values()
    )


def test_own_job_is_interrupted_first_even_behind_a_long_sweep(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    for _ in range(INTERRUPT_BATCH * INTERRUPT_PAGES + 1):
        world.add(*_job_rows(uuid4()))
    own, own_task = _job_rows(workers.holder, job_id=UUID("ffffffff-ffff-4fff-bfff-ffffffffffff"))
    world.add(own, own_task)
    workers.interrupted(own["job_id"])
    assert world.selected[0][0] == own["job_id"]
    assert not world.rows[own["job_id"]]["session_active"]


def test_two_runtimes_sweeping_record_one_interruption_per_channel(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world)
    first, second = _workers(world, capture), _workers(world, capture)
    row, task = _job_rows(uuid4())
    world.add(row, task)
    first.interrupted()
    second.interrupted()
    # The second sweep finds the revoked channel no longer active and changes nothing.
    assert len(_interruptions(capture)) == 1 and len(world.relays) == 1
    assert world.tasks[task["task_id"]]["record"]["revision"] == 4


def test_an_expired_or_closed_task_keeps_its_original_clocks_when_swept(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    # The channel expired and its task expired while the job row stayed active.
    row, task = _job_rows(uuid4(), lifecycle="expired", expires_in=-30)
    world.add(row, task)
    workers.interrupted()
    (plan,) = _interruptions(capture)
    _, after, published = world.relays[UUID(plan.changeId)]
    assert published and after.taskLifecycle == "expired" and after.taskProgress is None
    # Restore keeps the original captured expiry, never a later clock.
    assert after.expiresAt == row["session"]["expiresAt"]
    assert after.jobCreatedAt == row["job"]["createdAt"]


def test_interruption_validation_refuses_a_changed_lifecycle_or_progress() -> None:
    row, task = _job_rows(uuid4())
    capacity = CapacityFacts(pending=0, running=1, returnReserved=1)
    before = job_channel_state(row, task, capacity)
    plan = SessionChangePlan(
        operation="job_interrupted",
        changeId=str(uuid4()),
        subjectId=before.jobId,
        mandatory=True,
        root=JobRootLink(origin="worker_launch", state="uncaptured"),
        before=before,
    )
    lost = before.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": _clock(0),
            "taskProgress": "recovering",
            "executionObservation": "unknown",
        }
    )
    plan.validate_completion(lost)
    for wrong in (
        lost.model_copy(update={"taskLifecycle": "failed", "taskProgress": None}),
        lost.model_copy(update={"taskProgress": None}),
        lost.model_copy(update={"taskProgress": "ready"}),
    ):
        with pytest.raises(ValueError, match="session_interruption"):
            plan.validate_completion(wrong)


def test_inactive_capture_keeps_the_legacy_revocation(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world, enabled=False)
    workers = _workers(world, capture)
    row, task = _job_rows(uuid4(), cancellation="requested")
    world.add(row, task)
    workers.interrupted()
    stored, view = world.rows[row["job_id"]], world.tasks[task["task_id"]]["record"]
    assert not stored["session_active"] and stored["job"]["state"] == "lost"
    assert stored["session"]["state"] == "revoked" and "revokedAt" in stored["session"]
    assert (view["progress"], view["executionObservation"]["state"]) == ("recovering", "unknown")
    assert view["cancellation"]["state"] == "unconfirmed" and view["revision"] == 4
    assert not capture.prepared and not world.relays and not world.gaps
    assert chain["calls"] == 0 and not any(event == "publish" for event, _ in world.events)


# -- W6 and the I1 error paths of run_prepared, poll and return_pending ------------


def _runnable(
    world: World, capture: FakeSession
) -> tuple[WorkerStore, WorkerSession, dict[str, Any]]:
    workers = _workers(world, capture)
    row, task = _job_rows(workers.holder, state="starting")
    task["record"]["executionObservation"]["state"] = "unknown"
    world.add(row, task)
    seams = cast(Any, workers)
    seams.guard = lambda session: None
    seams.context = lambda connection, session: None
    seams._staged_inputs = lambda session, task_id: ()
    session = WorkerSession(row["job_id"], "token", 1, 2)
    return workers, session, copy.deepcopy(row["job"])


@pytest.mark.parametrize(
    "fault",
    [OSError("pipe"), ServiceFault("journal_unavailable"), OperationalError("x", {}, Exception())],
)
def test_post_dispatch_fault_interrupts_the_exact_running_row(
    chain: dict[str, Any], fault: Exception
) -> None:
    world = World()
    capture = FakeSession(world)
    workers, session, job = _runnable(world, capture)
    starting = copy.deepcopy(job)
    seen: dict[str, Any] = {}

    def run(*args: Any, **kwargs: Any) -> ProcessOutcome:
        # W6 committed before dispatch with no record of its own (decision 9).
        seen["row"] = copy.deepcopy(world.rows[session.job_id])
        seen["task"] = copy.deepcopy(world.tasks[UUID(job["context"]["taskRef"]["taskId"])])
        assert not capture.prepared and not world.relays
        raise fault

    cast(Any, workers).runner = SimpleNamespace(run=run)
    handler = cast(Any, SimpleNamespace(process=object(), registration={}))
    workers.run_prepared(session, handler, job, {"value": 1})
    (plan,) = _interruptions(capture)
    before = plan.before
    assert isinstance(before, JobChannelState)
    # Source-side W6 check: the next owned transition binds the exact running row.
    assert before.jobState == "running" and seen["row"]["job"]["state"] == "running"
    assert before.jobSha256 == _sha(seen["row"]["job"]) != _sha(starting)
    assert before.sessionRecordSha256 == _sha(seen["row"]["session"])
    assert before.executionObservation == "running" and before.taskRevision == 4
    assert before.taskSha256 == _sha(seen["task"]["record"])
    assert world.rows[session.job_id]["job"]["state"] == "lost"
    assert world.capacity == {"pending": 0, "running": 1, "return_reserved": 1}


def test_pre_dispatch_fault_records_never_started_instead_of_interruption(
    chain: dict[str, Any],
) -> None:
    world = World()
    capture = FakeSession(world)
    workers, session, job = _runnable(world, capture)
    finished: list[str] = []

    def guard(value: WorkerSession) -> None:
        raise ServiceFault("job_authority_unavailable", 403)

    seams = cast(Any, workers)
    seams.guard = guard
    seams.finish = lambda value, outcome, schema: finished.append(outcome.execution)
    workers.run_prepared(session, cast(Any, SimpleNamespace(process=object())), job, None)
    assert finished == ["not_started"] and not capture.prepared
    assert world.rows[session.job_id]["job"]["state"] == "starting"


def test_poll_sweeps_before_publishing_and_an_outage_does_not_stop_scheduling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    workers = object.__new__(WorkerStore)
    seams = cast(Any, workers)

    def publish_due() -> None:
        calls.append("publish_due")
        raise ServiceFault("journal_unavailable")

    seams.store = SimpleNamespace(session=SimpleNamespace(publish_due=publish_due))
    job_id = uuid4()
    seams.interrupted = lambda job=None: calls.append(f"interrupted:{job}")
    for name in (
        "publish_pending_stop",
        "publish_pending_replacement",
        "publish_pending_checkpoint",
        "publish_pending_launch",
    ):
        monkeypatch.setattr(workers_module, name, lambda store: None)
    seams.executions = set()
    task = uuid4()
    seams.scheduler = SimpleNamespace(candidates=lambda: [task])
    seams.prepare = lambda task_id: (WorkerSession(job_id, "token", 1, 2), None, {}, None)

    def shutdown(*args: Any) -> Any:
        raise RuntimeError("cannot schedule new futures after shutdown")

    seams.executor = SimpleNamespace(submit=shutdown)
    workers.poll()
    # The sweep runs first; executor shutdown interrupts the prepared job (I1).
    assert calls == ["interrupted:None", "publish_due", f"interrupted:{job_id}"]


def test_failed_return_interrupts_the_original_channel_and_reraises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = object.__new__(WorkerStore)
    seams = cast(Any, workers)
    interrupted: list[UUID | None] = []
    seams.interrupted = lambda job=None: interrupted.append(job)
    seams._return_pending = lambda session, outcome, prepared: object()

    def unavailable(proposal: Any) -> Any:
        raise ServiceFault("journal_unavailable")

    monkeypatch.setattr(workers_module, "reserve_stop", unavailable)
    session = WorkerSession(uuid4(), "token", 1, 2)
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        workers.return_pending(session, ProcessOutcome("stopped", worker_instance="w"))
    assert interrupted == [session.job_id]


# -- I5: settlement of a lost job ---------------------------------------------------


def _cancellation(world: World, capture: FakeSession) -> tuple[TaskCancellation, list[Any]]:
    released: list[Any] = []

    def save_task(connection: Any, task: dict[str, Any]) -> None:
        world.tasks[task["task_id"]] = copy.deepcopy(task)

    work = SimpleNamespace(
        store=SimpleNamespace(
            session=capture, child=SimpleNamespace(active=lambda connection: False)
        ),
        _save_task=save_task,
        _release=lambda connection, row: released.append(row),
    )
    return TaskCancellation(cast(Any, work)), released


def _lost(
    chain: dict[str, Any], capture: FakeSession, world: World, *, requested_after: bool = True
) -> dict[str, Any]:
    workers = _workers(world, capture)
    row, task = _job_rows(uuid4(), cancellation="none" if requested_after else "requested")
    world.add(row, task)
    workers.interrupted()
    stored = world.tasks[task["task_id"]]
    if requested_after:
        stored["record"]["cancellation"].update(state="requested")
    return copy.deepcopy(stored)


def test_a_lost_job_settles_only_from_its_published_interruption(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world)
    cancellation, released = _cancellation(world, capture)
    task = _lost(chain, capture, world)
    cancellation.settle_pending(cast(Any, Connection(world)), task)
    assert task["record"]["cancellation"]["state"] == "unconfirmed" and not released


@pytest.mark.parametrize("fault", ["gap", "pending", "missing", "changed"])
def test_a_pending_gapped_or_missing_interruption_blocks_settlement(
    chain: dict[str, Any], fault: str
) -> None:
    world = World()
    capture = FakeSession(world, custody=fault != "gap", publishable=fault != "pending")
    cancellation, released = _cancellation(world, capture)
    task = _lost(chain, capture, world)
    row = world.by_task(task["task_id"])
    if fault == "missing":
        world.relays.clear()  # A lost job without any interruption record.
    if fault == "changed":
        row["session"]["sessionId"] = str(uuid4())
    revision = task["record"]["revision"]
    cancellation.settle_pending(cast(Any, Connection(world)), task)
    assert task["record"]["cancellation"]["state"] == "requested"
    assert task["record"]["revision"] == revision and not released
    assert not interruption_published(
        cast(Any, SimpleNamespace(session=capture)), cast(Any, Connection(world)), row
    )


def test_inactive_capture_keeps_legacy_lost_settlement(chain: dict[str, Any]) -> None:
    world = World()
    capture = FakeSession(world, enabled=False)
    cancellation, released = _cancellation(world, capture)
    task = _lost(chain, capture, world)
    cancellation.settle_pending(cast(Any, Connection(world)), task)
    assert task["record"]["cancellation"]["state"] == "unconfirmed" and not released


# -- I6: denials are never proof of stopping ---------------------------------------


@pytest.mark.parametrize("denial", ["expired", "fenced", "withdrawn", "membership"])
def test_denials_never_stop_release_or_settle(
    chain: dict[str, Any], monkeypatch: pytest.MonkeyPatch, denial: str
) -> None:
    world = World()
    capture = FakeSession(world)
    workers = _workers(world, capture)
    row, task = _job_rows(
        workers.holder, cancellation="requested", expires_in=-5 if denial == "expired" else 3600
    )
    row["session_sha256"] = hashlib.sha256(b"token").hexdigest()
    world.add(row, task)
    seams = cast(Any, workers)

    def fence(connection: Any, generation: int) -> int:
        if denial == "fenced":
            raise ServiceFault("coordinator_fenced")
        return generation

    def requirements(*args: Any, **kwargs: Any) -> Any:
        raise ServiceFault("handler_contract_mismatch", 403)

    def membership(peer: Any) -> Any:
        raise ServiceFault("membership_revoked", 403)

    seams.work.fence_under_storage = fence
    seams.work._membership = membership
    seams._requirements = requirements if denial == "withdrawn" else lambda *a, **k: (None, {})
    monkeypatch.setattr(workers_module, "require_launch_publication", lambda *args: None)
    original = Connection(world).execute

    class Lookup(Connection):
        def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
            sql = " ".join(str(statement).split())
            if sql == "SELECT * FROM control.worker_jobs WHERE job_id=:id":
                world.statements.append(sql)
                return _Result([copy.deepcopy(world.rows[(parameters or {})["id"]])])
            return original(statement, parameters)

    @contextmanager
    def begin() -> Iterator[Connection]:
        yield Lookup(world)

    seams.store.pools.ordinary = SimpleNamespace(begin=begin)
    if denial == "membership":
        seams.context = lambda connection, session: SimpleNamespace(peer_agent=uuid4())
    session = WorkerSession(row["job_id"], "token", 1, 2)
    snapshot = copy.deepcopy((world.rows, world.tasks, world.capacity))
    with pytest.raises(ServiceFault):
        workers.guard(session)
    # A denial issues no write, keeps the channel row, its holds and the task.
    assert not any(sql.startswith(("UPDATE", "INSERT", "DELETE")) for sql in world.statements)
    assert (world.rows, world.tasks, world.capacity) == snapshot
    assert not capture.prepared and not world.relays and not world.gaps
    # The job is not stopped or lost, so settlement neither confirms nor releases.
    cancellation, released = _cancellation(world, capture)
    view = copy.deepcopy(world.tasks[task["task_id"]])
    cancellation.settle_pending(cast(Any, Connection(world)), view)
    assert view["record"]["cancellation"]["state"] == "requested" and not released


# -- Decision 54: interruption under accounting capture -------------------------------


def _owner_of(capture: FakeSession, job: UUID) -> UUID:
    plan = next(plan for plan in _interruptions(capture) if UUID(plan.subjectId) == job)
    return uuid5(UUID(plan.changeId), "transaction")


def test_i1_and_i2_under_accounting_are_owned_by_an_interruption_intent(
    chain: dict[str, Any],
) -> None:
    world = World(accounting=True)
    capture = FakeSession(world)
    workers = _workers(world, capture)
    own, own_task = _job_rows(workers.holder)
    other, other_task = _job_rows(uuid4())
    world.add(own, own_task)
    world.add(other, other_task)
    workers.interrupted(own["job_id"])
    assert not world.rows[own["job_id"]]["session_active"]
    assert not world.rows[other["job_id"]]["session_active"]
    assert not any(quota.gap for quota in world.quotas)
    # The page's quota record is owned by its first change, I1's own job (first wins).
    charges = [charge for quota in world.quotas for charge in quota.charges]
    assert charges == [(_owner_of(capture, own["job_id"]), True)] * 2
    assert all(published for _, _, published in world.relays.values())


def test_a_quota_gap_after_commit_never_stops_the_sweep(chain: dict[str, Any]) -> None:
    world = World(accounting=True, quota_custody=False)
    capture = FakeSession(world)
    workers = _workers(world, capture)
    row, task = _job_rows(uuid4())
    world.add(row, task)
    # The page commits with a quota gap and RuntimePool raises after commit:
    # the restriction stays committed and its relay is still published.
    workers.interrupted()
    assert not world.rows[row["job_id"]]["session_active"]
    assert any(quota.gap for quota in world.quotas)
    assert all(published for _, _, published in world.relays.values())


def test_a_quota_fault_before_commit_still_raises(chain: dict[str, Any]) -> None:
    world = World(accounting=True, quota_custody=False, quota_fails_before_commit=True)
    capture = FakeSession(world)
    workers = _workers(world, capture)
    row, task = _job_rows(uuid4())
    world.add(row, task)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        workers.interrupted()
    assert world.rows[row["job_id"]]["session_active"]
