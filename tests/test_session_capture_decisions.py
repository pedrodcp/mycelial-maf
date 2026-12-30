"""Decision job session capture D1-D5 in ``DecisionStore`` (ticket 47 WP3).

These unit tests drive the public ``DecisionStore`` methods with an in-memory
session capture that mirrors ``SessionCapture``'s custody contract and a
scripted connection that answers the fixed decision SQL with transaction
rollback. They check ordering (intent before the owning SQL, relay in the
owning transaction, terminal before dispatch or result use), custody outage
(ordinary rows refused, the mandatory lost close committed with a gap and
dependents denied), interruption before SQL and before publication, exact
retries, concurrent conflicts, historical publication without re-running code
and the unchanged legacy path when capture is inactive. Installed PostgreSQL
and custody behaviour is covered by
``tests/integration/test_recovery_session_decisions_postgres.py``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from mycelial.decisions import DecisionResult
from mycelial.services import decisions as decisions_module
from mycelial.services.decisions import DecisionStore, decision_change_key, decision_job_state
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE
from mycelial.services.recovery_session_change_types import (
    DecisionJobState,
    JobRootLink,
    SessionChangePlan,
    derived_identity,
    mandatory_rule,
)
from mycelial.services.recovery_session_changes import JobChain, PreparedSession
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import ProcessOutcome
from tests.test_decisions import installed

FAMILY = "decision_jobs"
CONTAINER = "rootless-container:"


class Crash(Exception):  # noqa: N818 -- a simulated process death, not an error type.
    """Simulate the owning process dying inside a transaction."""


def _hash(key: UUID, phase: str) -> str:
    return hashlib.sha256(f"{key}:{phase}".encode()).hexdigest()


@dataclass
class Database:
    """The committed decision rows, evidence, relays and gaps (all transactional)."""

    jobs: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    evidence: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    relays: list[dict[str, Any]] = field(default_factory=list)
    gaps: dict[tuple[str, UUID], UUID] = field(default_factory=dict)
    statements: list[str] = field(default_factory=list)
    crash_on: str | None = None
    # Decision 54: emulate ``RuntimePool``'s quota collector when set.
    accounting: bool = False
    quotas: list[QuotaRule] = field(default_factory=list)

    def snapshot(self) -> Any:
        return copy.deepcopy((self.jobs, self.evidence, self.relays, self.gaps))

    def restore(self, snapshot: Any) -> None:
        self.jobs, self.evidence, self.relays, self.gaps = snapshot

    def pending(self, subject: UUID) -> bool:
        return (FAMILY, subject) in self.gaps or any(
            relay["subject"] == subject and not relay["published"] for relay in self.relays
        )

    def relays_of(self, subject: UUID) -> list[dict[str, Any]]:
        return [relay for relay in self.relays if relay["subject"] == subject]


@dataclass
class QuotaRule:
    """Mirror ``QuotaCaptureTransaction``'s owner rule for one SQL transaction.

    An ordinary charge without a bound owner fails with
    ``journal_capture_pending``; a safety charge without one records a quota
    gap, and the transaction then raises after it commits.
    """

    instance: UUID = field(default_factory=uuid4)
    owner: Any = None
    charges: list[tuple[UUID, bool]] = field(default_factory=list)
    gap: bool = False

    def bind(self, owner: Any) -> None:
        if self.owner is None and not self.charges:
            self.owner = owner

    def prepare(
        self,
        connection: Any,
        kind: str,
        subject: UUID,
        control: int,
        payload: int,
        limits: Any,
        *,
        safety: bool = False,
    ) -> None:
        if self.owner is None:
            if not safety:
                raise ServiceFault("journal_capture_pending")
            self.gap = True
            return
        self.charges.append((self.owner.operation, safety))


def _quota_charge(connection: Any, control: int, payload: int, **kwargs: Any) -> None:
    """Route an owner's ``store.charge`` through the transaction's quota rule."""
    quota = connection.info.get(QUOTA_CAPTURE)
    if quota is not None:
        quota.prepare(connection, "storage", quota.instance, control, payload, None, safety=False)


@dataclass
class _Result:
    value: Any = None
    rows: list[dict[str, Any]] = field(default_factory=list)

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Result:
        return self

    def one_or_none(self) -> Any:
        return self.rows[0] if self.rows else None


@dataclass
class Connection:
    """Answer only the fixed statements that ``DecisionStore`` issues."""

    db: Database
    info: dict[str, Any] = field(default_factory=dict)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        db, values = self.db, parameters or {}
        db.statements.append(sql)
        if db.crash_on is not None and db.crash_on in sql:
            db.crash_on = None
            raise Crash(sql)
        if sql.startswith("SELECT count(*) FROM control.decision_jobs d WHERE d.occupied"):
            return _Result(
                sum(1 for job, row in db.jobs.items() if row["occupied"] or db.pending(job))
            )
        if sql == "SELECT control.require_restored_class(:class)":
            return _Result(None)  # This agent was never restored, so it has no gate.
        if sql == "SELECT count(*) FROM control.decision_jobs WHERE occupied":
            return _Result(sum(1 for row in db.jobs.values() if row["occupied"]))
        if sql.startswith("SELECT 1 FROM control.decision_jobs WHERE job_id"):
            return _Result(1 if values["id"] in db.jobs else None)
        if sql.startswith("INSERT INTO control.decision_jobs"):
            db.jobs[values["id"]] = dict(
                job_id=values["id"],
                holder=values["holder"],
                session_sha256=values["sha"],
                job=json.loads(values["job"]),
                session=json.loads(values["session"]),
                occupied=True,
                outcome="running",
                worker_instance=None,
            )
            return _Result()
        if sql.startswith("SELECT * FROM control.decision_jobs WHERE job_id=:id FOR UPDATE"):
            row = db.jobs.get(values["id"])
            return _Result(rows=[copy.deepcopy(row)] if row is not None else [])
        if sql.startswith("INSERT INTO control.worker_evidence"):
            db.evidence[values["id"]] = json.loads(values["body"])
            return _Result()
        if sql.startswith("UPDATE control.decision_jobs SET"):
            db.jobs[values["id"]].update(
                job=json.loads(values["job"]),
                session=json.loads(values["session"]),
                occupied=values["occupied"],
                outcome=values["outcome"],
                worker_instance=values["instance"],
            )
            return _Result()
        if sql.startswith("SELECT d.job_id,d.holder,d.job,d.session"):
            return _Result(rows=self._retained(values["job"], values["holder"]))
        raise AssertionError(sql)

    def _retained(self, job_id: UUID, holder: UUID) -> list[dict[str, Any]]:
        """Mirror the retained-result join of ``_check_result``."""
        row = self.db.jobs.get(job_id)
        if row is None or row["holder"] != holder or row["occupied"] or row["outcome"] != "valid":
            return []
        reference = row["job"].get("supervisorEvidenceRef")
        evidence = self.db.evidence.get(UUID(reference["artifactId"])) if reference else None
        if (
            evidence is None
            or evidence["state"] != "stopped"
            or row["job"]["state"] != "stopped"
            or row["session"]["state"] != "revoked"
            or evidence["jobId"] != str(job_id)
            or evidence["generation"] != row["job"]["generation"]
            or evidence["workerInstanceId"] != row["worker_instance"]
            or evidence["supervisorId"] != str(row["holder"])
        ):
            return []
        return [copy.deepcopy(row) | {"evidence": copy.deepcopy(evidence)}]

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        snapshot = self.db.snapshot()
        try:
            yield
        except BaseException:
            self.db.restore(snapshot)
            raise


@dataclass
class Pool:
    db: Database

    @contextmanager
    def begin(self) -> Iterator[Connection]:
        snapshot = self.db.snapshot()
        connection = Connection(self.db)
        quota = None
        if self.db.accounting:
            quota = QuotaRule()
            self.db.quotas.append(quota)
            connection.info[QUOTA_CAPTURE] = quota
        try:
            yield connection
        except BaseException:
            self.db.restore(snapshot)
            raise
        if quota is not None and quota.gap:
            # ``RuntimePool.begin``: the transaction committed with a quota gap.
            raise ServiceFault("journal_capture_pending")


def _receipt(plan: SessionChangePlan) -> Any:
    """A reserved intent receipt: only its transaction and binding are read here."""
    return SimpleNamespace(
        transactionId=str(uuid5(UUID(plan.changeId), "transaction")),
        bindingSha256=hashlib.sha256(plan.model_dump_json().encode()).hexdigest(),
    )


@dataclass
class FakeSession:
    """Mirror ``SessionCapture``'s custody contract without a journal or database.

    Reserved intents live in custody, outside the owning transaction; relays
    and gaps are owning SQL and roll back with it.
    """

    db: Database
    enabled: bool = True
    custody: bool = True
    terminals: bool = True
    chain_fault: bool = False
    intents: dict[UUID, SessionChangePlan] = field(default_factory=dict)
    prepared: list[SessionChangePlan] = field(default_factory=list)
    markers: dict[UUID, tuple[str, Any]] = field(default_factory=dict)

    def finished_decision(self, connection: Any, job: UUID, state: Any) -> str | None:
        if job not in self.markers:
            return None
        operation, sealed = self.markers[job]
        if sealed != state:
            raise ServiceFault("journal_conflict", 409)
        return operation

    def active(self, connection: Any) -> bool:
        return self.enabled

    def pending(self, connection: Any, family: str, subject: UUID) -> bool:
        return self.db.pending(subject)

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        if self.enabled and self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")

    def relays(self, connection: Any, family: str, subject: UUID) -> list[Any]:
        if not self.enabled:
            return []
        return [
            SimpleNamespace(
                capsule=SimpleNamespace(plan=relay["plan"], after=relay["after"]),
                intent=SimpleNamespace(recordHash=_hash(relay["key"], "intent")),
                terminal=SimpleNamespace(recordHash=_hash(relay["key"], "commit"))
                if relay["published"]
                else None,
            )
            for relay in self.db.relays_of(subject)
        ]

    def chain(self, connection: Any, family: str, job: UUID) -> JobChain | None:
        if self.chain_fault:
            raise ServiceFault("journal_capture_pending")
        history = self.relays(connection, family, job)
        if not history or history[0].capsule.plan.operation != "decision_prepared":
            return None
        first, last = history[0], history[-1]
        if first.terminal is None:
            pending = JobRootLink(
                origin="decision_prepared", state="pending", recordHash=first.intent.recordHash
            )
            return JobChain(pending, None, None)
        complete = not self.pending(connection, family, job) and last.terminal is not None
        root = JobRootLink(
            origin="decision_prepared",
            state="published" if complete else "pending",
            recordHash=first.terminal.recordHash,
        )
        if not complete:
            return JobChain(root, None, None)
        return JobChain(root, last.terminal.recordHash, 1)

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
        continuation: Any = None,
        proposal: Any = None,
        deadline: float | None = None,
    ) -> PreparedSession | None:
        if not self.enabled:
            return None
        mandatory = mandatory_rule(operation) == "always"
        try:
            plan = SessionChangePlan(
                operation=operation,
                changeId=str(key),
                subjectId=str(subject),
                mandatory=mandatory,
                root=root,
                parentHash=parent_hash,
                before=before,
                proposal=proposal,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        self.prepared.append(plan)
        try:
            if deadline is not None and time.monotonic() >= deadline:
                raise ServiceFault("journal_unavailable")
            if not mandatory:
                self.require(connection, plan.family, subject)
            if not self.custody:
                raise ServiceFault("journal_unavailable")
            original = self.intents.get(key)
            if original is not None:
                if original.model_dump(exclude={"proposal"}) != plan.model_dump(
                    exclude={"proposal"}
                ) or any(relay["key"] == key and relay["published"] for relay in self.db.relays):
                    raise ServiceFault("journal_conflict", 409)
                return PreparedSession(original, cast(Any, object()), _receipt(original), mandatory)
            self.intents[key] = plan
            return PreparedSession(plan, cast(Any, object()), _receipt(plan), mandatory)
        except ServiceFault:
            if not mandatory:
                raise
            return PreparedSession(plan, None, None, True)

    def retain_gap(self, connection: Any, family: str, subject: UUID, key: UUID) -> None:
        self.db.gaps.setdefault((family, subject), key)

    def save(self, connection: Any, prepared: PreparedSession | None, after: Any) -> None:
        if prepared is None:
            return
        try:
            prepared.plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        subject = UUID(prepared.plan.subjectId)
        if prepared.receipt is None:
            self.retain_gap(connection, prepared.plan.family, subject, prepared.key)
            return
        # Like ``SessionCapture.save``, the relay's storage charge goes through
        # the transaction's quota collector (safety for a mandatory change).
        quota = connection.info.get(QUOTA_CAPTURE)
        if quota is not None:
            quota.prepare(
                connection, "storage", quota.instance, 32768, 0, None, safety=prepared.mandatory
            )
        self.db.relays.append(
            dict(
                key=prepared.key,
                subject=subject,
                plan=prepared.plan,
                after=after,
                published=False,
            )
        )

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        relay = next((relay for relay in self.db.relays if relay["key"] == key), None)
        if relay is None:
            if key in self.db.gaps.values():
                raise ServiceFault("journal_capture_pending")
            return
        if relay["published"]:
            return
        if not (self.custody and self.terminals):
            raise ServiceFault("journal_unavailable")
        relay["published"] = True

    def publish_scope(self, family: str, subject: UUID) -> None:
        for relay in self.db.relays_of(subject):
            self.publish(relay["key"])

    def publish_due(self) -> None:
        for relay in list(self.db.relays):
            self.publish(relay["key"])


@dataclass
class FakeRunner:
    """Stand in for the restricted process; never evidence of real stopping."""

    state: str = "valid"
    instance: str | None = CONTAINER + "first"
    during: Callable[[dict[str, Any]], None] | None = None
    calls: list[str] = field(default_factory=list)

    def run(
        self, handler: Any, job: dict[str, Any], value: Any, *, guard: Callable[[], None]
    ) -> DecisionResult:
        self.calls.append(job["jobId"])
        guard()
        if self.during is not None:
            self.during(job)
        process = ProcessOutcome(
            "completed" if self.instance else "unknown", worker_instance=self.instance
        )
        output = {"outcome": "satisfied"} if self.state == "valid" else None
        return DecisionResult(self.state, output, "decision_valid", process)


@dataclass
class Harness:
    decisions: DecisionStore
    db: Database
    session: FakeSession
    runner: FakeRunner
    reference: dict[str, str]
    context: dict[str, Any]
    limits: dict[str, int]
    closes: list[str]
    complete_by: datetime = field(
        default_factory=lambda: (datetime.now(UTC) + timedelta(minutes=5)).replace(microsecond=0)
    )

    def condition(self, invocation: UUID) -> str:
        return self.decisions.evaluate_condition(
            invocation,
            self.reference,
            self.context,
            {"value": 1},
            self.complete_by,
            guard=lambda connection: None,
        )

    def prepare(self, invocation: UUID) -> Any:
        return self.decisions.prepare(
            invocation,
            self.reference,
            self.context,
            {"value": 1},
            datetime.now(UTC) + timedelta(minutes=5),
        )

    def relays(self, job: UUID) -> list[dict[str, Any]]:
        return self.db.relays_of(job)

    def operations(self, job: UUID) -> list[tuple[str, bool]]:
        return [(relay["plan"].operation, relay["published"]) for relay in self.relays(job)]


@pytest.fixture(autouse=True)
def _no_accounting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove storage accounting; ticket 44 binds it and it is not under test."""
    for name in ("check_disk", "bind_quota_owner", "charge", "require_storage_quota"):
        monkeypatch.setattr(decisions_module, name, lambda *args, **kwargs: None)


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    return _harness(tmp_path)


def _harness(tmp_path: Path, *, capture: bool = True, limit: int = 2) -> Harness:
    handler = installed(tmp_path, "planning_condition", "{'outcome': 'satisfied'}")
    db = Database()
    session = FakeSession(db, enabled=capture)
    settings = SimpleNamespace(instance_id=str(uuid4()))
    store = SimpleNamespace(
        pools=SimpleNamespace(ordinary=Pool(db), control=Pool(db)),
        session=session,
        settings=settings,
        accounting=SimpleNamespace(active=lambda connection: True),
    )
    limits = {"decisionWorkerLimit": limit, "customCheckSeconds": 1, "plannerSeconds": 30}
    policy = SimpleNamespace(
        store=store,
        _lock_authority=lambda connection: None,
        require_definition=lambda connection, kind, reference: handler.registration,
        limits=lambda connection: dict(limits),
    )
    context = {"kind": "goal", "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())}}

    def context_guard(connection: Any, received: dict[str, Any]) -> None:
        if received != context:
            raise ServiceFault("job_authority_unavailable", 403)

    decisions = DecisionStore(
        cast(Any, policy), cast(Any, SimpleNamespace(decision=lambda ref: handler)), context_guard
    )
    runner = FakeRunner()
    decisions.runner = cast(Any, runner)
    closes: list[str] = []

    def close(name: str, body: dict[str, Any]) -> dict[str, Any]:
        assert name == "close"
        closes.append(body["jobId"])
        return {"worker_instance": CONTAINER + "launcher-" + body["jobId"]}

    decisions.launcher = cast(Any, SimpleNamespace(call=close))
    return Harness(
        decisions,
        db,
        session,
        runner,
        dict(handler.registration["handlerRef"]),
        context,
        limits,
        closes,
    )


def _lost(h: Harness, invocation: UUID) -> None:
    """Run a job whose process gives no stop evidence (D3)."""
    h.runner.instance = None
    assert h.condition(invocation) == "error"
    h.runner.instance = CONTAINER + "first"


# -- D1: decision launch ----------------------------------------------------------


def test_d1_launch_is_published_before_the_process_is_dispatched(harness: Harness) -> None:
    h, invocation = harness, uuid4()

    def dispatched(job: dict[str, Any]) -> None:
        # The D1 terminal exists before the process runs.
        assert h.operations(invocation) == [("decision_prepared", True)]

    h.runner.during = dispatched
    assert h.condition(invocation) == "satisfied"
    plan = h.relays(invocation)[0]["plan"]
    assert plan.operation == "decision_prepared" and plan.before is None and plan.root is None
    assert plan.changeId == str(decision_change_key(invocation, "decision_prepared"))
    launched = h.relays(invocation)[0]["after"]
    assert isinstance(launched, DecisionJobState)
    assert (launched.jobState, launched.sessionState, launched.occupied) == (
        "running",
        "active",
        True,
    )
    assert launched.sessionId == str(derived_identity(invocation, "decision-session"))
    assert launched.quotaOwnerId == str(uuid5(invocation, "decision-launch"))
    assert launched.holderId == str(h.decisions.holder)
    # The token verifier, input and worker instance never enter the record.
    recorded = launched.model_dump_json()
    assert h.db.jobs[invocation]["session_sha256"] not in recorded
    assert "satisfied" not in recorded and CONTAINER not in recorded


def test_d1_custody_outage_refuses_the_launch_and_starts_no_process(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.session.custody = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.condition(invocation)
    assert not h.db.jobs and not h.db.relays and not h.db.gaps and not h.runner.calls
    # The invocation is not spent: it launches once custody returns.
    h.session.custody = True
    assert h.condition(invocation) == "satisfied"


def test_d1_interrupted_before_sql_retry_reuses_the_reserved_clocks(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.db.crash_on = "INSERT INTO control.decision_jobs"
    with pytest.raises(Crash):
        h.prepare(invocation)
    key = decision_change_key(invocation, "decision_prepared")
    reserved = h.session.intents[key].proposal
    assert not h.db.jobs and not h.db.relays and isinstance(reserved, DecisionJobState)
    time.sleep(0.002)
    h.prepare(invocation)
    [relay] = h.relays(invocation)
    assert relay["after"] == reserved and relay["published"]
    assert h.db.jobs[invocation]["job"]["createdAt"] == reserved.createdAt
    assert h.db.jobs[invocation]["session"]["sessionId"] == reserved.sessionId
    assert list(h.session.intents) == [key]


def test_d1_retry_with_changed_launch_facts_is_a_conflict(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.db.crash_on = "INSERT INTO control.decision_jobs"
    with pytest.raises(Crash):
        h.prepare(invocation)
    # A restarted runtime has a new holder, so the reserved launch facts differ.
    h.decisions.holder = uuid4()
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        h.prepare(invocation)
    assert not h.db.jobs and not h.db.relays


def test_d1_unpublished_launch_never_dispatches_and_publishes_historically(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()
    h.session.terminals = False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.condition(invocation)
    assert h.db.jobs[invocation]["occupied"] and not h.runner.calls
    assert h.operations(invocation) == [("decision_prepared", False)]
    # The exact same invocation is spent; it never starts a second job.
    h.session.terminals = True
    with pytest.raises(ServiceFault, match="^job_already_dispatched$"):
        h.prepare(invocation)
    # Source loss: historical publication reruns no code and frees no slot.
    h.session.publish_due()
    assert h.operations(invocation) == [("decision_prepared", True)]
    assert h.db.jobs[invocation]["occupied"] and not h.runner.calls


def test_d1_concurrent_launches_respect_the_two_slot_limit(harness: Harness) -> None:
    h = harness
    h.prepare(uuid4())
    h.prepare(uuid4())
    loser = uuid4()
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(loser)
    assert loser not in h.db.jobs and len(h.db.relays) == 2
    assert all(UUID(plan.subjectId) != loser for plan in h.session.prepared)


# -- D2: close with stop evidence -----------------------------------------------------


def test_d2_close_releases_the_slot_only_after_its_published_terminal(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    assert h.operations(invocation) == [("decision_prepared", True), ("decision_closed", True)]
    launch, close = h.relays(invocation)
    plan = close["plan"]
    # The before state is exactly the published D1 after state (source side).
    assert plan.before == launch["after"]
    assert plan.root == JobRootLink(
        origin="decision_prepared", state="published", recordHash=_hash(launch["key"], "commit")
    )
    assert plan.parentHash == _hash(launch["key"], "commit")
    after = close["after"]
    assert (after.jobState, after.occupied, after.outcome) == ("stopped", False, "valid")
    assert after.stopEvidence is not None
    assert (
        after.stopEvidence.workerInstanceSha256
        == hashlib.sha256(b"rootless-container:first").hexdigest()
    )
    observation = derived_identity(invocation, "decision-evidence:decision_closed")
    assert after.stopEvidence.evidenceId == str(observation) and observation in h.db.evidence
    assert after == decision_job_state(h.db.jobs[invocation], h.db.evidence[observation])
    assert not h.db.jobs[invocation]["occupied"]


def test_d2_custody_loss_degrades_to_a_lost_close_and_a_failed_decision(
    tmp_path: Path,
) -> None:
    h, invocation = _harness(tmp_path, limit=1), uuid4()

    def custody_lost(job: dict[str, Any]) -> None:
        h.session.custody = False

    h.runner.during = custody_lost
    assert h.condition(invocation) == "error"  # failed_decision for planning_condition
    row = h.db.jobs[invocation]
    # Decision 8: revoked, lost, occupied, no stop evidence and a sticky gap.
    assert row["occupied"] and row["job"]["state"] == "lost" and row["outcome"] == "error"
    assert row["session"]["state"] == "revoked" and row["worker_instance"] is None
    assert not h.db.evidence and h.db.gaps == {
        (FAMILY, invocation): decision_change_key(invocation, "decision_lost")
    }
    assert [plan.operation for plan in h.session.prepared][-2:] == [
        "decision_closed",
        "decision_lost",
    ]
    h.session.custody = True
    # The slot stays occupied and the launcher close is refused while gapped.
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(uuid4())
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation]["occupied"]


def test_d2_unpublished_close_keeps_the_slot_and_the_result(tmp_path: Path) -> None:
    h, invocation = _harness(tmp_path, limit=1), uuid4()

    def publication_lost(job: dict[str, Any]) -> None:
        h.session.terminals = False

    h.runner.during = publication_lost
    assert h.condition(invocation) == "error"
    assert h.operations(invocation)[-1] == ("decision_closed", False)
    assert not h.db.jobs[invocation]["occupied"]
    # The SQL slot is free but the pending close still counts against the limit.
    h.session.terminals = True
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(uuid4())
    h.session.publish_due()
    h.prepare(uuid4())
    # The unpublished result was never retained for reuse.
    assert not h.decisions._check_results


def test_d2_interrupted_close_leaves_only_an_intent_and_reconciles(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.db.crash_on = "UPDATE control.decision_jobs"
    with pytest.raises(Crash):
        h.condition(invocation)
    row = h.db.jobs[invocation]
    assert row["occupied"] and row["job"]["state"] == "running" and not h.db.evidence
    assert decision_change_key(invocation, "decision_closed") in h.session.intents
    assert h.operations(invocation) == [("decision_prepared", True)]
    # Restart: the launcher close reconciles it under its own key; no rerun.
    h.decisions.reconcile(invocation)
    assert h.operations(invocation) == [
        ("decision_prepared", True),
        ("decision_reconciled", True),
    ]
    assert len(h.runner.calls) == 1 and not h.db.jobs[invocation]["occupied"]


def test_d2_close_racing_a_reconciliation_has_one_winner(harness: Harness) -> None:
    h, invocation = harness, uuid4()

    def reconciled(job: dict[str, Any]) -> None:
        h.decisions.reconcile(UUID(job["jobId"]))

    h.runner.during = reconciled
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.condition(invocation)
    assert [operation for operation, _ in h.operations(invocation)] == [
        "decision_prepared",
        "decision_reconciled",
    ]
    assert len(h.db.evidence) == 1 and not h.decisions._check_results


def test_d2_uncaptured_legacy_job_degrades_to_an_uncaptured_lost_close(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()

    def enrolled(job: dict[str, Any]) -> None:
        # Capture becomes active while a job launched before enrollment runs.
        h.session.enabled = True

    h.session.enabled, h.runner.during = False, enrolled
    assert h.condition(invocation) == "error"
    [lost] = h.relays(invocation)
    assert lost["plan"].operation == "decision_lost" and lost["plan"].mandatory
    assert lost["plan"].root == JobRootLink(origin="decision_prepared", state="uncaptured")
    assert lost["plan"].parentHash is None and h.db.jobs[invocation]["occupied"]
    assert lost["after"].outcome == "error" and not h.db.evidence
    # An uncaptured root never authorizes a launcher close (I3 shape).
    with pytest.raises(ServiceFault, match="^worker_launch_capture_required$"):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation]["occupied"]


# -- D3: lost close without stop evidence ------------------------------------------


def test_d3_lost_close_revokes_the_session_and_keeps_the_slot(tmp_path: Path) -> None:
    h, invocation = _harness(tmp_path, limit=1), uuid4()
    _lost(h, invocation)
    assert h.operations(invocation) == [("decision_prepared", True), ("decision_lost", True)]
    launch, lost = h.relays(invocation)
    assert lost["plan"].mandatory and lost["plan"].before == launch["after"]
    assert lost["plan"].parentHash == _hash(launch["key"], "commit")
    after = lost["after"]
    assert (after.jobState, after.sessionState, after.occupied) == ("lost", "revoked", True)
    assert after.stopEvidence is None and not h.db.evidence
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(uuid4())


def test_d3_commits_a_gap_during_custody_outage_and_denies_dependents(
    tmp_path: Path,
) -> None:
    h, invocation = _harness(tmp_path, limit=1), uuid4()

    def custody_lost(job: dict[str, Any]) -> None:
        h.session.custody = False

    h.runner.during, h.runner.instance = custody_lost, None
    assert h.condition(invocation) == "error"
    row = h.db.jobs[invocation]
    assert row["job"]["state"] == "lost" and row["session"]["state"] == "revoked"
    assert row["occupied"] and (FAMILY, invocation) in h.db.gaps
    assert h.operations(invocation) == [("decision_prepared", True)]
    h.session.custody = True
    h.session.publish_due()
    # The gap is sticky: slot reuse and the launcher close stay denied.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.session.require(None, FAMILY, invocation)
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(uuid4())
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation]["occupied"]


def test_d3_unauthenticated_chain_still_commits_with_a_gap(harness: Harness) -> None:
    h, invocation = harness, uuid4()

    def chain_broken(job: dict[str, Any]) -> None:
        h.session.chain_fault = True

    h.runner.during, h.runner.instance = chain_broken, None
    assert h.condition(invocation) == "error"
    assert h.db.jobs[invocation]["job"]["state"] == "lost"
    assert (FAMILY, invocation) in h.db.gaps
    assert decision_change_key(invocation, "decision_lost") not in h.session.intents


def test_d3_database_error_before_the_close_still_commits_with_a_gap(harness: Harness) -> None:
    """Review C-4: a failed chain read rolls back its savepoint, never the close."""
    h, invocation = harness, uuid4()
    reset = OperationalError("SELECT", {}, Exception("connection reset"))

    def chain_unreadable(job: dict[str, Any]) -> None:
        def chain(connection: Any, family: str, job_id: UUID) -> JobChain | None:
            raise reset

        vars(h.session)["chain"] = chain

    h.runner.during, h.runner.instance = chain_unreadable, None
    assert h.condition(invocation) == "error"
    row = h.db.jobs[invocation]
    assert row["job"]["state"] == "lost" and row["session"]["state"] == "revoked"
    assert row["occupied"] and (FAMILY, invocation) in h.db.gaps
    assert decision_change_key(invocation, "decision_lost") not in h.session.intents


def test_d3_unpublished_lost_close_is_published_later_without_rerunning(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()

    def publication_lost(job: dict[str, Any]) -> None:
        h.session.terminals = False

    h.runner.during, h.runner.instance = publication_lost, None
    assert h.condition(invocation) == "error"
    assert h.operations(invocation)[-1] == ("decision_lost", False)
    h.session.terminals = True
    h.session.publish_due()
    assert h.operations(invocation)[-1] == ("decision_lost", True)
    assert len(h.runner.calls) == 1 and h.db.jobs[invocation]["occupied"]


def test_d3_interrupted_lost_close_retry_reuses_the_reserved_clock(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.runner.instance = None
    h.db.crash_on = "UPDATE control.decision_jobs"
    with pytest.raises(Crash):
        h.condition(invocation)
    key = decision_change_key(invocation, "decision_lost")
    reserved = h.session.intents[key].proposal
    assert isinstance(reserved, DecisionJobState) and h.db.jobs[invocation]["occupied"]
    row = copy.deepcopy(h.db.jobs[invocation])
    time.sleep(0.002)
    with h.decisions.store.pools.control.begin() as connection:
        h.decisions._close(cast(Any, connection), row, "valid", False, None)
    [_, lost] = h.relays(invocation)
    assert lost["after"] == reserved and lost["key"] == key
    assert h.db.jobs[invocation]["session"]["revokedAt"] == reserved.revokedAt


# -- D4: launcher reconciliation ------------------------------------------------------


def test_d4_reconciles_a_lost_job_and_keeps_its_original_revocation(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()
    _lost(h, invocation)
    revoked = h.db.jobs[invocation]["session"]["revokedAt"]
    time.sleep(0.002)
    h.decisions.reconcile(invocation)
    assert [operation for operation, _ in h.operations(invocation)] == [
        "decision_prepared",
        "decision_lost",
        "decision_reconciled",
    ]
    _, lost, reconciled = h.relays(invocation)
    plan, after = reconciled["plan"], reconciled["after"]
    assert reconciled["published"] and plan.before == lost["after"]
    assert plan.parentHash == _hash(lost["key"], "commit")
    assert after.revokedAt == revoked == h.db.jobs[invocation]["session"]["revokedAt"]
    assert after.stopEvidence is not None and after.stopEvidence.observedAt != revoked
    assert (after.jobState, after.occupied, after.outcome) == ("stopped", False, "interrupted")
    assert not h.db.jobs[invocation]["occupied"] and h.closes == [str(invocation)]


def test_d4_reconciles_a_job_that_was_never_closed(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.prepare(invocation)
    h.decisions.reconcile(invocation)
    launch, reconciled = h.relays(invocation)
    assert reconciled["plan"].before == launch["after"]
    assert reconciled["after"].revokedAt is not None and reconciled["published"]
    assert not h.db.jobs[invocation]["occupied"]


def test_d4_custody_outage_is_refused_and_keeps_the_slot(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    _lost(h, invocation)
    before = copy.deepcopy(h.db.jobs[invocation])
    h.session.custody = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation] == before and not h.db.evidence
    assert [operation for operation, _ in h.operations(invocation)][-1] == "decision_lost"


def test_d4_legacy_uncaptured_job_keeps_its_slot(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.session.enabled = False
    h.prepare(invocation)
    h.session.enabled = True
    with pytest.raises(ServiceFault, match="^worker_launch_capture_required$"):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation]["occupied"] and not h.db.relays


def test_d4_interrupted_before_sql_retry_reuses_clock_and_evidence(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    _lost(h, invocation)
    h.db.crash_on = "UPDATE control.decision_jobs"
    with pytest.raises(Crash):
        h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation]["occupied"] and not h.db.evidence
    key = decision_change_key(invocation, "decision_reconciled")
    reserved = h.session.intents[key].proposal
    assert isinstance(reserved, DecisionJobState) and reserved.stopEvidence is not None
    time.sleep(0.002)
    h.decisions.reconcile(invocation)
    reconciled = h.relays(invocation)[-1]
    assert reconciled["key"] == key and reconciled["after"] == reserved
    observation = derived_identity(invocation, "decision-evidence:decision_reconciled")
    assert list(h.db.evidence) == [observation]
    assert h.db.evidence[observation]["observedAt"] == reserved.stopEvidence.observedAt


def test_d4_unpublished_close_is_not_acknowledged_until_published(tmp_path: Path) -> None:
    h, invocation = _harness(tmp_path, limit=1), uuid4()
    h.prepare(invocation)
    h.session.terminals = False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.decisions.reconcile(invocation)
    assert not h.db.jobs[invocation]["occupied"]
    assert h.operations(invocation)[-1] == ("decision_reconciled", False)
    with pytest.raises(ServiceFault, match="^busy$"):
        h.prepare(uuid4())
    # The retry reports the historical close; it never closes again.
    h.session.terminals = True
    h.decisions.reconcile(invocation)
    assert h.operations(invocation)[-1] == ("decision_reconciled", True)
    assert len(h.relays(invocation)) == 2 and len(h.db.evidence) == 1
    h.prepare(uuid4())


def test_d4_two_reconciliations_close_once(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    _lost(h, invocation)
    h.decisions.reconcile(invocation)
    h.decisions.reconcile(invocation)
    assert [operation for operation, _ in h.operations(invocation)] == [
        "decision_prepared",
        "decision_lost",
        "decision_reconciled",
    ]
    assert len(h.db.evidence) == 1


# -- D5: retained result reuse ------------------------------------------------------


def test_d5_reuses_a_retained_result_only_after_its_published_close(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    assert h.condition(invocation) == "satisfied"
    assert len(h.runner.calls) == 1


def test_d5_refuses_reuse_while_the_close_is_pending(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    h.relays(invocation)[-1]["published"] = False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.condition(invocation)
    assert len(h.runner.calls) == 1


def test_d5_refuses_reuse_while_a_gap_exists(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    h.db.gaps[(FAMILY, invocation)] = uuid4()
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        h.condition(invocation)
    assert len(h.runner.calls) == 1


def test_d5_refuses_reuse_when_the_published_close_differs_from_the_row(
    harness: Harness,
) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    close = h.relays(invocation)[-1]
    close["after"] = close["after"].model_copy(update={"jobSha256": "0" * 64})
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.condition(invocation)


def test_d5_refuses_reuse_of_an_uncaptured_close(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    h.session.enabled = False
    assert h.condition(invocation) == "satisfied"
    h.session.enabled = True
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.condition(invocation)


def _seal(h: Harness, invocation: UUID, operation: str) -> None:
    """Replace the relays of one job with its marker, as reclaim does."""
    h.session.markers[invocation] = (operation, h.relays(invocation)[-1]["after"])
    h.db.relays[:] = [relay for relay in h.db.relays if relay["subject"] != invocation]


def test_d5_reuses_a_retained_result_from_its_marker(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    _seal(h, invocation, "decision_closed")
    assert h.relays(invocation) == []
    assert h.condition(invocation) == "satisfied"
    assert len(h.runner.calls) == 1


def test_d5_refuses_a_marker_that_does_not_release_the_slot(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    _seal(h, invocation, "decision_lost")
    with pytest.raises(ServiceFault, match="^job_authority_unavailable$"):
        h.condition(invocation)


def test_d5_refuses_a_marker_of_another_state(harness: Harness) -> None:
    h, invocation = harness, uuid4()
    assert h.condition(invocation) == "satisfied"
    _seal(h, invocation, "decision_closed")
    operation, state = h.session.markers[invocation]
    h.session.markers[invocation] = (
        operation,
        state.model_copy(update={"jobSha256": "0" * 64}),
    )
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        h.condition(invocation)


# -- Legacy behaviour with capture inactive ---------------------------------------


def test_inactive_capture_keeps_the_legacy_launch_close_and_reuse(tmp_path: Path) -> None:
    h, invocation = _harness(tmp_path, capture=False), uuid4()
    assert h.condition(invocation) == "satisfied"
    assert h.condition(invocation) == "satisfied"
    assert len(h.runner.calls) == 1
    assert not h.session.prepared and not h.db.relays and not h.db.gaps
    assert not any("recovery_session" in sql for sql in h.db.statements)
    row = h.db.jobs[invocation]
    assert row["session"]["sessionId"] != str(derived_identity(invocation, "decision-session"))
    assert (row["job"]["state"], row["occupied"], row["outcome"]) == ("stopped", False, "valid")
    [observation] = h.db.evidence
    assert observation != derived_identity(invocation, "decision-evidence:decision_closed")
    assert row["session"]["revokedAt"] == row["job"]["updatedAt"]


def test_inactive_capture_lost_then_reconciled_keeps_the_original_revocation(
    tmp_path: Path,
) -> None:
    h, invocation = _harness(tmp_path, capture=False), uuid4()
    _lost(h, invocation)
    lost = copy.deepcopy(h.db.jobs[invocation])
    # Legacy keeps the process result state on a lost row.
    assert (lost["job"]["state"], lost["occupied"], lost["outcome"]) == ("lost", True, "valid")
    time.sleep(0.002)
    h.decisions.reconcile(invocation)
    row = h.db.jobs[invocation]
    # The WP0 fix: the reconciliation keeps the original revocation clock.
    assert row["session"]["revokedAt"] == lost["session"]["revokedAt"]
    assert row["job"]["updatedAt"] != lost["job"]["updatedAt"]
    # Otherwise the legacy close is unchanged.
    assert (row["job"]["state"], row["occupied"], row["outcome"]) == (
        "stopped",
        False,
        "interrupted",
    )
    assert row["worker_instance"] == CONTAINER + "launcher-" + str(invocation)
    [evidence] = h.db.evidence.values()
    assert evidence["workerInstanceId"] == row["worker_instance"]
    assert row["job"]["supervisorEvidenceRef"]["artifactId"] == evidence["observationId"]
    assert not h.session.prepared and not h.db.relays and not h.db.gaps
    # A second reconciliation of a closed legacy job remains a no-op.
    h.decisions.reconcile(invocation)
    assert h.db.jobs[invocation] == row


# -- Decision 54: closes under accounting capture -----------------------------------


@pytest.fixture
def accounted(harness: Harness, monkeypatch: pytest.MonkeyPatch) -> Harness:
    """Run the harness with accounting and session capture both active."""
    from mycelial.services.recovery_quota_accounting import bind_quota_owner

    monkeypatch.setattr(decisions_module, "bind_quota_owner", bind_quota_owner)
    monkeypatch.setattr(decisions_module, "charge", _quota_charge)
    harness.db.accounting = True
    return harness


def _owner(h: Harness, operation: str, invocation: UUID) -> UUID:
    """Return the quota owner a decision change's intent binds (decision 54)."""
    key = decision_change_key(invocation, cast(Any, operation))
    return UUID(_receipt(h.session.intents[key]).transactionId)


def _charges(h: Harness) -> list[tuple[UUID, bool]]:
    return [charge for quota in h.db.quotas for charge in quota.charges]


def test_d2_close_under_accounting_is_owned_by_its_intent_and_frees_the_slot(
    accounted: Harness,
) -> None:
    h, invocation = accounted, uuid4()
    assert h.condition(invocation) == "satisfied"
    assert h.operations(invocation) == [("decision_prepared", True), ("decision_closed", True)]
    assert not h.db.jobs[invocation]["occupied"]
    assert not any(quota.gap for quota in h.db.quotas)
    # D1 keeps its own launch owner; the D2 relay charge is owned by D2's intent.
    assert (uuid5(invocation, "decision-launch"), False) in _charges(h)
    assert (_owner(h, "decision_closed", invocation), False) in _charges(h)


def test_d3_close_under_accounting_is_owned_by_its_intent_without_a_quota_gap(
    accounted: Harness,
) -> None:
    h, invocation = accounted, uuid4()
    _lost(h, invocation)
    assert h.operations(invocation) == [("decision_prepared", True), ("decision_lost", True)]
    assert not any(quota.gap for quota in h.db.quotas)
    assert (_owner(h, "decision_lost", invocation), True) in _charges(h)
    assert h.db.jobs[invocation]["occupied"]


def test_d4_reconciliation_under_accounting_is_owned_by_its_intent(accounted: Harness) -> None:
    h, invocation = accounted, uuid4()
    _lost(h, invocation)
    h.decisions.reconcile(invocation)
    assert [operation for operation, _ in h.operations(invocation)][-1] == "decision_reconciled"
    assert not h.db.jobs[invocation]["occupied"]
    assert not any(quota.gap for quota in h.db.quotas)
    assert (_owner(h, "decision_reconciled", invocation), False) in _charges(h)
