"""Bind continuation and the continued-job chain to their published root (ticket 47 WP2).

These unit tests exercise K1/K2, W1-W5 and I4 helpers against closed session
types and a recording session store. The installed PostgreSQL cases are in
``tests/integration/test_recovery_session_continuation_postgres.py``.
"""

from __future__ import annotations

import copy
import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
import rfc8785

from mycelial.services import recovery_continued_jobs as continued
from mycelial.services.recovery_journal import WorkerReconcileStopPlan, canonical
from mycelial.services.recovery_session_change_types import (
    CapacityFacts,
    ContinuationFacts,
    JobChannelState,
    JobRootLink,
    SessionChangePlan,
    continuation_change_key,
    derived_identity,
)
from mycelial.services.recovery_session_changes import PreparedSession, SessionCapture
from mycelial.services.recovery_worker_interruption import interrupt_key
from mycelial.services.recovery_worker_stop import _bound_interrupt, published_interrupt
from mycelial.services.settings import ServiceFault

NOW = "2026-11-22T12:00:00Z"
RUNNING_AT = "2026-11-22T12:00:05Z"
STOPPED_AT = "2026-11-22T12:10:00Z"
END = "2026-11-22T15:00:00Z"


def _sha(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _capacity(pending: int, running: int, returned: int) -> CapacityFacts:
    return CapacityFacts(pending=pending, running=running, returnReserved=returned)


@dataclass
class Job:
    """A continued job row, its task view and the K1 facts that rooted it."""

    checkpoint: UUID = field(default_factory=uuid4)
    holder: UUID = field(default_factory=uuid4)
    task_id: UUID = field(default_factory=uuid4)
    attempt: str = field(default_factory=lambda: str(uuid4()))
    previous: str = field(default_factory=lambda: str(uuid4()))

    def __post_init__(self) -> None:
        ids = continued.continuation_identities(self.checkpoint)
        self.ids = ids
        self.job = {
            "jobId": str(ids.job),
            "attemptId": self.attempt,
            "generation": 2,
            "state": "starting",
            "createdAt": NOW,
            "updatedAt": NOW,
            "completeBy": END,
        }
        self.session = {
            "sessionId": str(ids.session),
            "jobId": str(ids.job),
            "generation": 2,
            "issuedAt": NOW,
            "expiresAt": END,
            "state": "active",
        }
        self.task: dict[str, Any] = {
            "revision": 4,
            "lifecycle": "open",
            "progress": "running",
            "executionObservation": {"state": "unknown", "observedAt": NOW},
            "cancellation": {"state": "none", "updatedAt": NOW, "childrenStopState": "none"},
        }

    def row(self) -> dict[str, Any]:
        return {
            "job_id": self.ids.job,
            "task_id": self.task_id,
            "holder": self.holder,
            "coordinator_generation": 3,
            "result_id": self.ids.result,
            "session_active": self.session["state"] == "active",
            # A credential verifier: it must never reach a session state.
            "session_sha256": "f" * 64,
            "job": copy.deepcopy(self.job),
            "session": copy.deepcopy(self.session),
        }

    def state(self, capacity: CapacityFacts, evidence: Any = None) -> JobChannelState:
        return continued.channel_state(self.row(), self.task, capacity, evidence)

    def facts(self, **changes: Any) -> ContinuationFacts:
        values: dict[str, Any] = {
            "previousJobId": self.previous,
            "previousGeneration": 1,
            "previousStopRecordHash": "1" * 64,
            "checkpointId": str(self.checkpoint),
            "checkpointCreationRecordHash": "2" * 64,
            "stateSha256": "3" * 64,
            "inputSha256": "4" * 64,
            "ledgerSha256": "5" * 64,
            "profileSha256": "6" * 64,
            "handlerSha256": "7" * 64,
            "actionReceiptRefsSha256": "8" * 64,
            "attemptId": self.attempt,
            "previousCompleteBy": END,
            "completeBy": END,
            "beforeCapacity": _capacity(1, 0, 0),
        }
        return ContinuationFacts.model_validate(values | changes)

    def root_plan(self) -> SessionChangePlan:
        return SessionChangePlan(
            operation="job_continued",
            changeId=str(self.ids.key),
            subjectId=str(self.ids.job),
            mandatory=False,
            continuation=self.facts(),
            before=None,
        )


def _relay(plan: SessionChangePlan, after: Any, *, published: bool = True) -> Any:
    capsule = SimpleNamespace(plan=plan, after=after)
    intent = SimpleNamespace(recordHash=uuid4().hex * 2)
    terminal = SimpleNamespace(recordHash=uuid4().hex * 2) if published else None
    return SimpleNamespace(capsule=capsule, intent=intent, terminal=terminal)


class Session(SessionCapture):
    """A session store with retained relays and a recording custody boundary."""

    def __init__(self, relays: list[Any], *, outage: bool = False, gap: bool = False) -> None:
        settings = SimpleNamespace(kind="agent", recovery_journal_profile="/fixture.json")
        super().__init__(cast(Any, SimpleNamespace(settings=settings)))
        self.history, self.outage, self.gap = relays, outage, gap
        self.prepared: list[SessionChangePlan] = []
        self.saved: list[Any] = []

    def active(self, connection: Any) -> bool:
        return True

    def relays(self, connection: Any, family: Any, subject: UUID) -> list[Any]:
        return [item for item in self.history if item.capsule.plan.subjectId == str(subject)]

    def pending(self, connection: Any, family: Any, subject: UUID) -> bool:
        return self.gap or any(item.terminal is None for item in self.relays(None, family, subject))

    def relay(self, connection: Any, key: UUID) -> Any:
        return next((item for item in self.history if item.capsule.plan.changeId == str(key)), None)

    def prepare(  # type: ignore[override]
        self, connection: Any, operation: Any, subject: UUID, key: UUID, before: Any, **links: Any
    ) -> PreparedSession:
        if self.outage:
            raise ServiceFault("journal_unavailable")
        plan = SessionChangePlan(
            operation=operation,
            changeId=str(key),
            subjectId=str(subject),
            mandatory=False,
            root=links.get("root"),
            parentHash=links.get("parent_hash"),
            continuation=links.get("continuation"),
            before=before,
        )
        self.prepared.append(plan)
        receipt = SimpleNamespace(transactionId=str(uuid4()), bindingSha256="a" * 64)
        return PreparedSession(plan, None, cast(Any, receipt), False)

    def save(self, connection: Any, prepared: Any, after: Any) -> None:
        prepared.plan.validate_completion(after)
        self.saved.append(after)


def _store(session: Session) -> Any:
    return SimpleNamespace(session=session)


class _Rows:
    def __init__(self, value: Any) -> None:
        self.value = value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def scalar_one(self) -> Any:
        return self.value

    def mappings(self) -> _Rows:
        return self

    def one(self) -> Any:
        return self.value

    def one_or_none(self) -> Any:
        return self.value


@dataclass
class _Connection:
    """Answer the few owner reads these helpers make; record every statement."""

    capacity: CapacityFacts
    first_launch: bool = False
    statements: list[str] = field(default_factory=list)

    def execute(self, statement: Any, parameters: Any = None) -> _Rows:
        sql = str(statement)
        self.statements.append(sql)
        if "recovery_worker_launches" in sql:
            return _Rows(1 if self.first_launch else None)
        if "work_capacity" in sql:
            capacity = self.capacity
            return _Rows(
                {
                    "pending": capacity.pending,
                    "running": capacity.running,
                    "return_reserved": capacity.returnReserved,
                }
            )
        raise AssertionError(sql)


def _chain(job: Job) -> tuple[Session, Any, JobChannelState]:
    """A published K1 root whose after-state is the starting continued job."""
    after = job.state(_capacity(0, 1, 1))
    session = Session([_relay(job.root_plan(), after)])
    connection = _Connection(_capacity(0, 1, 1))
    chain = continued.continued_chain(_store(session), cast(Any, connection), job.ids.job)
    assert chain is not None and chain.published
    return session, chain, after


# -- K1 identities and decision-10 facts -----------------------------------------------


def test_continuation_reuses_the_frozen_key_and_uuid4_identities() -> None:
    checkpoint = uuid4()
    first = continued.continuation_identities(checkpoint)
    assert first == continued.continuation_identities(checkpoint)
    assert first.key == continuation_change_key(checkpoint) == uuid5(checkpoint, "continuation")
    for identity in (first.job, first.session, first.result, first.decision):
        assert identity.version == 4
    assert len({first.job, first.session, first.result, first.decision}) == 4
    other = continued.continuation_identities(uuid4())
    assert other.job != first.job and other.key != first.key


def test_continuation_never_extends_the_previous_bound_or_changes_the_attempt() -> None:
    job = Job()
    later = (datetime.fromisoformat(END) + timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError, match="session_continuation_deadline_extended"):
        job.facts(completeBy=later.replace("+00:00", "Z"))
    plan = job.root_plan()
    plan.validate_completion(job.state(_capacity(0, 1, 1)))
    with pytest.raises(ValueError, match="session_continuation"):
        foreign = job.row()
        foreign["job"]["attemptId"] = str(uuid4())
        plan.validate_completion(continued.channel_state(foreign, job.task, _capacity(0, 1, 1)))
    with pytest.raises(ValueError, match="session_continuation"):
        # Capacity must move pending -> running and return exactly once.
        plan.validate_completion(job.state(_capacity(1, 1, 1)))


def test_channel_state_keeps_credentials_and_instances_out_of_records() -> None:
    job = Job()
    evidence = {
        "observationId": str(uuid4()),
        "jobId": job.job["jobId"],
        "generation": 2,
        "observedAt": STOPPED_AT,
        "state": "stopped",
        "workerInstanceId": "container:secret-instance-name",
    }
    job.job.update(state="stopped", supervisorEvidenceRef={"artifactId": evidence["observationId"]})
    job.session.update(state="revoked", revokedAt=STOPPED_AT)
    state = job.state(_capacity(0, 0, 0), evidence)
    dumped = rfc8785.dumps(state.model_dump(mode="json")).decode()
    assert "f" * 64 not in dumped and "secret-instance-name" not in dumped
    assert state.stopEvidence is not None
    assert (
        state.stopEvidence.workerInstanceSha256
        == hashlib.sha256(b"container:secret-instance-name").hexdigest()
    )
    assert state.jobSha256 == _sha(job.job) and state.sessionRecordSha256 == _sha(job.session)
    with pytest.raises(ServiceFault, match="^worker_session_evidence_conflict$"):
        # A producer-less ``yielded`` observation is never stop evidence.
        job.state(_capacity(0, 0, 0), evidence | {"state": "yielded"})
    with pytest.raises(ServiceFault, match="^worker_session_evidence_conflict$"):
        job.session["issuedAt"] = "2026-11-22T13:00:00+01:00"
        job.state(_capacity(0, 0, 0), evidence)


def test_saved_checkpoint_identity_takes_only_owner_digests() -> None:
    job = uuid4()
    binding = "c" * 64
    assert continued.saved_checkpoint_id(job, 2, binding) == continued.saved_checkpoint_id(
        job, 2, binding
    )
    assert continued.saved_checkpoint_id(job, 3, binding) != continued.saved_checkpoint_id(
        job, 2, binding
    )
    with pytest.raises(ServiceFault, match="^invalid_request$"):
        continued.saved_checkpoint_id(job, 2, "free text")


# -- W6 and the exact before-state -----------------------------------------------------


def test_before_state_binds_the_untracked_running_step_of_the_published_head() -> None:
    job = Job()
    _, _, after = _chain(job)
    # W6: run_prepared moves the job to running with no record of its own.
    job.job.update(state="running", updatedAt=RUNNING_AT)
    job.task.update(revision=5)
    job.task["executionObservation"] = {"state": "running", "observedAt": RUNNING_AT}
    continued.verify_continued_row(after, job.row(), job.task)
    before = job.state(_capacity(0, 1, 1))
    assert before.jobState == "running" and before.executionObservation == "running"
    assert before.jobSha256 == _sha(job.job) != after.jobSha256
    assert before.taskSha256 == _sha(job.task) and before.taskRevision == 5
    assert (before.sessionId, before.generation, before.sessionIssuedAt) == (
        after.sessionId,
        after.generation,
        after.sessionIssuedAt,
    )
    assert before.sessionRecordSha256 == after.sessionRecordSha256


@pytest.mark.parametrize(
    "tamper",
    [
        lambda job: job.job.update(state="running", completeBy="2026-11-22T16:00:00Z"),
        lambda job: job.job.update(generation=3),
        lambda job: job.session.update(sessionId=str(uuid4())),
        lambda job: job.task.update(lifecycle="completed"),
        lambda job: job.job.update(state="stopped"),
        lambda job: job.task.update(revision=3),
    ],
)
def test_a_row_that_is_not_the_published_head_is_refused(tamper: Any) -> None:
    job = Job()
    _, _, after = _chain(job)
    tamper(job)
    with pytest.raises(ServiceFault, match="^worker_session_evidence_conflict$"):
        continued.verify_continued_row(after, job.row(), job.task)


# -- W1-W5 through begin/complete --------------------------------------------------------


def _begin(job: Job, session: Session, chain: Any, operation: Any, **kwargs: Any) -> Any:
    capacity = _capacity(0, 1, 1)
    return continued.begin_job_change(
        _store(session),
        cast(Any, _Connection(capacity)),
        chain,
        operation,
        job.row(),
        job.task,
        capacity,
        **kwargs,
    )


def test_replacement_names_the_k1_root_and_published_head_and_reuses_its_key() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    prepared = _begin(job, session, chain, "session_replaced")
    plan = session.prepared[-1]
    assert plan.root == chain.root and plan.root is not None
    assert plan.root.origin == "job_continued" and plan.parentHash == chain.head_hash
    assert plan.before == job.state(_capacity(0, 1, 1)) and plan.scopes == ["session"]
    again = _begin(job, session, chain, "session_replaced")
    assert again.key == prepared.key  # exact retry or racing replacement: one intent
    next_session = continued.replacement_session_id(job.ids.job, 2)
    assert next_session.version == 4
    job.job.update(generation=3, updatedAt=RUNNING_AT)
    job.session.update(sessionId=str(next_session), generation=3, issuedAt=RUNNING_AT)
    session.save(None, prepared, job.state(_capacity(0, 1, 1)))
    with pytest.raises(ValueError, match="session_replacement"):
        # A replacement never moves capacity.
        session.save(None, prepared, job.state(_capacity(1, 1, 1)))


def test_custody_outage_refuses_ordinary_changes_before_any_mutation() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    session.outage = True
    for operation in ("session_replaced", "job_finished", "job_returned"):
        with pytest.raises(ServiceFault, match="^journal_unavailable$"):
            _begin(job, session, chain, operation)
    assert session.saved == []


def test_a_pending_or_gapped_head_denies_before_custody() -> None:
    job = Job()
    after = job.state(_capacity(0, 1, 1))
    pending = Session([_relay(job.root_plan(), after, published=False)])
    chain = continued.continued_chain(
        _store(pending), cast(Any, _Connection(after.capacity)), job.ids.job
    )
    assert chain is not None
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        _begin(job, pending, chain, "job_finished")
    gapped = Session([_relay(job.root_plan(), after)], gap=True)
    chain = continued.continued_chain(
        _store(gapped), cast(Any, _Connection(after.capacity)), job.ids.job
    )
    assert chain is not None
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        _begin(job, gapped, chain, "job_finished")
    assert pending.prepared == [] and gapped.prepared == []


def test_a_first_job_keeps_ticket_31_capture() -> None:
    job = Job()
    session, _, _ = _chain(job)
    connection = _Connection(_capacity(0, 1, 1), first_launch=True)
    assert continued.continued_chain(_store(session), cast(Any, connection), job.ids.job) is None


def _stop(job: Job, *, observed: str = STOPPED_AT) -> dict[str, Any]:
    evidence = {
        "observationId": str(continued.stop_evidence_id(job.ids.job, 2)),
        "jobId": job.job["jobId"],
        "generation": 2,
        "observedAt": observed,
        "state": "stopped",
        "workerInstanceId": "instance",
    }
    job.job.update(state="stopped", updatedAt=observed, supervisorEvidenceRef={"artifactId": "x"})
    job.session.update(state="revoked")
    job.session.setdefault("revokedAt", observed)
    return evidence


def test_finish_and_return_release_exactly_one_hold_with_stop_evidence() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    finished = _begin(job, session, chain, "job_finished")
    returned = _begin(job, session, chain, "job_returned")
    assert finished.key != returned.key
    assert session.prepared[-1].scopes == ["accounting", "child", "session"]
    evidence = _stop(job)
    job.task.update(revision=5, lifecycle="completed")
    job.task.pop("progress")
    session.save(None, finished, job.state(_capacity(0, 0, 0), evidence))
    with pytest.raises(ValueError, match="session_stop"):
        session.save(None, finished, job.state(_capacity(1, 0, 0), evidence))
    job.task.update(lifecycle="open", progress="recovering")
    session.save(None, returned, job.state(_capacity(1, 0, 0), evidence))
    with pytest.raises(ValueError, match="session_stop"):
        # An elapsed bound returns no pending place, so it is a finish instead.
        job.task.update(lifecycle="expired")
        job.task.pop("progress")
        session.save(None, returned, job.state(_capacity(0, 0, 0), evidence))


def _interrupted(job: Job, session: Session, chain: Any) -> Any:
    """Append WP1's published job_interrupted record of the running channel."""
    job.job.update(state="running", updatedAt=RUNNING_AT)
    before = job.state(_capacity(0, 1, 1))
    root, parent = chain.link()
    plan = SessionChangePlan(
        operation="job_interrupted",
        changeId=str(interrupt_key(job.ids.job, 2, job.session["sessionId"])),
        subjectId=str(job.ids.job),
        mandatory=True,
        root=root,
        parentHash=parent,
        before=before,
    )
    job.job.update(state="lost", updatedAt="2026-11-22T12:05:00Z")
    job.session.update(state="revoked", revokedAt="2026-11-22T12:05:00Z")
    job.task.update(revision=6, progress="recovering")
    relay = _relay(plan, job.state(_capacity(0, 1, 1)))
    session.history.append(relay)
    return relay


def test_reconciled_stop_binds_the_exact_published_interruption() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    relay = _interrupted(job, session, chain)
    connection = cast(Any, _Connection(_capacity(0, 1, 1)))
    chain = continued.continued_chain(_store(session), connection, job.ids.job)
    assert chain is not None and chain.head_hash == relay.terminal.recordHash
    key = interrupt_key(job.ids.job, 2, job.session["sessionId"])
    prepared = _begin(
        job,
        session,
        chain,
        "job_stop_reconciled",
        head_operations=("job_interrupted",),
        head_key=key,
    )
    assert session.prepared[-1].parentHash == relay.terminal.recordHash
    with pytest.raises(ServiceFault, match="^worker_session_evidence_conflict$"):
        _begin(
            job,
            session,
            chain,
            "job_stop_reconciled",
            head_operations=("job_interrupted",),
            head_key=uuid4(),
        )
    revoked_at = job.session["revokedAt"]
    evidence = _stop(job, observed=STOPPED_AT)
    assert job.session["revokedAt"] == revoked_at
    job.task.update(revision=7)
    session.save(None, prepared, job.state(_capacity(1, 0, 0), evidence))
    job.session["revokedAt"] = STOPPED_AT
    with pytest.raises(ValueError, match="session_channel_regression"):
        session.save(None, prepared, job.state(_capacity(1, 0, 0), evidence))


def test_reconciled_stop_is_refused_without_a_published_interruption() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    job.job.update(state="lost")
    job.session.update(state="revoked", revokedAt=RUNNING_AT)
    with pytest.raises(ServiceFault):
        # The lost row is not the published head (an uncaptured interruption).
        _begin(job, session, chain, "job_stop_reconciled", head_operations=("job_interrupted",))
    relay = _interrupted(Job(), session, chain)
    relay.terminal = None
    assert session.pending(None, "worker_jobs", UUID(relay.capsule.plan.subjectId))


def test_an_interruption_over_an_unpublished_root_never_authorizes_reconciliation() -> None:
    job = Job()
    session, chain, _ = _chain(job)
    relay = _interrupted(job, session, chain)
    relay.capsule.plan = relay.capsule.plan.model_copy(
        update={
            "root": JobRootLink(origin="job_continued", state="pending", recordHash="9" * 64),
            "parentHash": None,
        }
    )
    connection = cast(Any, _Connection(_capacity(0, 1, 1)))
    chain = continued.continued_chain(_store(session), connection, job.ids.job)
    assert chain is not None
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        _begin(job, session, chain, "job_stop_reconciled", head_operations=("job_interrupted",))


# -- I4 on a first job -------------------------------------------------------------------


def _first_lost(job: Job) -> tuple[Session, dict[str, Any], Any]:
    launch = JobRootLink(origin="worker_launch", state="published", recordHash="b" * 64)
    job.job.update(state="running", generation=1)
    job.session.update(generation=1)
    before = job.state(_capacity(0, 1, 1))
    plan = SessionChangePlan(
        operation="job_interrupted",
        changeId=str(interrupt_key(job.ids.job, 1, job.session["sessionId"])),
        subjectId=str(job.ids.job),
        mandatory=True,
        root=launch,
        parentHash="b" * 64,
        before=before,
    )
    job.job.update(state="lost")
    job.session.update(state="revoked", revokedAt=RUNNING_AT)
    job.task.update(revision=5, progress="recovering")
    relay = _relay(plan, job.state(_capacity(0, 1, 1)))
    return Session([relay]), job.row(), relay


def test_first_job_reconciliation_binds_the_published_interrupt_record() -> None:
    session, row, relay = _first_lost(Job())
    store = _store(session)
    assert published_interrupt(store, cast(Any, None), row) == relay.terminal.recordHash
    relay.terminal = None
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        published_interrupt(store, cast(Any, None), row)
    gapped = Session([], gap=True)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        published_interrupt(_store(gapped), cast(Any, None), row)
    # A legacy interruption that predates session capture binds nothing.
    assert published_interrupt(_store(Session([])), cast(Any, None), row) is None


def test_first_job_interrupt_must_match_generation_session_and_revocation() -> None:
    session, row, relay = _first_lost(Job())
    store = _store(session)
    changed = copy.deepcopy(row)
    changed["session"]["revokedAt"] = STOPPED_AT
    with pytest.raises(ServiceFault, match="^worker_reconciliation_evidence_conflict$"):
        published_interrupt(store, cast(Any, None), changed)
    unpublished_root = relay.capsule.plan.model_copy(
        update={
            "root": JobRootLink(origin="worker_launch", state="uncaptured"),
            "parentHash": None,
        }
    )
    relay.capsule.plan = unpublished_root
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        published_interrupt(store, cast(Any, None), row)


def test_interrupt_binding_is_omitted_from_legacy_reconciliation_bindings() -> None:
    assert "interruptRecordHash" in WorkerReconcileStopPlan.model_fields
    field_info = WorkerReconcileStopPlan.model_fields["interruptRecordHash"]
    assert field_info.default is None and field_info.exclude_if is not None
    cap = SimpleNamespace(
        jobId=str(uuid4()),
        generation=1,
        sessionId=str(uuid4()),
        beforeSessionRevokedAt=RUNNING_AT,
        interruptRecordHash="d" * 64,
    )
    with pytest.raises(ServiceFault, match="^worker_reconciliation_evidence_conflict$"):
        _bound_interrupt(_store(Session([])), cast(Any, None), cast(Any, cap))
    cap.interruptRecordHash = None
    _bound_interrupt(_store(Session([])), cast(Any, None), cast(Any, cap))
    assert canonical  # imported binding helper stays the one ticket 31 uses


# -- K2 over a W2 checkpoint ---------------------------------------------------------------


def _checkpoint(job: Job) -> tuple[Session, dict[str, Any]]:
    identifier = continued.saved_checkpoint_id(job.ids.job, 2, "e" * 64)
    content = b'{"next":2}'
    refs: list[dict[str, str]] = []
    row = {
        "checkpoint_id": identifier,
        "job_id": job.ids.job,
        "task_id": job.task_id,
        "input_sha256": "4" * 64,
        "ledger_sha256": "5" * 64,
        "profile_sha256": "6" * 64,
        "delete_by": datetime(2026, 11, 23, tzinfo=UTC),
        "consumed": False,
        "content": content,
        "record": {
            "checkpointId": str(identifier),
            "jobId": str(job.ids.job),
            "stateSha256": hashlib.sha256(content).hexdigest(),
            "createdAt": RUNNING_AT,
            "actionReceiptRefs": refs,
        },
    }
    state = continued.checkpoint_state(row, 2, 8192 + len(content))
    root = JobRootLink(origin="job_continued", state="published", recordHash="c" * 64)
    plan = SessionChangePlan(
        operation="checkpoint_saved",
        changeId=str(continued.checkpoint_change_key(identifier)),
        subjectId=str(identifier),
        mandatory=False,
        root=root,
        parentHash="c" * 64,
        before=None,
    )
    plan.validate_completion(state)
    assert plan.scopes == ["accounting", "deletion", "session"]
    return Session([_relay(plan, state)]), row


def test_k2_accepts_only_the_published_unchanged_w2_creation() -> None:
    job = Job()
    session, row = _checkpoint(job)
    record_hash, state = continued.saved_checkpoint(_store(session), cast(Any, None), row)
    assert record_hash == session.history[0].terminal.recordHash
    assert state.checkpointId == str(row["checkpoint_id"]) and not state.consumed
    for change in (
        {"ledger_sha256": "0" * 64},
        {"input_sha256": "0" * 64},
        {"profile_sha256": "0" * 64},
        {"delete_by": datetime(2026, 11, 24, tzinfo=UTC)},
        {"content": b"tampered"},
    ):
        with pytest.raises(ServiceFault, match="^checkpoint_evidence_conflict$"):
            continued.saved_checkpoint(_store(session), cast(Any, None), row | change)
    # Payload removal or a shortened bound keeps authenticating (K5).
    shortened = row | {"content": None, "delete_by": datetime(2026, 11, 22, 18, tzinfo=UTC)}
    continued.saved_checkpoint(_store(session), cast(Any, None), shortened)
    session.history[0].terminal = None
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        continued.saved_checkpoint(_store(session), cast(Any, None), row)
    with pytest.raises(ServiceFault, match="^checkpoint_capture_required$"):
        continued.saved_checkpoint(_store(Session([])), cast(Any, None), row)


def test_continuation_needs_the_previous_continued_jobs_published_stop() -> None:
    job = Job()
    session, chain, _ = _chain(job)

    class _Tasks(_Connection):
        def execute(self, statement: Any, parameters: Any = None) -> _Rows:
            if "work_tasks" in str(statement):
                return _Rows(job.task)
            return super().execute(statement, parameters)

    connection = cast(Any, _Tasks(_capacity(0, 1, 1)))
    with pytest.raises(ServiceFault, match="^supervisor_stop_unknown$"):
        # The head is K1 itself: the previous job never stopped.
        continued.continued_stop(_store(session), connection, chain, job.row())
    prepared = _begin(job, session, chain, "job_finished")
    evidence = _stop(job)
    job.task.update(revision=5, lifecycle="completed")
    job.task.pop("progress")
    stopped = job.state(_capacity(0, 0, 0), evidence)
    session.save(None, prepared, stopped)
    session.history.append(_relay(prepared.plan, stopped))
    chain = continued.continued_chain(_store(session), connection, job.ids.job)
    assert chain is not None
    previous = continued.continued_stop(_store(session), connection, chain, job.row())
    assert previous.record_hash == session.history[-1].terminal.recordHash
    assert previous.generation == 2
    other = job.row() | {"holder": uuid4()}
    with pytest.raises(ServiceFault, match="^supervisor_stop_unknown$"):
        continued.continued_stop(_store(session), connection, chain, other)


def test_capacity_scan_is_bounded_and_denies_rather_than_truncating() -> None:
    class _Many:
        def execute(self, statement: Any, parameters: Any = None) -> Any:
            assert parameters == {"limit": 3}
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [uuid4()] * 3))

    session = Session([])
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        continued.require_continued_stops(_store(session), cast(Any, _Many()), 2)


def test_change_keys_name_one_transition_of_one_generation() -> None:
    job, session = uuid4(), str(uuid4())
    key = continued.change_key(job, "job_finished", 2, session)
    assert key == continued.change_key(job, "job_finished", 2, session)
    assert key != continued.change_key(job, "job_finished", 3, session)
    assert key != continued.change_key(job, "job_returned", 2, session)
    assert continued.stop_evidence_id(job, 2).version == 4
    assert derived_identity(job, "stop-evidence:2") == continued.stop_evidence_id(job, 2)
    assert uuid5(NAMESPACE_URL, "x").version == 5
