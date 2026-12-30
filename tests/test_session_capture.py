"""Keep session capture closed, bounded, chain-linked and fail-closed (ticket 47 WP0)."""

from __future__ import annotations

import base64
import contextlib
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import ValidationError
from sqlalchemy import Connection

from mycelial.services.recovery_journal import (
    RECEIPT_DOMAIN,
    RECORD_DOMAIN,
    AppendReceipt,
    AuthorityRef,
    EntityRef,
    JournalRecord,
    RecordPage,
    SessionChangeCapsule,
    SessionChangeIntent,
    SignedRecord,
    TransactionState,
    _record_page,
    authority_completion_hash,
    digest,
    session_change_binding,
    session_change_entities,
    session_change_transaction_id,
    sign,
    unsigned,
)
from mycelial.services.recovery_session_change_types import (
    MAX_PLAN_BYTES,
    SESSION_OPERATIONS,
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
from mycelial.services.recovery_session_changes import (
    MAX_HISTORY_SUBJECTS,
    JobChain,
    PreparedSession,
    SessionCapture,
)
from mycelial.services.settings import ServiceFault

NOW = "2026-11-22T12:00:00Z"
LATER = "2026-11-22T13:00:00Z"
LATEST = "2026-11-22T14:00:00Z"
END = "2026-11-22T15:00:00Z"
HASH = "a" * 64


def _id() -> str:
    return str(uuid4())


def _key() -> str:
    return str(uuid5(NAMESPACE_URL, _id()))


def _capacity(pending: int, running: int, returned: int) -> CapacityFacts:
    return CapacityFacts(pending=pending, running=running, returnReserved=returned)


def _channel(**changes: Any) -> JobChannelState:
    values: dict[str, Any] = {
        "jobId": _id(),
        "taskId": _id(),
        "attemptId": _id(),
        "resultId": _id(),
        "sessionId": _id(),
        "generation": 2,
        "holderId": _id(),
        "coordinatorGeneration": 3,
        "jobState": "running",
        "sessionState": "active",
        "jobSha256": "b" * 64,
        "sessionRecordSha256": "c" * 64,
        "taskRevision": 5,
        "taskSha256": "d" * 64,
        "taskLifecycle": "open",
        "taskProgress": "running",
        "executionObservation": "running",
        "cancellationState": "none",
        "jobCreatedAt": NOW,
        "sessionIssuedAt": NOW,
        "expiresAt": END,
        "capacity": _capacity(1, 2, 2),
    }
    return JobChannelState.model_validate(values | changes)


def _evidence(generation: int = 2, **changes: Any) -> StopEvidenceFacts:
    values: dict[str, Any] = {
        "evidenceId": _id(),
        "evidenceSha256": "e" * 64,
        "state": "stopped",
        "generation": generation,
        "observedAt": LATER,
        "workerInstanceSha256": "f" * 64,
    }
    return StopEvidenceFacts.model_validate(values | changes)


def _published(origin: str = "job_continued") -> JobRootLink:
    return JobRootLink.model_validate({"origin": origin, "state": "published", "recordHash": HASH})


def _plan(operation: Any, before: Any, **changes: Any) -> SessionChangePlan:
    family = SESSION_OPERATIONS[operation][0]
    values: dict[str, Any] = {
        "operation": operation,
        "changeId": _key(),
        "subjectId": before.jobId if before is not None else _id(),
        "mandatory": mandatory_rule(operation) == "always",
        "before": before,
    }
    root_rule = SESSION_OPERATIONS[operation][5]
    if root_rule != "self":
        origin = {
            "continuation": "job_continued",
            "any_job": "worker_launch",
            "decision": "decision_prepared",
        }[root_rule]
        values |= {"root": _published(origin), "parentHash": "9" * 64}
    del family
    return SessionChangePlan.model_validate(values | changes)


def _continuation(previous: str, attempt: str, **changes: Any) -> ContinuationFacts:
    values: dict[str, Any] = {
        "previousJobId": previous,
        "previousGeneration": 1,
        "previousStopRecordHash": "1" * 64,
        "checkpointId": _id(),
        "checkpointCreationRecordHash": "2" * 64,
        "stateSha256": "3" * 64,
        "inputSha256": "4" * 64,
        "ledgerSha256": "5" * 64,
        "profileSha256": "6" * 64,
        "handlerSha256": "7" * 64,
        "actionReceiptRefsSha256": "8" * 64,
        "attemptId": attempt,
        "previousCompleteBy": END,
        "completeBy": END,
        "beforeCapacity": _capacity(1, 0, 0),
    }
    return ContinuationFacts.model_validate(values | changes)


def _decision(**changes: Any) -> DecisionJobState:
    job = _id()
    values: dict[str, Any] = {
        "jobId": job,
        "role": "policy_check",
        "holderId": _id(),
        "sessionId": _id(),
        "quotaOwnerId": str(uuid5(UUID(job), "decision-launch")),
        "handlerSha256": "1" * 64,
        "contextSha256": "2" * 64,
        "jobState": "running",
        "sessionState": "active",
        "occupied": True,
        "outcome": "running",
        "jobSha256": "3" * 64,
        "sessionRecordSha256": "4" * 64,
        "createdAt": NOW,
        "expiresAt": END,
    }
    return DecisionJobState.model_validate(values | changes)


# -- Closed catalogue ------------------------------------------------------------


def test_every_operation_maps_to_one_family_rule_and_frozen_scope_set() -> None:
    assert set(SESSION_OPERATIONS) == {
        "job_continued",
        "session_replaced",
        "checkpoint_saved",
        "job_finished",
        "job_returned",
        "job_stop_reconciled",
        "job_interrupted",
        "decision_prepared",
        "decision_closed",
        "decision_lost",
        "decision_reconciled",
    }
    # Decision 5: only interruption and the lost decision close are mandatory.
    assert {name for name in SESSION_OPERATIONS if mandatory_rule(name) == "always"} == {
        "job_interrupted",
        "decision_lost",
    }
    scopes = {name: entry[4] for name, entry in SESSION_OPERATIONS.items()}
    # Decisions 8, 10 and 12 fix each scope set to its ticket 31 counterpart.
    assert scopes["job_continued"] == ("accounting", "session")
    assert scopes["session_replaced"] == ("session",)
    assert scopes["checkpoint_saved"] == ("accounting", "deletion", "session")
    for stop in ("job_finished", "job_returned", "job_stop_reconciled"):
        assert scopes[stop] == ("accounting", "child", "session")
    assert scopes["job_interrupted"] == ("child", "session")
    for decision in ("decision_prepared", "decision_closed", "decision_lost"):
        assert scopes[decision] == ("session",)
    assert all(list(value) == sorted(value) for value in scopes.values())


def test_states_reject_free_text_credentials_coercion_and_local_clocks() -> None:
    raw = _channel().model_dump()
    for name, value in (
        ("sessionSha256", "0" * 64),  # the channel token verifier is a credential digest
        ("token", "secret-session-token"),
        ("reason", "worker crashed because of private input"),
        ("workerInstanceId", "rootless-container:abc"),
        ("generation", "2"),
        ("jobState", "yielded"),  # no launcher or producer exists for yielded jobs
    ):
        with pytest.raises(ValidationError):
            JobChannelState.model_validate(raw | {name: value})
    with pytest.raises(ValidationError, match="session_clock_requires_utc"):
        JobChannelState.model_validate(raw | {"sessionIssuedAt": "2026-11-22T13:00:00+01:00"})
    with pytest.raises(ValidationError):
        DecisionJobState.model_validate(_decision().model_dump() | {"role": "planner"})
    with pytest.raises(ValidationError):
        StopEvidenceFacts.model_validate(
            _evidence().model_dump() | {"workerInstance": "rootless-container:abc"}
        )
    with pytest.raises(ValidationError):
        CheckpointState.model_validate(
            {
                "checkpointId": _id(),
                "jobId": _id(),
                "taskId": _id(),
                "generation": 2,
                "stateSha256": HASH,
                "inputSha256": HASH,
                "ledgerSha256": HASH,
                "profileSha256": HASH,
                "actionReceiptRefsSha256": HASH,
                "createdAt": NOW,
                "deleteBy": END,
                "chargedBytes": 10,
                "state": "base64-checkpoint-bytes",
            }
        )


def test_entity_identities_are_uuid4_and_derived_identities_are_stable() -> None:
    with pytest.raises(ValidationError):
        _channel(jobId=str(uuid5(NAMESPACE_URL, "x")))
    checkpoint = uuid4()
    first = derived_identity(checkpoint, "continuation")
    assert first == derived_identity(str(checkpoint), "continuation")
    assert first.version == 4 and first != derived_identity(checkpoint, "continuation:session")
    _channel(jobId=str(first))


def test_plan_enforces_mandatory_flags_subjects_before_and_size_bound() -> None:
    running = _channel()
    with pytest.raises(ValidationError, match="session_mandatory_flag"):
        _plan("job_finished", running, mandatory=True)
    with pytest.raises(ValidationError, match="session_mandatory_flag"):
        _plan("job_interrupted", running, mandatory=False)
    with pytest.raises(ValidationError, match="session_subject_mismatch"):
        _plan("job_finished", running, subjectId=_id())
    with pytest.raises(ValidationError, match="session_before_required"):
        _plan("job_finished", None, subjectId=running.jobId)
    with pytest.raises(ValidationError, match="session_before_type"):
        _plan("decision_closed", running)
    with pytest.raises(ValidationError):
        _plan("job_finished", running, explanation="free text never enters custody")
    assert len(_plan("job_finished", running).model_dump_json()) < MAX_PLAN_BYTES


def test_plans_name_their_job_root_and_only_mandatory_changes_skip_proof() -> None:
    running = _channel()
    # Ordinary W rows need a published continuation root and its parent link.
    with pytest.raises(ValidationError, match="session_root_required"):
        _plan("job_finished", running, root=None, parentHash=None)
    with pytest.raises(ValidationError, match="session_root_origin"):
        _plan("job_finished", running, root=_published("worker_launch"))
    with pytest.raises(ValidationError, match="session_parent_required"):
        _plan("job_finished", running, parentHash=None)
    pending = JobRootLink(origin="job_continued", state="pending", recordHash=HASH)
    with pytest.raises(ValidationError, match="session_root_unpublished"):
        _plan("job_finished", running, root=pending, parentHash=None)
    # I3: interruption commits on a pending or uncaptured root, without a parent.
    uncaptured = JobRootLink(origin="worker_launch", state="uncaptured")
    for root in (pending, uncaptured):
        _plan("job_interrupted", running, root=root, parentHash=None)
    with pytest.raises(ValidationError, match="session_root_unpublished"):
        _plan("job_interrupted", running, root=uncaptured, parentHash=HASH)
    with pytest.raises(ValidationError, match="session_root_hash"):
        JobRootLink(origin="worker_launch", state="published")
    with pytest.raises(ValidationError, match="session_root_hash"):
        JobRootLink(origin="worker_launch", state="uncaptured", recordHash=HASH)
    # Roots never name another root.
    with pytest.raises(ValidationError, match="session_root_unexpected"):
        _plan("decision_prepared", None, root=_published("decision_prepared"))


# -- Closed transitions ------------------------------------------------------------


def test_continuation_keeps_the_attempt_and_never_extends_the_original_bound() -> None:
    previous, attempt = _id(), _id()
    facts = _continuation(previous, attempt)
    after = _channel(
        attemptId=attempt,
        jobState="starting",
        executionObservation="unknown",
        capacity=_capacity(0, 1, 1),
    )
    plan = _plan("job_continued", None, subjectId=after.jobId, continuation=facts)
    plan.validate_completion(after)
    with pytest.raises(ValidationError, match="session_continuation_deadline_extended"):
        _continuation(previous, attempt, completeBy="2026-11-22T16:00:00Z")
    for wrong in (
        after.model_copy(update={"attemptId": _id()}),
        after.model_copy(update={"generation": 3}),
        after.model_copy(update={"expiresAt": LATEST}),
        after.model_copy(update={"capacity": _capacity(1, 1, 1)}),
    ):
        with pytest.raises(ValueError, match="session_continuation"):
            plan.validate_completion(wrong)
    # The continued job is a new stable job: it never reuses the previous job ID.
    reused = _plan("job_continued", None, subjectId=previous, continuation=facts)
    with pytest.raises(ValueError, match="session_continuation"):
        reused.validate_completion(after.model_copy(update={"jobId": previous}))
    with pytest.raises(ValidationError, match="session_continuation_facts"):
        _plan("job_continued", None, subjectId=after.jobId)
    with pytest.raises(ValidationError, match="session_continuation_facts"):
        _plan("job_finished", _channel(), continuation=facts)


def test_interruption_revokes_the_exact_channel_and_keeps_every_hold() -> None:
    running = _channel(cancellationState="requested")
    plan = _plan("job_interrupted", running)
    lost = running.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "taskProgress": "recovering",
            "executionObservation": "unknown",
            "cancellationState": "unconfirmed",
            "taskRevision": 6,
        }
    )
    plan.validate_completion(lost)
    for wrong in (
        # Interruption never releases running or return capacity.
        lost.model_copy(update={"capacity": _capacity(1, 1, 1)}),
        # It binds the exact channel generation and session.
        lost.model_copy(update={"generation": 3}),
        lost.model_copy(update={"sessionId": _id()}),
        # It never turns the unknown outcome into a known one.
        lost.model_copy(update={"executionObservation": "stopped"}),
        lost.model_copy(update={"cancellationState": "confirmed"}),
    ):
        with pytest.raises(ValueError, match="session_interruption"):
            plan.validate_completion(wrong)
    # A stopped job needs installed stop evidence; interruption has none.
    with pytest.raises(ValidationError, match="session_channel_stop_evidence"):
        JobChannelState.model_validate(lost.model_dump() | {"jobState": "stopped"})
    with pytest.raises(ValueError, match="session_channel_regression"):
        plan.validate_completion(lost.model_copy(update={"taskRevision": 4}))


def test_only_stop_evidence_releases_exactly_one_hold() -> None:
    running = _channel()
    stopped = running.model_copy(
        update={
            "jobState": "stopped",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "executionObservation": "completed",
            "taskLifecycle": "completed",
            "taskProgress": None,
            "capacity": _capacity(1, 1, 1),
            "stopEvidence": _evidence(),
        }
    )
    _plan("job_finished", running).validate_completion(stopped)
    with pytest.raises(ValueError, match="session_stop"):
        _plan("job_finished", running).validate_completion(
            stopped.model_copy(update={"capacity": _capacity(1, 0, 0)})
        )
    returned = stopped.model_copy(
        update={
            "taskLifecycle": "open",
            "taskProgress": "recovering",
            "capacity": _capacity(2, 1, 1),
        }
    )
    _plan("job_returned", running).validate_completion(returned)
    with pytest.raises(ValueError, match="session_stop"):
        _plan("job_returned", running).validate_completion(stopped)
    with pytest.raises(ValidationError, match="session_channel_stop_generation"):
        JobChannelState.model_validate(
            stopped.model_dump() | {"stopEvidence": _evidence(generation=1).model_dump()}
        )


def test_reconciled_stop_keeps_the_original_revocation_clock() -> None:
    lost = _channel(
        jobState="lost",
        sessionState="revoked",
        revokedAt=LATER,
        taskProgress="recovering",
        executionObservation="unknown",
    )
    plan = _plan("job_stop_reconciled", lost)
    reconciled = lost.model_copy(
        update={
            "jobState": "stopped",
            "executionObservation": "stopped",
            "capacity": _capacity(2, 1, 1),
            "stopEvidence": _evidence(observedAt=LATEST),
        }
    )
    plan.validate_completion(reconciled)
    with pytest.raises(ValueError, match="session_channel_regression"):
        plan.validate_completion(reconciled.model_copy(update={"revokedAt": LATEST}))
    with pytest.raises(ValueError, match="session_reconciliation"):
        active = lost.model_copy(
            update={"jobState": "running", "sessionState": "active", "revokedAt": None}
        )
        _plan("job_stop_reconciled", active).validate_completion(
            reconciled.model_copy(update={"revokedAt": LATER})
        )


def test_replacement_advances_one_generation_without_moving_capacity() -> None:
    running = _channel()
    replaced = running.model_copy(
        update={"generation": 3, "sessionId": _id(), "sessionIssuedAt": LATER}
    )
    plan = _plan("session_replaced", running)
    plan.validate_completion(replaced)
    for wrong in (
        replaced.model_copy(update={"generation": 4}),
        replaced.model_copy(update={"sessionId": running.sessionId}),
        replaced.model_copy(update={"capacity": _capacity(1, 1, 1)}),
    ):
        with pytest.raises(ValueError, match="session_replacement"):
            plan.validate_completion(wrong)
    with pytest.raises(ValueError, match="session_channel_identity"):
        plan.validate_completion(replaced.model_copy(update={"expiresAt": LATEST}))


def test_decision_slot_is_freed_only_with_stop_evidence() -> None:
    running = _decision()
    _plan("decision_prepared", None, subjectId=running.jobId).validate_completion(running)
    stopped = running.model_copy(
        update={
            "jobState": "stopped",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "occupied": False,
            "outcome": "valid",
            "stopEvidence": _evidence(generation=1),
        }
    )
    _plan("decision_closed", running).validate_completion(stopped)
    lost = running.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "outcome": "error",
        }
    )
    lost_plan = _plan("decision_lost", running)
    assert lost_plan.mandatory
    lost_plan.validate_completion(lost)
    # A lost close cannot free the slot, and no slot is freed without evidence.
    with pytest.raises(ValidationError, match="session_decision_slot_released"):
        DecisionJobState.model_validate(lost.model_dump() | {"occupied": False})
    with pytest.raises(ValueError, match="session_decision_close"):
        _plan("decision_closed", running).validate_completion(
            stopped.model_copy(update={"occupied": True})
        )
    interrupted = stopped.model_copy(update={"outcome": "interrupted"})
    _plan("decision_reconciled", lost).validate_completion(interrupted)
    with pytest.raises(ValueError, match="session_decision_identity"):
        # D4 keeps the original revocation clock of the lost close.
        _plan("decision_reconciled", lost).validate_completion(
            interrupted.model_copy(update={"revokedAt": LATEST})
        )
    with pytest.raises(ValidationError, match="session_decision_worker_instance"):
        DecisionJobState.model_validate(
            stopped.model_dump()
            | {"stopEvidence": _evidence(generation=1, workerInstanceSha256=None).model_dump()}
        )


# -- Journal registration ----------------------------------------------------------

AUTHORITY = AuthorityRef(kind="agent", id=str(uuid4()))
STREAM, SERVICE, PRODUCER_KEY = str(uuid4()), str(uuid4()), "producer-1"


def _intent(plan: SessionChangePlan, service: str = SERVICE) -> SessionChangeIntent:
    return SessionChangeIntent(
        transactionId=session_change_transaction_id(
            AUTHORITY, STREAM, 1, service, PRODUCER_KEY, plan.changeId
        ),
        bindingSha256=session_change_binding(plan),
        scopes=plan.scopes,
        entities=session_change_entities(plan),
        plan=plan,
    )


@dataclass
class _Chain:
    key: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)
    records: list[tuple[SignedRecord, AppendReceipt]] = field(default_factory=list)
    service: str = SERVICE

    @property
    def public(self) -> str:
        return base64.b64encode(self.key.public_key().public_bytes_raw()).decode("ascii")

    def append(self, data: Any, *, phase: str, authority: AuthorityRef = AUTHORITY) -> SignedRecord:
        previous = self.records[-1][0].recordHash if self.records else "0" * 64
        record = JournalRecord(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            sequence=len(self.records) + 1,
            previousHash=previous,
            keyId="record-1",
            transactionId=data.transactionId if phase == "intent" else self._last_transaction(),
            producerServiceId=self.service,
            producerKeyId=PRODUCER_KEY,
            phase=cast(Any, phase),
            scopes=cast(Any, data.plan.scopes),
            entities=session_change_entities(data.plan),
            bindingSha256=session_change_binding(data.plan),
            data=data,
        )
        signed = SignedRecord(
            record=record,
            signature=sign(self.key, RECORD_DOMAIN, record),
            recordHash=digest(RECORD_DOMAIN, record),
        )
        receipt = AppendReceipt(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            transactionId=cast(str, record.transactionId),
            phase=cast(Any, phase),
            sequence=record.sequence,
            recordHash=signed.recordHash,
            bindingSha256=record.bindingSha256,
            completionSha256=authority_completion_hash(data),
            keyId="record-1",
        )
        receipt = receipt.model_copy(
            update={"signature": sign(self.key, RECEIPT_DOMAIN, unsigned(receipt))}
        )
        self.records.append((signed, receipt))
        return signed

    def _last_transaction(self) -> str:
        return cast(str, self.records[-1][0].record.transactionId)

    def change(self, plan: SessionChangePlan, after: Any) -> SignedRecord:
        """Append one intent and its committed capsule; return the terminal."""
        intent = self.append(_intent(plan), phase="intent")
        return self.append(
            SessionChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after),
            phase="commit",
        )


def _decision_pair() -> tuple[SessionChangePlan, DecisionJobState]:
    running = _decision()
    return _plan("decision_prepared", None, subjectId=running.jobId), running


def test_journal_records_pin_session_owner_transaction_scope_and_entity() -> None:
    plan, after = _decision_pair()
    chain = _Chain()
    terminal = chain.change(plan, after)
    assert terminal.record.entities == [EntityRef(family="decision_jobs", id=after.jobId)]
    assert authority_completion_hash(terminal.record.data) is not None
    network = AuthorityRef(kind="network", id=AUTHORITY.id)
    with pytest.raises(ValidationError, match="journal_invalid_session_transaction"):
        _Chain().append(_intent(plan), phase="intent", authority=network)
    foreign = SessionChangeIntent.model_validate(
        _intent(plan).model_dump() | {"transactionId": str(uuid4())}
    )
    with pytest.raises(ValidationError, match="journal_invalid_session_transaction"):
        _Chain().append(foreign, phase="intent")
    with pytest.raises(ValidationError, match="journal_invalid_session_intent"):
        SessionChangeIntent.model_validate(_intent(plan).model_dump() | {"scopes": ["child"]})
    with pytest.raises(ValidationError, match="journal_invalid_session_intent"):
        SessionChangeIntent.model_validate(
            _intent(plan).model_dump()
            | {"entities": [EntityRef(family="worker_jobs", id=plan.subjectId).model_dump()]}
        )


def test_binding_and_transaction_identity_are_deterministic() -> None:
    plan, _ = _decision_pair()
    assert session_change_binding(SessionChangePlan.model_validate(plan.model_dump())) == (
        session_change_binding(plan)
    )
    first = session_change_transaction_id(
        AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId
    )
    assert first != session_change_transaction_id(
        AUTHORITY, STREAM, 2, SERVICE, PRODUCER_KEY, plan.changeId
    )
    changed, _ = _decision_pair()
    receipt = AppendReceipt(
        authorityRef=AUTHORITY,
        streamId=STREAM,
        epoch=1,
        transactionId=first,
        phase="intent",
        sequence=1,
        recordHash="f" * 64,
        bindingSha256=session_change_binding(plan),
        keyId="record-1",
    )
    TransactionState(state="pending", intentReceipt=receipt, terminalReceipt=None, sessionPlan=plan)
    with pytest.raises(ValidationError, match="journal_invalid_session_intent"):
        TransactionState(
            state="pending", intentReceipt=receipt, terminalReceipt=None, sessionPlan=changed
        )


def test_restore_pairs_session_intents_only_with_session_capsules() -> None:
    from mycelial.services.restore_journal import _terminal

    plan, after = _decision_pair()
    chain = _Chain()
    terminal = chain.change(plan, after)
    _terminal(chain.records[0][0], terminal)
    other_plan, _ = _decision_pair()
    other = _Chain().append(_intent(other_plan), phase="intent")
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _terminal(other, terminal)
    # An intent of another closed type never pairs with a session capsule, even
    # when every hash, scope, entity and producer field matches.
    intent = chain.records[0][0]
    foreign = SignedRecord.model_construct(
        record=intent.record.model_copy(update={"data": SimpleNamespace(kind="other")}),
        signature=intent.signature,
        recordHash=intent.recordHash,
    )
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _terminal(foreign, terminal)


def test_reader_accepts_agent_decision_job_records_and_refuses_network_streams() -> None:
    plan, after = _decision_pair()
    chain = _Chain()
    chain.change(plan, after)
    signed = [record for record, _ in chain.records]

    def check(authority: AuthorityRef) -> None:
        profile = SimpleNamespace(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            identity_epoch=1,
            minimumHeadSequence=0,
            minimumHeadHash="0" * 64,
            recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
        )
        request = SimpleNamespace(operation="records", afterSequence=0, limit=64)
        page = RecordPage.model_construct(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            afterSequence=0,
            previousHash="0" * 64,
            headSequence=len(signed),
            headHash=signed[-1].recordHash,
            records=signed,
        )
        _record_page(profile, request, page)  # type: ignore[arg-type]

    check(AUTHORITY)
    with pytest.raises(ServiceFault, match="journal_identity_mismatch"):
        check(AuthorityRef(kind="network", id=AUTHORITY.id))


def _custodian_replay(chain: _Chain) -> Any:
    from mycelial.services.recovery_journal_custodian import (
        JournalCustodian,
        _Anchor,
        _Ledger,
    )
    from mycelial.services.recovery_journal_ledger import StoredEntry

    custodian = object.__new__(JournalCustodian)
    registration = SimpleNamespace(
        authorityRef=AUTHORITY,
        streamId=STREAM,
        activeEpoch=1,
        recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
    )
    anchor = _Anchor(streamId=STREAM, epoch=1, headSequence=0, headHash="0" * 64)
    ledger = _Ledger(cast(Any, registration), anchor)
    for signed, receipt in chain.records:
        entry = StoredEntry(signed=signed, receipt=receipt)
        custodian._verify_entry(ledger, entry)
        custodian._remember(ledger, entry)
    return ledger


def _closed(running: DecisionJobState) -> DecisionJobState:
    return running.model_copy(
        update={
            "jobState": "stopped",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "occupied": False,
            "outcome": "valid",
            "stopEvidence": _evidence(generation=1),
        }
    )


def test_custodian_authenticates_the_root_and_parent_of_each_session_change() -> None:
    plan, running = _decision_pair()
    chain = _Chain()
    root = chain.change(plan, running)
    link = JobRootLink(origin="decision_prepared", state="published", recordHash=root.recordHash)
    close = _plan("decision_closed", running, root=link, parentHash=root.recordHash)
    chain.change(close, _closed(running))
    ledger = _custodian_replay(chain)
    # Session custody never grants coverage; only the plan's own scopes are recorded.
    assert ledger.scopes == {"session"}
    assert ledger.transactions.open() == []


@pytest.mark.parametrize(
    "forged", ["root", "parent", "foreign_job", "foreign_parent", "foreign_producer"]
)
def test_custodian_refuses_a_forged_or_foreign_chain_link(forged: str) -> None:
    plan, running = _decision_pair()
    chain = _Chain()
    root = chain.change(plan, running)
    other_plan, other = _decision_pair()
    other_root = chain.change(other_plan, other)
    link = JobRootLink(origin="decision_prepared", state="published", recordHash=root.recordHash)
    parent = root.recordHash
    if forged == "root":
        link = link.model_copy(update={"recordHash": "7" * 64})
    elif forged == "parent":
        parent = "7" * 64
    elif forged == "foreign_job":
        # A real committed root of a different decision job never roots this one.
        link = link.model_copy(update={"recordHash": other_root.recordHash})
        parent = other_root.recordHash
    elif forged == "foreign_parent":
        # The right root, but a parent record that belongs to another job.
        parent = other_root.recordHash
    else:
        chain.service = str(uuid4())
    close = _plan("decision_closed", running, root=link, parentHash=parent)
    chain.append(_intent(close, chain.service), phase="intent")
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian_replay(chain)


def test_custodian_requires_a_committed_stop_and_checkpoint_before_continuation() -> None:
    from mycelial.services.recovery_journal_custodian import JournalCustodian

    previous, attempt = _id(), _id()
    facts = _continuation(previous, attempt)
    after = _channel(
        attemptId=attempt,
        jobState="starting",
        executionObservation="unknown",
        capacity=_capacity(0, 1, 1),
    )
    plan = _plan("job_continued", None, subjectId=after.jobId, continuation=facts)
    chain = _Chain()
    chain.append(_intent(plan), phase="intent")
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian_replay(chain)

    # The committed stop must be of the previous job; its checkpoint must match.
    def terminal(data: Any, record_hash: str) -> Any:
        record = SimpleNamespace(
            producerServiceId=SERVICE, producerKeyId=PRODUCER_KEY, data=data, phase="commit"
        )
        signed = SimpleNamespace(recordHash=record_hash, record=record)
        return SimpleNamespace(signed=signed)

    stopped_previous = SessionChangeCapsule.model_construct(
        plan=None,
        after=_channel(
            jobId=previous,
            jobState="stopped",
            sessionState="revoked",
            revokedAt=LATER,
            stopEvidence=_evidence(),
        ),
    )
    creation = SessionChangeCapsule.model_construct(
        plan=None,
        after=CheckpointState(
            checkpointId=facts.checkpointId,
            jobId=previous,
            taskId=_id(),
            generation=1,
            stateSha256=facts.stateSha256,
            inputSha256=facts.inputSha256,
            ledgerSha256=facts.ledgerSha256,
            profileSha256=facts.profileSha256,
            actionReceiptRefsSha256=facts.actionReceiptRefsSha256,
            createdAt=NOW,
            deleteBy=END,
            chargedBytes=1,
        ),
    )
    records = {
        facts.previousStopRecordHash: terminal(stopped_previous, facts.previousStopRecordHash),
        facts.checkpointCreationRecordHash: terminal(creation, facts.checkpointCreationRecordHash),
    }
    ledger = SimpleNamespace(
        entries=SimpleNamespace(by_hash=records.get),
        transactions=SimpleNamespace(naming=lambda *_: []),
    )
    JournalCustodian._session_chain(cast(Any, ledger), plan, None, SERVICE, PRODUCER_KEY)
    wrong = SessionChangeCapsule.model_construct(
        plan=None,
        after=_channel(
            jobState="stopped", sessionState="revoked", revokedAt=LATER, stopEvidence=_evidence()
        ),
    )
    records[facts.previousStopRecordHash] = terminal(wrong, facts.previousStopRecordHash)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        JournalCustodian._session_chain(cast(Any, ledger), plan, None, SERVICE, PRODUCER_KEY)


# -- Capture: inactive, unavailable custody, gaps and bounds ---------------------------


@dataclass
class _Result:
    value: Any = 0

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return None


@dataclass
class _Connection:
    statements: list[tuple[str, dict[str, Any] | None]] = field(default_factory=list)
    savepoints: int = 0
    info: dict[str, Any] = field(default_factory=dict)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        self.statements.append((str(statement), parameters))
        return _Result(0)

    def begin_nested(self) -> contextlib.AbstractContextManager[None]:
        self.savepoints += 1
        return contextlib.nullcontext()


def _capture(profile: str | None, kind: str = "agent") -> SessionCapture:
    settings = SimpleNamespace(kind=kind, recovery_journal_profile=profile)
    return SessionCapture(cast(Any, SimpleNamespace(settings=settings)))


def test_capture_is_inactive_without_profile_enrollment_or_gap_and_for_networks() -> None:
    connection = _Connection()
    assert _capture(None).active(cast(Connection, connection)) is False
    assert "recovery_work_enrollment" in connection.statements[0][0]
    assert "recovery_session_gaps" in connection.statements[0][0]
    assert _capture("/missing.json", kind="network").active(cast(Connection, connection)) is False
    running = _channel()
    assert (
        _capture(None).prepare(
            cast(Connection, connection),
            "job_finished",
            UUID(running.jobId),
            uuid4(),
            running,
            root=_published(),
            parent_hash=HASH,
        )
        is None
    )


def test_unavailable_custody_refuses_ordinary_changes_and_gaps_mandatory_ones() -> None:
    connection = cast(Connection, _Connection())
    capture = _capture("/nonexistent/session-profile.json")
    running = _channel(cancellationState="requested")
    subject = UUID(running.jobId)
    with pytest.raises(ServiceFault):
        capture.prepare(
            connection,
            "job_finished",
            subject,
            uuid4(),
            running,
            root=_published(),
            parent_hash=HASH,
        )
    key = uuid4()
    uncaptured = JobRootLink(origin="worker_launch", state="uncaptured")
    prepared = capture.prepare(
        connection, "job_interrupted", subject, key, running, root=uncaptured
    )
    assert isinstance(prepared, PreparedSession)
    assert prepared.mandatory and prepared.receipt is None and prepared.key == key
    lost = running.model_copy(
        update={
            "jobState": "lost",
            "sessionState": "revoked",
            "revokedAt": LATER,
            "taskProgress": "recovering",
            "executionObservation": "unknown",
            "cancellationState": "unconfirmed",
        }
    )
    recorder = cast(_Connection, connection)
    recorder.statements.clear()
    capture.save(connection, prepared, lost)
    assert len(recorder.statements) == 1
    sql, parameters = recorder.statements[0]
    assert "recovery_session_gaps" in sql
    assert parameters == {"family": "worker_jobs", "subject": subject, "change": key}
    # A gap never hides a result that is not the prepared restriction: releasing
    # capacity or claiming stopping behind "mandatory" is refused before SQL.
    recorder.statements.clear()
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.save(connection, prepared, lost.model_copy(update={"capacity": _capacity(1, 1, 1)}))
    assert recorder.statements == []


def test_invalid_plans_are_refused_before_custody_or_sql() -> None:
    connection = _Connection()
    capture = _capture("/nonexistent/session-profile.json")
    running = _channel()
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        # An interruption that names a published root must name its parent.
        capture.prepare(
            cast(Connection, connection),
            "job_interrupted",
            UUID(running.jobId),
            uuid4(),
            running,
            root=_published("worker_launch"),
        )
    assert all("recovery_session_gaps" not in sql for sql, _ in connection.statements)


def test_history_scan_is_bounded_and_denies_rather_than_truncating() -> None:
    connection = cast(Connection, _Connection())
    capture = _capture("/nonexistent/session-profile.json")
    capture.require_history(connection, [])
    too_many: list[tuple[Any, UUID]] = [("worker_jobs", uuid4())] * (MAX_HISTORY_SUBJECTS + 1)
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        capture.require_history(connection, too_many)
    idle = _Connection()
    _capture(None).require_history(cast(Connection, idle), too_many)
    assert len(idle.statements) == 1


# -- Job chains --------------------------------------------------------------------


def _relay(plan: SessionChangePlan, after: Any, *, published: bool) -> Any:
    capsule = SimpleNamespace(plan=plan, after=after)
    intent = SimpleNamespace(recordHash="1" * 64)
    terminal = SimpleNamespace(recordHash=uuid4().hex * 2) if published else None
    return SimpleNamespace(capsule=capsule, intent=intent, terminal=terminal)


def _chain_capture(relays: list[Any], *, gap: bool = False) -> SessionCapture:
    capture = _capture("/nonexistent/session-profile.json")
    unpublished = any(relay.terminal is None for relay in relays)
    vars(capture).update(
        relays=lambda connection, family, subject: relays,
        pending=lambda connection, family, subject: gap or unpublished,
    )
    return capture


def test_chain_reports_the_root_and_head_only_when_every_link_is_published() -> None:
    plan, running = _decision_pair()
    job = UUID(running.jobId)
    root = _relay(plan, running, published=True)
    close = _relay(_plan("decision_closed", running), _closed(running), published=True)
    connection = cast(Connection, _Connection())
    chain = _chain_capture([root, close]).chain(connection, "decision_jobs", job)
    assert chain is not None and chain.published
    assert chain.root == JobRootLink(
        origin="decision_prepared", state="published", recordHash=root.terminal.recordHash
    )
    assert chain.link() == (chain.root, close.terminal.recordHash)
    assert chain.head_generation == 1
    for relays, gap in (
        ([root, _relay(close.capsule.plan, close.capsule.after, published=False)], False),
        ([root, close], True),
    ):
        pending = _chain_capture(relays, gap=gap).chain(connection, "decision_jobs", job)
        assert pending is not None and not pending.published
        assert pending.link() == (pending.root, None)
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            pending.require_published()
    unpublished_root = _chain_capture([_relay(plan, running, published=False)])
    chain = unpublished_root.chain(connection, "decision_jobs", job)
    assert chain is not None and chain.root.state == "pending"
    assert chain.root.recordHash == "1" * 64
    # A second root on one stable job is a conflict (decision 3).
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _chain_capture([root, root]).chain(connection, "decision_jobs", job)
    assert _chain_capture([close]).chain(connection, "decision_jobs", job) is None


def test_job_root_reports_uncaptured_legacy_jobs_and_refuses_two_roots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mycelial.services import recovery_worker_launch
    from mycelial.services.recovery_worker_launch import job_root

    # No job in this case is finished, so none has a marker (ticket 62).
    monkeypatch.setattr(recovery_worker_launch, "require_work_profile", lambda *_: False)

    @dataclass
    class _Rows:
        row: Any

        def mappings(self) -> Any:
            return self

        def one_or_none(self) -> Any:
            return self.row

    class _Launches:
        def __init__(self, row: Any) -> None:
            self.row = row

        def execute(self, statement: Any, parameters: Any = None) -> _Rows:
            return _Rows(self.row)

    job = uuid4()
    legacy = SimpleNamespace(
        session=SimpleNamespace(
            chain=lambda connection, family, subject: None,
            relays=lambda connection, family, subject: [],
        )
    )
    chain = job_root(cast(Any, legacy), cast(Any, _Launches(None)), job)
    assert chain.root == JobRootLink(origin="worker_launch", state="uncaptured")
    assert chain.link() == (chain.root, None)
    with pytest.raises(ServiceFault, match="^worker_launch_capture_required$"):
        chain.require_published()
    continued = JobChain(_published(), HASH, 2)
    both = SimpleNamespace(
        session=SimpleNamespace(chain=lambda connection, family, subject: continued)
    )
    with pytest.raises(ServiceFault, match="^worker_launch_evidence_conflict$"):
        job_root(cast(Any, both), cast(Any, _Launches({"task_id": uuid4()})), job)
    assert job_root(cast(Any, both), cast(Any, _Launches(None)), job) is continued


# -- Schema catalogue --------------------------------------------------------------


def test_schema_80_follows_79_and_classifies_only_the_new_relay_tables() -> None:
    from pathlib import Path

    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from mycelial.services import control_backup_v79, control_backup_v80, database
    from mycelial.services.control_exports import TABLE_SET_VERSION
    from mycelial.services.restore_records import SUPPORTED_CATALOGS

    config = Config()
    config.set_main_option("script_location", str(Path(database.__file__).with_name("migrations")))
    script = ScriptDirectory.from_config(config)
    # Later schemas (ticket 48's 0081) build on 80; it stays a single linear chain.
    assert script.get_heads() == [database.SCHEMA_REVISION]
    revision = script.get_revision("0080_session_changes")
    assert revision is not None and revision.down_revision == "0079_child_changes"
    assert TABLE_SET_VERSION.startswith("control-v")
    assert SUPPORTED_CATALOGS["0080_session_changes"] == "control-v80"
    added = set(control_backup_v80.SOURCE_COLUMNS) - set(control_backup_v79.SOURCE_COLUMNS)
    assert added == {"recovery_session_changes", "recovery_session_gaps"}
    assert control_backup_v80.TABLES == control_backup_v79.TABLES
    assert all(
        control_backup_v80.SOURCE_COLUMNS[name] == columns
        for name, columns in control_backup_v79.SOURCE_COLUMNS.items()
    )
