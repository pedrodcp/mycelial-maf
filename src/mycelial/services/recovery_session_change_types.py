"""Closed source facts for independently retained session transitions (ticket 47).

Every state in this module is deliberately narrow. It carries only UUIDs,
SHA-256 digests, integer generations, revisions and counters, closed literal
states and explicit UTC clocks. Session tokens and their verifiers (the
``session_sha256`` column), task input, checkpoint state bytes, worker output,
handler bodies, worker instance strings, credentials and free-text reasons
stay in their protected owners and are never accepted here: ``extra="forbid"``
and strict typing reject them during validation. A worker instance is
retained only as its SHA-256 digest.

Each operation maps to exactly one journal entity family, one state kind, one
mandatory rule and one fixed scope set. The mapping is frozen by the ticket 47
session matrix (W1-W5, K1, I1-I3, D1-D4). W6, I4-I6, K2-K5 and D5 are guards
over these records or extensions of ticket 31 plans and add no operation here.

Every non-root change names the root of its stable job chain (decision 3):
ticket 31's ``worker_launch_claimed`` for a first capability job, the K1
``job_continued`` record for a continued job, or D1 ``decision_prepared`` for
a decision job. Only an installed supervisor stop observation proves that a
worker stopped. Expiry, revocation and interruption never do, so the closed
transitions below never release capacity or a decision slot without one.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import UUID, uuid5

import rfc8785
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

SessionOperation = Literal[
    "job_continued",  # K1: checkpoint continuation creates the next stable job.
    "session_replaced",  # W1: channel replacement on a continued job.
    "checkpoint_saved",  # W2: checkpoint creation on a continued job.
    "job_finished",  # W3: finish of a continued job with stop evidence.
    "job_returned",  # W4: return of a continued job to its pending place.
    "job_stop_reconciled",  # W5: reconciled stop of an interrupted continued job.
    "job_interrupted",  # I1/I2/I3: mandatory interruption and session revocation.
    "decision_prepared",  # D1: DecisionStore.prepare inserts an occupied decision job.
    "decision_closed",  # D2: DecisionStore._close with installed stop evidence.
    "decision_lost",  # D3: DecisionStore._close without stop evidence (slot stays held).
    "decision_reconciled",  # D4: DecisionStore.reconcile closes with launcher evidence.
]
SessionFamily = Literal["worker_jobs", "worker_checkpoints", "decision_jobs"]
SessionKind = Literal["job_channel", "checkpoint", "decision_job"]
SessionScope = Literal["accounting", "child", "deletion", "session"]
MandatoryRule = Literal["always", "never"]
# Which job root a change must name: "self" changes are roots themselves.
RootRule = Literal["self", "continuation", "any_job", "decision"]

# Stable change keys may be UUIDv5 derivations for an irreversible exact retry.
SessionChangeId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
# Job, session, task and checkpoint identities are journal entity identities and
# therefore UUIDv4 only. Owners that need a deterministic identity for an exact
# retry derive it with ``derived_identity``.
SessionId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
SessionDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Counter = Annotated[int, Field(ge=0, le=2**53 - 1)]
_Generation = Annotated[int, Field(ge=1, le=2**53 - 1)]

# Canonical size bounds. The relay table check (24 KiB) exceeds the capsule bound
# with room for the JSON wrapper, so a valid capsule can always be stored.
MAX_PLAN_BYTES = 8192
MAX_CAPSULE_BYTES = 16384


def _utc_clock(value: str) -> str:
    """Accept only an explicit UTC ISO-8601 instant; never a local or naive clock."""
    if datetime.fromisoformat(value).utcoffset() != timedelta(0):
        raise ValueError("session_clock_requires_utc")
    return value


SessionClock = Annotated[str, Field(min_length=20, max_length=40), AfterValidator(_utc_clock)]


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def derived_identity(owner: str | UUID, label: str) -> UUID:
    """Derive a stable identity from an owning identity, re-shaped as a UUIDv4.

    Exact retries and restarts must reuse the same change key and the same new
    job/session IDs (for example K1's ``uuid5(checkpointId, "continuation")``
    or I2's ``uuid5(jobId, f"interrupt:{generation}:{sessionId}")``). Journal
    entity identities accept only version 4, so the UUIDv5 digest keeps its
    bits and is labelled version 4, as ``provider_decision_subject`` does.
    ``label`` is a fixed code-chosen string, never caller-supplied text.
    """
    derived = uuid5(UUID(str(owner)), label)
    return UUID(bytes=derived.bytes, version=4)


def continuation_change_key(checkpoint_id: str | UUID) -> UUID:
    """Return the frozen K1 change key of the one continuation of a checkpoint.

    The matrix fixes K1's key as ``uuid5(checkpointId, "continuation")``: one
    checkpoint can be consumed by at most one continuation, and an exact retry
    or restart reuses the same key. Change keys may be plain UUIDv5. Readers of
    a consumed checkpoint (the K4 removal publisher) find the K1 relay by it.
    """
    return uuid5(UUID(str(checkpoint_id)), "continuation")


class _SessionFacts(BaseModel):
    """Reject unknown fields, coercion and mutation after validation."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CapacityFacts(_SessionFacts):
    """Observed aggregate work capacity counters (ticket 44 C4 binds their accounting)."""

    pending: _Counter
    running: _Counter
    returnReserved: _Counter


class StopEvidenceFacts(_SessionFacts):
    """An installed supervisor or launcher stop observation of the exact job generation.

    It is the only fact that proves stopping. ``workerInstanceSha256`` binds the
    observed instance string without retaining it.
    """

    evidenceId: SessionId
    evidenceSha256: SessionDigest
    state: Literal["stopped", "never_started"]
    generation: _Generation
    observedAt: SessionClock
    workerInstanceSha256: SessionDigest | None = None


class JobRootLink(_SessionFacts):
    """Name the root of the stable job chain that a change extends (decision 3).

    ``published`` names the root's signed terminal record hash. ``pending``
    names its reserved intent record hash while the terminal is still missing,
    and ``uncaptured`` names a legacy job without any root (I3). Only a
    ``published`` root ever authorizes a dependent use; the other two exist so
    that mandatory interruption can still commit and keep the proof explicit.
    """

    origin: Literal["worker_launch", "job_continued", "decision_prepared"]
    state: Literal["published", "pending", "uncaptured"]
    recordHash: SessionDigest | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Require a known hash except for an uncaptured legacy job."""
        if (self.state == "uncaptured") != (self.recordHash is None):
            raise ValueError("session_root_hash")
        return self


class ContinuationFacts(_SessionFacts):
    """Bind K1 to the previous stopped job, its checkpoint and original bounds (decision 10)."""

    previousJobId: SessionId
    previousGeneration: _Generation
    previousStopRecordHash: SessionDigest
    checkpointId: SessionId
    checkpointCreationRecordHash: SessionDigest
    stateSha256: SessionDigest
    inputSha256: SessionDigest
    ledgerSha256: SessionDigest
    profileSha256: SessionDigest
    handlerSha256: SessionDigest
    actionReceiptRefsSha256: SessionDigest
    attemptId: SessionId
    previousCompleteBy: SessionClock
    completeBy: SessionClock
    beforeCapacity: CapacityFacts

    @model_validator(mode="after")
    def bounded(self) -> Self:
        """Refuse a continuation that extends the previous job's original deadline."""
        if _instant(self.completeBy) > _instant(self.previousCompleteBy):
            raise ValueError("session_continuation_deadline_extended")
        return self


class JobChannelState(_SessionFacts):
    """A capability job, its channel generation and the task facts it changes.

    ``sessionRecordSha256`` is the digest of the safe ``JobSessionRecord``
    JSON. The channel token verifier (``worker_jobs.session_sha256``) is a
    credential digest and never enters this state.
    """

    kind: Literal["job_channel"] = "job_channel"
    jobId: SessionId
    taskId: SessionId
    attemptId: SessionId
    resultId: SessionId
    sessionId: SessionId
    generation: _Generation
    holderId: SessionId
    coordinatorGeneration: _Generation
    jobState: Literal["starting", "running", "stopped", "lost"]
    sessionState: Literal["active", "revoked"]
    jobSha256: SessionDigest
    sessionRecordSha256: SessionDigest
    taskRevision: _Counter
    taskSha256: SessionDigest
    taskLifecycle: Literal["open", "completed", "failed", "cancelled", "expired"]
    # A task view carries ``progress`` only while its lifecycle is ``open``; a
    # job may still hold an active channel after its task expired or closed.
    taskProgress: Literal["waiting", "ready", "running", "recovering"] | None = None
    executionObservation: Literal[
        "not_started", "running", "completed", "failed", "stopped", "unknown"
    ]
    cancellationState: Literal["none", "requested", "confirmed", "unconfirmed"]
    jobCreatedAt: SessionClock
    sessionIssuedAt: SessionClock
    expiresAt: SessionClock
    revokedAt: SessionClock | None = None
    capacity: CapacityFacts
    stopEvidence: StopEvidenceFacts | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Keep closed job/channel states paired with the facts they require."""
        if not (
            _instant(self.jobCreatedAt) <= _instant(self.sessionIssuedAt) < _instant(self.expiresAt)
        ):
            raise ValueError("session_channel_clock_order")
        if (self.taskLifecycle == "open") != (self.taskProgress is not None):
            raise ValueError("session_channel_task_progress")
        if (self.sessionState == "revoked") != (self.revokedAt is not None):
            raise ValueError("session_channel_revocation")
        if self.revokedAt is not None and _instant(self.revokedAt) < _instant(self.sessionIssuedAt):
            raise ValueError("session_channel_revocation_clock")
        if self.jobState in {"stopped", "lost"} and self.sessionState != "revoked":
            raise ValueError("session_channel_closed_active")
        if (self.jobState == "stopped") != (self.stopEvidence is not None):
            # Only an installed stop observation makes a job ``stopped``.
            raise ValueError("session_channel_stop_evidence")
        if self.stopEvidence is not None and self.stopEvidence.generation != self.generation:
            raise ValueError("session_channel_stop_generation")
        return self


CHECKPOINT_CONTROL_BYTES = 8192


class CheckpointState(_SessionFacts):
    """Checkpoint metadata on a continued job; custody holds no state bytes.

    ``chargedBytes`` is the checkpoint's own storage charge (decision 29):
    ``CHECKPOINT_CONTROL_BYTES`` plus the state bytes. ``providerAgentId`` and
    ``stateBytes`` (decision 40) are the facts a later state-removal record
    joins exactly: the signing agent and the byte count the payload removal
    reclaims. They are optional and omitted when unset, so a state without
    them keeps its canonical bytes; such a checkpoint's removal can never be
    joined and stays pending (fail closed). They are set together, and the
    byte count must agree with the charge. ``stateBytes`` is a count only,
    never the state itself.

    ``handlerSha256`` (decision 53) is the digest of the handler registration
    the checkpoint was saved under, the same digest a ticket 31 creation
    binds. K1 requires it and refuses a continuation under a changed
    registration; a W2 state without it can never be continued (fail closed).
    It is optional and omitted when unset, like the removal facts.
    """

    kind: Literal["checkpoint"] = "checkpoint"
    providerAgentId: SessionId | None = Field(default=None, exclude_if=lambda value: value is None)
    stateBytes: Annotated[int, Field(ge=1, le=2**53 - 1)] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    handlerSha256: SessionDigest | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    checkpointId: SessionId
    jobId: SessionId
    taskId: SessionId
    generation: _Generation
    stateSha256: SessionDigest
    inputSha256: SessionDigest
    ledgerSha256: SessionDigest
    profileSha256: SessionDigest
    actionReceiptRefsSha256: SessionDigest
    createdAt: SessionClock
    deleteBy: SessionClock
    chargedBytes: _Counter
    consumed: bool = False

    @model_validator(mode="after")
    def bounded(self) -> Self:
        """Keep the retained bound after creation and the removal facts consistent."""
        if _instant(self.deleteBy) <= _instant(self.createdAt):
            raise ValueError("session_checkpoint_bound")
        if (self.providerAgentId is None) != (self.stateBytes is None):
            raise ValueError("session_checkpoint_removal_facts")
        if (
            self.stateBytes is not None
            and self.chargedBytes != CHECKPOINT_CONTROL_BYTES + self.stateBytes
        ):
            raise ValueError("session_checkpoint_charge")
        return self


DecisionRole = Literal[
    "policy_check", "planning_condition", "goal_check", "result_validator", "ranker"
]


class DecisionJobState(_SessionFacts):
    """A DecisionStore job, its single channel and its local slot occupancy."""

    kind: Literal["decision_job"] = "decision_job"
    jobId: SessionId
    role: DecisionRole
    holderId: SessionId
    sessionId: SessionId
    generation: Literal[1] = 1
    quotaOwnerId: SessionChangeId
    handlerSha256: SessionDigest
    contextSha256: SessionDigest
    jobState: Literal["running", "stopped", "lost"]
    sessionState: Literal["active", "revoked"]
    occupied: bool
    outcome: Literal["running", "valid", "deny", "unverified", "error", "interrupted"]
    jobSha256: SessionDigest
    sessionRecordSha256: SessionDigest
    createdAt: SessionClock
    expiresAt: SessionClock
    revokedAt: SessionClock | None = None
    stopEvidence: StopEvidenceFacts | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Free a slot only after installed stop evidence and keep states paired."""
        if not _instant(self.createdAt) < _instant(self.expiresAt):
            raise ValueError("session_decision_clock_order")
        if (self.sessionState == "revoked") != (self.revokedAt is not None):
            raise ValueError("session_decision_revocation")
        if (self.jobState == "running") != (self.sessionState == "active"):
            raise ValueError("session_decision_channel")
        if (self.jobState == "stopped") != (self.stopEvidence is not None):
            raise ValueError("session_decision_stop_evidence")
        if not self.occupied and self.jobState != "stopped":
            raise ValueError("session_decision_slot_released")
        if self.stopEvidence is not None and self.stopEvidence.workerInstanceSha256 is None:
            raise ValueError("session_decision_worker_instance")
        if (self.outcome == "running") != (self.jobState == "running"):
            raise ValueError("session_decision_outcome")
        return self


SessionState = Annotated[
    JobChannelState | CheckpointState | DecisionJobState, Field(discriminator="kind")
]

# Frozen operation catalogue:
# (family, kind, mandatory rule, requires a before state, scopes, root rule).
SESSION_OPERATIONS: dict[
    SessionOperation,
    tuple[SessionFamily, SessionKind, MandatoryRule, bool, tuple[SessionScope, ...], RootRule],
] = {
    "job_continued": (
        "worker_jobs",
        "job_channel",
        "never",
        False,
        ("accounting", "session"),
        "self",
    ),
    "session_replaced": (
        "worker_jobs",
        "job_channel",
        "never",
        True,
        ("session",),
        "continuation",
    ),
    "checkpoint_saved": (
        "worker_checkpoints",
        "checkpoint",
        "never",
        False,
        ("accounting", "deletion", "session"),
        "continuation",
    ),
    "job_finished": (
        "worker_jobs",
        "job_channel",
        "never",
        True,
        ("accounting", "child", "session"),
        "continuation",
    ),
    "job_returned": (
        "worker_jobs",
        "job_channel",
        "never",
        True,
        ("accounting", "child", "session"),
        "continuation",
    ),
    "job_stop_reconciled": (
        "worker_jobs",
        "job_channel",
        "never",
        True,
        ("accounting", "child", "session"),
        "continuation",
    ),
    "job_interrupted": (
        "worker_jobs",
        "job_channel",
        "always",
        True,
        ("child", "session"),
        "any_job",
    ),
    "decision_prepared": (
        "decision_jobs",
        "decision_job",
        "never",
        False,
        ("session",),
        "self",
    ),
    "decision_closed": (
        "decision_jobs",
        "decision_job",
        "never",
        True,
        ("session",),
        "decision",
    ),
    "decision_lost": (
        "decision_jobs",
        "decision_job",
        "always",
        True,
        ("session",),
        "decision",
    ),
    "decision_reconciled": (
        "decision_jobs",
        "decision_job",
        "never",
        True,
        ("session",),
        "decision",
    ),
}


def mandatory_rule(operation: SessionOperation) -> MandatoryRule:
    """Return whether an operation is always or never a mandatory restriction."""
    return SESSION_OPERATIONS[operation][2]


def _canonical_size(model: BaseModel) -> int:
    return len(rfc8785.dumps(model.model_dump(mode="json", exclude_none=True)))


def session_subject(state: SessionState) -> str:
    """Name the single owning row that a state describes."""
    if isinstance(state, CheckpointState):
        return state.checkpointId
    return state.jobId


class SessionChangePlan(BaseModel):
    """Bind a session source operation to its identity, job root and pre-mutation state.

    ``mandatory`` is part of the signed plan so a reader can tell that the
    change was a restriction (interruption or a lost decision close) that
    committed even if custody was unavailable. ``root`` and ``parentHash``
    link the change to its job chain; the custodian authenticates both.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    operation: SessionOperation
    changeId: SessionChangeId
    subjectId: SessionId
    mandatory: bool
    root: JobRootLink | None = Field(default=None, exclude_if=lambda value: value is None)
    parentHash: SessionDigest | None = Field(default=None, exclude_if=lambda value: value is None)
    continuation: ContinuationFacts | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    before: SessionState | None
    proposal: SessionState | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def family(self) -> SessionFamily:
        """Return the single journal family granted to this operation."""
        return SESSION_OPERATIONS[self.operation][0]

    @property
    def kind(self) -> SessionKind:
        """Return the closed state kind recorded for this operation."""
        return SESSION_OPERATIONS[self.operation][1]

    @property
    def scopes(self) -> list[SessionScope]:
        """Return the fixed, canonically sorted scope set of this operation."""
        return list(SESSION_OPERATIONS[self.operation][4])

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject foreign snapshots, missing chain links and wrong mandatory flags."""
        _, kind, rule, requires_before, _, root_rule = SESSION_OPERATIONS[self.operation]
        if (rule == "always") != self.mandatory:
            raise ValueError("session_mandatory_flag")
        if (self.before is None) == requires_before:
            raise ValueError("session_before_required")
        if self.before is not None:
            if self.before.kind != kind:
                raise ValueError("session_before_type")
            if session_subject(self.before) != self.subjectId:
                raise ValueError("session_subject_mismatch")
        self._validate_root(root_rule)
        if (self.operation == "job_continued") != (self.continuation is not None):
            raise ValueError("session_continuation_facts")
        if _canonical_size(self) > MAX_PLAN_BYTES:
            raise ValueError("session_plan_too_large")
        if self.proposal is not None:
            self.validate_completion(self.proposal)
        return self

    def _validate_root(self, root_rule: RootRule) -> None:
        """Require the job root and parent link that each operation's row names."""
        root = self.root
        if root_rule == "self":
            if root is not None or self.parentHash is not None:
                raise ValueError("session_root_unexpected")
            return
        if root is None:
            raise ValueError("session_root_required")
        allowed = {
            "continuation": {"job_continued"},
            "any_job": {"worker_launch", "job_continued"},
            "decision": {"decision_prepared"},
        }[root_rule]
        if root.origin not in allowed:
            raise ValueError("session_root_origin")
        if root.state != "published":
            # Only a mandatory restriction may extend an unpublished or
            # uncaptured root (I3). It never authorizes a dependent use.
            if not self.mandatory or self.parentHash is not None:
                raise ValueError("session_root_unpublished")
        elif self.parentHash is None:
            raise ValueError("session_parent_required")

    def validate_completion(self, after: SessionState) -> None:
        """Keep the recorded result in the same closed family and monotone history."""
        if after.kind != self.kind:
            raise ValueError("session_after_type")
        if session_subject(after) != self.subjectId:
            raise ValueError("session_subject_mismatch")
        if self.proposal is not None and after != self.proposal:
            raise ValueError("session_proposal_mismatch")
        before = self.before
        if isinstance(after, JobChannelState):
            if before is None:
                _validate_continued(self.continuation, after)
            elif isinstance(before, JobChannelState):
                _validate_channel(self.operation, before, after)
            else:
                raise ValueError("session_before_type")
        elif isinstance(after, CheckpointState):
            _validate_checkpoint(self.operation, before, after)
        elif before is None or isinstance(before, DecisionJobState):
            _validate_decision(self.operation, before, after)
        else:
            raise ValueError("session_before_type")


_CHANNEL_IDENTITY = (
    "jobId",
    "taskId",
    "attemptId",
    "resultId",
    "holderId",
    "coordinatorGeneration",
    "jobCreatedAt",
    "expiresAt",
)


def _release(before: CapacityFacts, after: CapacityFacts, *, returned: int) -> bool:
    """Release exactly one running and return hold; ``returned`` pending places come back."""
    return (
        after.running == before.running - 1
        and after.returnReserved == before.returnReserved - 1
        and after.pending == before.pending + returned
    )


def _validate_continued(continuation: ContinuationFacts | None, after: JobChannelState) -> None:
    """K1 starts the next generation of the original attempt within the original bound."""
    if continuation is None:
        raise ValueError("session_continuation_facts")
    before = continuation.beforeCapacity
    if (
        after.jobState != "starting"
        or after.sessionState != "active"
        or after.attemptId != continuation.attemptId
        or after.jobId == continuation.previousJobId
        or after.generation != continuation.previousGeneration + 1
        or after.expiresAt != continuation.completeBy
        or after.taskLifecycle != "open"
        or after.taskProgress != "running"
        or after.executionObservation != "unknown"
        or after.capacity.pending != before.pending - 1
        or after.capacity.running != before.running + 1
        or after.capacity.returnReserved != before.returnReserved + 1
    ):
        raise ValueError("session_continuation")


def _validate_channel(
    operation: SessionOperation, before: JobChannelState, after: JobChannelState
) -> None:
    """Refuse a job-channel transition outside its operation's closed rule.

    The job identity, holder and original clocks never change; generation,
    task revision, revocation clock and stop evidence never regress. W1 issues
    exactly the next generation without moving capacity, an interruption
    revokes the same channel and keeps every hold, and only a stop with
    evidence releases exactly one running and one return hold.
    """
    if any(getattr(before, name) != getattr(after, name) for name in _CHANNEL_IDENTITY):
        raise ValueError("session_channel_identity")
    if (
        after.generation < before.generation
        or after.taskRevision < before.taskRevision
        or (before.revokedAt is not None and after.revokedAt != before.revokedAt)
        or (before.stopEvidence is not None and after.stopEvidence != before.stopEvidence)
    ):
        # Revocation and stop observations keep their original clocks and IDs.
        raise ValueError("session_channel_regression")
    same_channel = (after.sessionId, after.generation, after.sessionIssuedAt) == (
        before.sessionId,
        before.generation,
        before.sessionIssuedAt,
    )
    if operation == "session_replaced":
        if (
            before.sessionState != "active"
            or before.jobState not in {"starting", "running"}
            or after.sessionState != "active"
            or after.jobState != before.jobState
            or after.generation != before.generation + 1
            or after.sessionId == before.sessionId
            or _instant(after.sessionIssuedAt) < _instant(before.sessionIssuedAt)
            or after.capacity != before.capacity
        ):
            raise ValueError("session_replacement")
    elif operation == "job_interrupted":
        # Interruption revokes the channel and keeps every hold: it never
        # proves stopping or releases capacity (decision 6).
        expected_cancellation = (
            "unconfirmed" if before.cancellationState == "requested" else before.cancellationState
        )
        expected_progress = "recovering" if after.taskLifecycle == "open" else before.taskProgress
        if (
            before.sessionState != "active"
            or before.jobState not in {"starting", "running"}
            or not same_channel
            or after.jobState != "lost"
            or after.sessionState != "revoked"
            or after.taskLifecycle != before.taskLifecycle
            or after.taskProgress != expected_progress
            or after.executionObservation != "unknown"
            or after.cancellationState != expected_cancellation
            or after.capacity != before.capacity
        ):
            raise ValueError("session_interruption")
    elif operation in {"job_finished", "job_returned"}:
        if (
            before.sessionState != "active"
            or before.jobState not in {"starting", "running"}
            or not same_channel
            or after.jobState != "stopped"
            or not _release(
                before.capacity, after.capacity, returned=int(operation == "job_returned")
            )
            or (operation == "job_returned" and after.taskLifecycle != "open")
        ):
            raise ValueError("session_stop")
    elif operation == "job_stop_reconciled":
        returned = after.capacity.pending - before.capacity.pending
        if (
            before.jobState != "lost"
            or before.sessionState != "revoked"
            or not same_channel
            or after.jobState != "stopped"
            or returned not in {0, 1}
            or not _release(before.capacity, after.capacity, returned=returned)
        ):
            raise ValueError("session_reconciliation")
    else:
        raise ValueError("session_channel_operation")


def _validate_checkpoint(
    operation: SessionOperation, before: SessionState | None, after: CheckpointState
) -> None:
    """Accept only a W2 creation of an unconsumed checkpoint, with no before state."""
    if operation != "checkpoint_saved" or before is not None or after.consumed:
        raise ValueError("session_checkpoint")


def _validate_decision(
    operation: SessionOperation, before: DecisionJobState | None, after: DecisionJobState
) -> None:
    """Refuse a decision-job transition outside its operation's closed rule.

    D1 starts an occupied running job. Later changes keep the job identity,
    context and clocks. D2 frees the slot only with stop evidence, D3 keeps it
    occupied, and D4 frees it only as an ``interrupted`` reconciled close.
    """
    if before is None:
        if (
            operation != "decision_prepared"
            or after.jobState != "running"
            or not after.occupied
            or after.stopEvidence is not None
        ):
            raise ValueError("session_decision_prepare")
        return
    identity = ("jobId", "role", "holderId", "sessionId", "quotaOwnerId", "handlerSha256")
    if (
        any(getattr(before, name) != getattr(after, name) for name in identity)
        or (before.contextSha256, before.createdAt, before.expiresAt)
        != (after.contextSha256, after.createdAt, after.expiresAt)
        or (before.revokedAt is not None and after.revokedAt != before.revokedAt)
        or not before.occupied
    ):
        raise ValueError("session_decision_identity")
    if operation == "decision_closed":
        if (
            before.jobState != "running"
            or after.jobState != "stopped"
            or after.occupied
            or after.outcome == "interrupted"
        ):
            raise ValueError("session_decision_close")
    elif operation == "decision_lost":
        # The slot stays occupied: there is no proof that the process stopped.
        if before.jobState != "running" or after.jobState != "lost" or not after.occupied:
            raise ValueError("session_decision_lost")
    elif operation == "decision_reconciled":
        if after.jobState != "stopped" or after.occupied or after.outcome != "interrupted":
            raise ValueError("session_decision_reconcile")
    else:
        raise ValueError("session_decision_operation")
