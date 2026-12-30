"""Read current independent custody evidence for denial-only restore overlays.

A mechanically complete signed prefix is not source capture coverage. This reader
does not grant execution, repair source state, or infer a baseline from a suffix.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

from mycelial.services.recovery_allocation_limit_history import (
    latest_limit_state,
    require_no_pending_limits,
    validate_limit_parent,
)
from mycelial.services.recovery_allocation_limit_types import (
    AllocationLimitsState,
    require_inherited_limits,
)
from mycelial.services.recovery_journal import (
    CAPSULE_TYPES,
    MAX_HISTORY_BYTES,
    MAX_HISTORY_RECORDS,
    MAX_SAFE,
    RECORD_DOMAIN,
    AccountingChangeCapsule,
    AccountingChangeIntent,
    ActionChangeCapsule,
    ActionChangeIntent,
    AllocationClaimClosedCapsule,
    AllocationClaimCloseIntent,
    AllocationClaimedCapsule,
    AllocationClaimIntent,
    AllocationIssuedCapsule,
    AllocationObservationIntent,
    AllocationObservedCapsule,
    AllocationPlanIntent,
    AllocationTaskIntent,
    AllocationTaskReconciledCapsule,
    ApprovedTaskAcceptancePlan,
    AuthorityRef,
    CapturedTaskInputParent,
    ChildChangeCapsule,
    ChildChangeIntent,
    ClientProfile,
    CollectionPlanIntent,
    CustodyData,
    DeletionRemovalCapsule,
    DeliveryChangeCapsule,
    DeliveryChangeIntent,
    DerivedCollectionPlanIntent,
    EpochSealData,
    FileCollectionCompletionCapsule,
    FileCollectionPlanIntent,
    FileStagingCompletionCapsule,
    FileStagingIntent,
    FirstRetentionBoundCapsule,
    FirstRetentionBoundIntent,
    IntentRequest,
    JournalCheckpoint,
    JournalClient,
    JournalRecord,
    OriginalRetentionFloorCapsule,
    OriginalRetentionFloorIntent,
    ReceivedCollectionCompletionCapsule,
    ReceivedCollectionIntent,
    RecordLocalRemovedCapsule,
    RecordRemovalIntent,
    RecoverableAllocationIssuePlan,
    RemovedRecordPart,
    RetentionRecordRef,
    SessionChangeCapsule,
    SessionChangeIntent,
    SignedRecord,
    TaskAcceptanceIntent,
    TaskAcceptedCapsules,
    TaskDerivationPlanIntent,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointIntent,
    WorkerCheckpointPlan,
    WorkerCheckpointQuarantinedCapsule,
    WorkerCheckpointStateRemovedCapsule,
    WorkerLaunchClaimedCapsule,
    WorkerLaunchIntent,
    WorkerReconcileStopIntent,
    WorkerReturnIntent,
    WorkerSessionReplacedCapsule,
    WorkerSessionReplacementIntent,
    WorkerSessionReplacementPlan,
    WorkerStopIntent,
    WorkerStopIntents,
    WorkerStoppedCapsules,
    WorkerStopPlan,
    aborted_transactions,
    allocation_capsule,
    allocation_claim_transaction_id,
    allocation_close_transaction_id,
    allocation_observation_transaction_id,
    allocation_transaction_id,
    canonical,
    checkpoint_creation_id,
    collection_capsule,
    collection_transaction_id,
    covered_by,
    derived_collection_capsule,
    derived_collection_transaction_id,
    digest,
    file_collection_transaction_id,
    file_staging_transaction_id,
    first_retention_transaction_id,
    protected_json,
    received_collection_transaction_id,
    task_derivation_capsule,
    task_derivation_transaction_id,
    validate_allocation_claim_issue,
    validate_allocation_close_issue,
    validate_allocation_observation_records,
    validate_allocation_parent,
    validate_allocation_task_parent,
    validate_captured_task_parent,
    validate_derived_parent_record,
    validate_epoch_step,
    validate_file_completion,
    validate_file_staging_parent,
    validate_received_completion,
    validate_received_parent_record,
    validate_record_removal_parent,
    validate_transitive_ancestry,
    validate_worker_checkpoint_parent,
    validate_worker_session_parent,
    validate_worker_stop_parent,
    verify,
    worker_checkpoint_quarantine_transaction_id,
    worker_checkpoint_removal_transaction_id,
)
from mycelial.services.recovery_journal_ledger import StoredEntry, Transactions
from mycelial.services.settings import ServiceFault

ZERO_HASH = "0" * 64
# A reader verifies about 450 records in one second. This leaves room for a slow computer.
MAX_SECONDS = 1800


@dataclass(frozen=True)
class VerifiedRestoreEvidence:
    """Expose one fully joined challenged prefix, without source-completeness claims."""

    profile_sha256: str
    checkpoint: JournalCheckpoint
    records: tuple[SignedRecord, ...]


def _profile(path: Path) -> tuple[ClientProfile, tuple[int, ...]]:
    """Detect protected-profile replacement during one evidence acquisition."""
    before = path.lstat()
    profile = ClientProfile.model_validate(protected_json(path, 65536))
    after = path.lstat()

    def identity(value: os.stat_result) -> tuple[int, ...]:
        return (
            value.st_dev,
            value.st_ino,
            value.st_size,
            value.st_mtime_ns,
            value.st_ctime_ns,
        )

    if identity(before) != identity(after):
        raise ServiceFault("restore_journal_unavailable")
    return profile, identity(after)


def _terminal(intent: SignedRecord, terminal: SignedRecord) -> None:
    """Join producer identity and every pinned transition field to its first intent."""
    prior, record = intent.record, terminal.record
    capsule = record.data
    if not isinstance(capsule, CAPSULE_TYPES) or (
        capsule.intentHash != intent.recordHash
        or capsule.transition_binding() != prior.bindingSha256
        or record.bindingSha256 != prior.bindingSha256
        or record.scopes != prior.scopes
        or record.entities != prior.entities
        or record.producerServiceId != prior.producerServiceId
        or record.producerKeyId != prior.producerKeyId
    ):
        raise ServiceFault("restore_journal_unavailable")
    planned = prior.data
    if isinstance(planned, AccountingChangeIntent) != isinstance(capsule, AccountingChangeCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, ActionChangeIntent):
        if not isinstance(capsule, ActionChangeCapsule) or capsule.plan != planned.plan:
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, ActionChangeCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, ChildChangeIntent) != isinstance(capsule, ChildChangeCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, SessionChangeIntent) != isinstance(capsule, SessionChangeCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, DeliveryChangeIntent) != isinstance(capsule, DeliveryChangeCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, FileStagingIntent):
        if not isinstance(capsule, FileStagingCompletionCapsule) or (
            capsule.stagingPlan != planned.stagingPlan
        ):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, FileStagingCompletionCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, WorkerCheckpointIntent):
        if (
            not isinstance(capsule, WorkerCheckpointCreatedCapsule)
            or capsule.plan() != planned.checkpoint
        ):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, WorkerCheckpointCreatedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, WorkerStopIntents):
        if not isinstance(capsule, WorkerStoppedCapsules) or capsule.plan() != planned.stopping:
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, WorkerStoppedCapsules):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, WorkerSessionReplacementIntent):
        if (
            not isinstance(capsule, WorkerSessionReplacedCapsule)
            or capsule.plan() != planned.replacement
        ):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, WorkerSessionReplacedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, WorkerLaunchIntent):
        if not isinstance(capsule, WorkerLaunchClaimedCapsule) or capsule.plan() != planned.launch:
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, WorkerLaunchClaimedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, TaskAcceptanceIntent):
        if not isinstance(capsule, TaskAcceptedCapsules) or capsule.plan() != planned.acceptance:
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, TaskAcceptedCapsules):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, AllocationTaskIntent):
        if capsule != planned.reconciliation.model_copy(update={"intentHash": intent.recordHash}):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, AllocationTaskReconciledCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, CollectionPlanIntent) and capsule != collection_capsule(
        planned.inputs, planned.collectionPlan, intent.recordHash
    ):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, FirstRetentionBoundIntent):
        if not isinstance(capsule, FirstRetentionBoundCapsule) or (
            capsule.boundPlan != planned.boundPlan
        ):
            raise ServiceFault("restore_journal_unavailable", 409)
    elif isinstance(capsule, FirstRetentionBoundCapsule):
        raise ServiceFault("restore_journal_unavailable", 409)
    if isinstance(planned, RecordRemovalIntent):
        if (
            not isinstance(capsule, RecordLocalRemovedCapsule)
            or capsule.removalPlan != planned.removalPlan
        ):
            raise ServiceFault("restore_journal_unavailable", 409)
    elif isinstance(capsule, RecordLocalRemovedCapsule):
        raise ServiceFault("restore_journal_unavailable", 409)
    if isinstance(planned, ReceivedCollectionIntent):
        if not isinstance(capsule, ReceivedCollectionCompletionCapsule) or (
            capsule.collectionPlan != planned.collectionPlan
        ):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, ReceivedCollectionCompletionCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, DerivedCollectionPlanIntent) and capsule != derived_collection_capsule(
        planned.inputs, planned.collectionPlan, intent.recordHash
    ):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, TaskDerivationPlanIntent) and capsule != task_derivation_capsule(
        planned.inputs, planned.collectionPlan, intent.recordHash
    ):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, AllocationPlanIntent) and capsule != allocation_capsule(
        planned.inputs, planned.allocationPlan, intent.recordHash
    ):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, OriginalRetentionFloorIntent):
        if capsule != planned.floor.model_copy(update={"intentHash": intent.recordHash}):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, OriginalRetentionFloorCapsule):
        # A generic deletion intent never proves the complete policy-floor plan.
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, AllocationClaimCloseIntent):
        if capsule != planned.closure.model_copy(update={"intentHash": intent.recordHash}):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, AllocationClaimClosedCapsule):
        raise ServiceFault("restore_journal_unavailable")

    if isinstance(planned, AllocationClaimIntent):
        if capsule != planned.claim.model_copy(update={"intentHash": intent.recordHash}):
            raise ServiceFault("restore_journal_unavailable")
    elif isinstance(capsule, AllocationClaimedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, FileCollectionPlanIntent):
        if not isinstance(capsule, FileCollectionCompletionCapsule):
            raise ServiceFault("restore_journal_unavailable")
        validate_file_completion(planned.inputs, planned.collectionPlan, capsule, intent.recordHash)
    elif isinstance(capsule, FileCollectionCompletionCapsule):
        raise ServiceFault("restore_journal_unavailable")
    if isinstance(planned, AllocationObservationIntent):
        if capsule != planned.observation.model_copy(update={"intentHash": intent.recordHash}):
            raise ServiceFault("restore_journal_unavailable")
    elif capsule.kind == "allocation_observed":
        raise ServiceFault("restore_journal_unavailable")


def _checkpoint_parent(
    record: JournalRecord,
    plan: WorkerCheckpointPlan,
    history: Transactions,
    before_sequence: int,
) -> None:
    """Join a checkpoint to the original launch/latest channel at its reservation."""
    initials = [
        r
        for r in history.terminals_naming(plan.jobId)
        if r.record.sequence < before_sequence
        and isinstance(r.record.data, WorkerLaunchClaimedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    previous = [
        r
        for r in history.terminals_naming(plan.jobId)
        if r.record.sequence < before_sequence
        and isinstance(r.record.data, WorkerSessionReplacedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    if len(initials) != 1:
        raise ServiceFault("restore_journal_unavailable")
    initial = initials[0]
    head = max(previous, key=lambda item: item.record.sequence) if previous else initial
    if (initial.record.producerServiceId, initial.record.producerKeyId) != (
        record.producerServiceId,
        record.producerKeyId,
    ) or not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    prior = head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
    try:
        validate_worker_checkpoint_parent(
            plan, initial.record.data, prior, initial.recordHash, head.recordHash
        )
    except ValueError:
        raise ServiceFault("restore_journal_unavailable") from None


def _checkpoint_removal_parent(
    authority: AuthorityRef,
    intent: SignedRecord,
    record: JournalRecord,
    creations: dict[str, list[SignedRecord]],
    consumptions: dict[str, list[SignedRecord]],
) -> None:
    """Join a state-removal observation to its one earlier committed creation.

    The removal comes from the generic deletion intent, never a typed plan, and must
    name the exact creation record, producer and original state facts. A removal is
    deletion evidence only; it never recreates or reauthorizes the checkpoint.
    Ticket 47 K4: it names the earlier committed K1 continuation that consumed
    the checkpoint exactly when one exists, and no continuation otherwise.
    Decision 40: the one creation is ticket 31's ``worker_checkpoint_created``
    or a continued job's W2 ``checkpoint_saved`` session change, joined with
    the same exactness (``matches_saved``) and signed for the removal's agent.
    """
    removal = record.data
    if (
        not isinstance(removal, WorkerCheckpointStateRemovedCapsule)
        or type(intent.record.data) is not IntentRequest
        or record.transactionId
        != worker_checkpoint_removal_transaction_id(authority, removal.checkpointId)
    ):
        raise ServiceFault("restore_journal_unavailable")
    matching = creations.get(removal.checkpointId, [])
    if len(matching) != 1:
        raise ServiceFault("restore_journal_unavailable")
    creation = matching[0]
    data = creation.record.data
    if isinstance(data, WorkerCheckpointCreatedCapsule):
        joined = removal.matches_creation(data)
    else:
        joined = (
            isinstance(data, SessionChangeCapsule)
            and creation.record.authorityRef == authority
            and authority.id == removal.providerAgentId
            and removal.matches_saved(data)
        )
    if (
        not joined
        or creation.recordHash != removal.creationRecordHash
        or (creation.record.producerServiceId, creation.record.producerKeyId)
        != (record.producerServiceId, record.producerKeyId)
    ):
        raise ServiceFault("restore_journal_unavailable")
    consumed = consumptions.get(removal.checkpointId, [])
    if len(consumed) > 1 or (not consumed and removal.consumptionRecordHash is not None):
        raise ServiceFault("restore_journal_unavailable")
    if consumed:
        consumption = consumed[0]
        data = consumption.record.data
        if (
            not isinstance(data, SessionChangeCapsule)
            or data.plan.continuation is None
            or consumption.recordHash != removal.consumptionRecordHash
            or (consumption.record.producerServiceId, consumption.record.producerKeyId)
            != (record.producerServiceId, record.producerKeyId)
            or not removal.matches_consumption(data.plan.continuation)
        ):
            raise ServiceFault("restore_journal_unavailable")


def _checkpoint_quarantine_parent(
    authority: AuthorityRef,
    intent: SignedRecord,
    record: JournalRecord,
    creations: dict[str, list[SignedRecord]],
) -> None:
    """Join a quarantine to the one earlier committed creation it names (ticket 61)."""
    quarantine = record.data
    if (
        not isinstance(quarantine, WorkerCheckpointQuarantinedCapsule)
        or type(intent.record.data) is not IntentRequest
        or record.transactionId
        != worker_checkpoint_quarantine_transaction_id(authority, quarantine.checkpointId)
    ):
        raise ServiceFault("restore_journal_unavailable")
    matching = creations.get(quarantine.checkpointId, [])
    if len(matching) != 1:
        raise ServiceFault("restore_journal_unavailable")
    creation = matching[0].record
    if (
        matching[0].recordHash != quarantine.creationRecordHash
        or creation.authorityRef != authority
        or not quarantine.matches_creation(authority, creation.data)
        or (creation.producerServiceId, creation.producerKeyId)
        != (record.producerServiceId, record.producerKeyId)
    ):
        raise ServiceFault("restore_journal_unavailable")


def _continued_checkpoint(record: JournalRecord, removed: set[str]) -> str | None:
    """Name the checkpoint a committed K1 consumed; refuse one whose state was removed.

    A continuation committed after its checkpoint's state removal never read
    that state, so the stream is inconsistent and restore fails closed.
    """
    data = record.data
    if not isinstance(data, SessionChangeCapsule) or data.plan.continuation is None:
        return None
    checkpoint = data.plan.continuation.checkpointId
    if checkpoint in removed:
        raise ServiceFault("restore_journal_unavailable")
    return checkpoint


def _stop_parent(
    record: JournalRecord,
    plan: WorkerStopPlan,
    history: Transactions,
) -> None:
    initials = [
        r
        for r in history.terminals_naming(plan.jobId)
        if isinstance(r.record.data, WorkerLaunchClaimedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    previous = [
        r
        for r in history.terminals_naming(plan.jobId)
        if isinstance(r.record.data, WorkerSessionReplacedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    if len(initials) != 1:
        raise ServiceFault("restore_journal_unavailable")
    initial = initials[0]
    head = max(previous, key=lambda value: value.record.sequence) if previous else initial
    if (initial.record.producerServiceId, initial.record.producerKeyId) != (
        record.producerServiceId,
        record.producerKeyId,
    ):
        raise ServiceFault("restore_journal_unavailable")
    if not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    prior = head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
    try:
        validate_worker_stop_parent(
            plan, initial.record.data, prior, initial.recordHash, head.recordHash
        )
    except ValueError:
        raise ServiceFault("restore_journal_unavailable") from None


def _session_parent(
    record: JournalRecord,
    plan: WorkerSessionReplacementPlan,
    history: Transactions,
) -> None:
    initials = [
        r
        for r in history.terminals_naming(plan.jobId)
        if isinstance(r.record.data, WorkerLaunchClaimedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    previous = [
        r
        for r in history.terminals_naming(plan.jobId)
        if isinstance(r.record.data, WorkerSessionReplacedCapsule)
        and r.record.data.jobId == plan.jobId
    ]
    if len(initials) != 1:
        raise ServiceFault("restore_journal_unavailable")
    initial = initials[0]
    head = max(previous, key=lambda value: value.record.sequence) if previous else initial
    if (initial.record.producerServiceId, initial.record.producerKeyId) != (
        record.producerServiceId,
        record.producerKeyId,
    ):
        raise ServiceFault("restore_journal_unavailable")
    if not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
        raise ServiceFault("restore_journal_unavailable")
    prior = head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
    try:
        validate_worker_session_parent(
            plan, initial.record.data, prior, initial.recordHash, head.recordHash
        )
    except ValueError:
        raise ServiceFault("restore_journal_unavailable") from None


def _task_parent(
    record: JournalRecord,
    capsule: AllocationTaskReconciledCapsule,
    history: Transactions,
) -> None:
    """Reject missing task-accounting parents, substituted producers and committed forks."""
    committed = history.terminals_naming(capsule.allocationId)
    heads = [
        value
        for value in committed
        if isinstance(
            value.record.data, (AllocationObservedCapsule, AllocationTaskReconciledCapsule)
        )
        and value.record.data.allocationId == capsule.allocationId
    ]
    if not heads:
        raise ServiceFault("restore_journal_unavailable")
    parent = max(heads, key=lambda value: value.record.sequence)
    data = parent.record.data
    if (
        not isinstance(data, (AllocationObservedCapsule, AllocationTaskReconciledCapsule))
        or parent.recordHash != capsule.previousRecordHash
        or parent.record.transactionId != capsule.previousTransactionId
        or parent.record.producerServiceId != record.producerServiceId
        or parent.record.producerKeyId != record.producerKeyId
    ):
        raise ServiceFault("restore_journal_unavailable")
    limits = latest_limit_state(committed, capsule.allocationId)
    if limits is not None and limits.anchorRecordHash != parent.recordHash:
        limits = None
    validate_allocation_task_parent(capsule, data, limits)


def _record_removal_parents(
    record: JournalRecord, intents: dict[str, SignedRecord], terminals: dict[str, SignedRecord]
) -> None:
    """Join each removal observation to prior verified first-bound facts."""
    data = record.data
    if not isinstance(data, (RecordRemovalIntent, RecordLocalRemovedCapsule)):
        return
    refs: list[tuple[RetentionRecordRef, RemovedRecordPart | None]] = (
        [(data.removalPlan.firstBoundPlan.recordRef, None)]
        if isinstance(data, RecordRemovalIntent)
        else [(part.firstBound.boundPlan.recordRef, part) for part in data.parts]
    )
    for ref, part in refs:
        identifier = first_retention_transaction_id(record.authorityRef, ref)
        first = intents.get(identifier)
        if first is None:
            raise ServiceFault("restore_journal_unavailable")
        validate_record_removal_parent(record, first, terminals.get(identifier), part)


def _captured_task_parent(
    record: JournalRecord, intents: dict[str, SignedRecord], terminals: dict[str, SignedRecord]
) -> None:
    """Join captured task ancestry to an earlier verified first input terminal."""
    if not isinstance(record.data, (TaskDerivationPlanIntent, ReceivedCollectionIntent)):
        return
    parent = record.data.collectionPlan.taskParent
    if not isinstance(parent, CapturedTaskInputParent):
        return
    identifier = first_retention_transaction_id(record.authorityRef, parent.firstBoundRef)
    first, terminal = intents.get(identifier), terminals.get(identifier)
    if first is None or terminal is None:
        raise ServiceFault("restore_journal_unavailable")
    validate_captured_task_parent(parent, first, terminal, record)


def _derived_parents(
    record: JournalRecord,
    intents: dict[str, SignedRecord],
    terminals: dict[str, SignedRecord],
    history: Transactions,
) -> None:
    """Join each derived plan to earlier captured local originals and current known floors.

    Task derivations join only their explicit sources; the observed task parent
    is uncaptured and stays quarantined rather than being trusted here.
    """
    planned = record.data
    if not isinstance(planned, (DerivedCollectionPlanIntent, TaskDerivationPlanIntent)):
        raise ServiceFault("restore_journal_unavailable")
    floors = history.retention_floors()
    parents: list[JournalRecord] = []
    for binding in planned.collectionPlan.sourceBindings:
        parent = None
        for transaction_id in (
            collection_transaction_id,
            file_collection_transaction_id,
            derived_collection_transaction_id,
            task_derivation_transaction_id,
            received_collection_transaction_id,
        ):
            identifier = transaction_id(record.authorityRef, binding.contentId)
            parent = intents.get(identifier)
            if parent is not None:
                break
        removed = any(
            isinstance(signed.record.data, DeletionRemovalCapsule)
            and signed.record.data.contentId == binding.contentId
            for signed in history.terminals_naming(binding.contentId)
        )
        if parent is None or identifier not in terminals or removed:
            raise ServiceFault("restore_journal_unavailable")
        if isinstance(parent.record.data, ReceivedCollectionIntent):
            completion = terminals[identifier].record.data
            if not isinstance(completion, ReceivedCollectionCompletionCapsule):
                raise ServiceFault("restore_journal_unavailable")
            validate_received_parent_record(binding, parent.record, completion, record)
        else:
            validate_derived_parent_record(binding, parent.record, record, floors)
        parents.append(parent.record)
    validate_transitive_ancestry(planned, record.authorityRef, parents)


def _delivery_parent(record: JournalRecord, committed: dict[str, SignedRecord]) -> None:
    """Authenticate a delivery change's parent link, never its projection (decision 16).

    A non-root delivery change must name a committed terminal of the same
    producer whose delivery capsule describes the same row and whose recorded
    result is exactly the plan's ``before`` state. Delivery terminals are then
    counted as deferred by the projection; they never restore delivery state.
    """
    data = record.data
    if not isinstance(data, (DeliveryChangeIntent, DeliveryChangeCapsule)):
        return
    plan = data.plan
    if plan.parentHash is None:
        return
    parent = committed.get(plan.parentHash)
    if parent is None:
        raise ServiceFault("restore_journal_unavailable")
    capsule = parent.record.data
    if (
        (parent.record.producerServiceId, parent.record.producerKeyId)
        != (record.producerServiceId, record.producerKeyId)
        or not isinstance(capsule, DeliveryChangeCapsule)
        or capsule.plan.family != plan.family
        or capsule.plan.subjectId != plan.subjectId
        or capsule.after != plan.before
    ):
        raise ServiceFault("restore_journal_unavailable")


def _read(
    profile_path: Path,
    authority: AuthorityRef,
    minimum_head_sequence: int,
    minimum_head_hash: str,
    minimum_checkpoint_revision: int,
) -> VerifiedRestoreEvidence:
    started = time.monotonic()
    profile, identity = _profile(profile_path)
    if profile.authorityRef != authority:
        raise ServiceFault("restore_journal_unavailable")

    def guard() -> None:
        if time.monotonic() - started >= MAX_SECONDS:
            raise ServiceFault("restore_journal_limit")
        current, current_identity = _profile(profile_path)
        if current != profile or current_identity != identity:
            raise ServiceFault("restore_journal_unavailable")

    def named(*identities: str) -> list[SignedRecord]:
        return [value.intent.signed for value in history.naming(*identities)]

    records: list[SignedRecord] = []
    intents: dict[str, SignedRecord] = {}
    terminals: dict[str, SignedRecord] = {}
    # The same transactions by the identities that they name, so no rule reads all of them.
    history = Transactions()
    # Committed delivery terminals by record hash, so a parent link joins in O(1).
    delivery_terminals: dict[str, SignedRecord] = {}
    # Committed checkpoint creations by checkpoint ID, so a removal joins in O(1).
    creations: dict[str, list[SignedRecord]] = {}
    # Committed K1 continuations by consumed checkpoint ID, and checkpoints whose
    # state removal is committed (ticket 47 K4).
    consumptions: dict[str, list[SignedRecord]] = {}
    removed: set[str] = set()
    size, previous = 0, ZERO_HASH
    with JournalClient(profile_path) as client:
        challenge = secrets.token_hex(32)
        guard()
        checkpoint = client.read_checkpoint(challenge)
        guard()
        if (
            checkpoint.challenge != challenge
            or checkpoint.authorityRef != authority
            or checkpoint.streamId != profile.streamId
            or checkpoint.epoch != profile.epoch
            or checkpoint.headSequence < minimum_head_sequence
            or checkpoint.checkpointRevision < minimum_checkpoint_revision
            or checkpoint.headSequence < 1
        ):
            raise ServiceFault("restore_journal_unavailable")
        if checkpoint.headSequence > MAX_HISTORY_RECORDS:
            raise ServiceFault("restore_journal_limit")
        while len(records) < checkpoint.headSequence:
            guard()
            page = list(client.iter_records(after_sequence=len(records), limit=64))
            guard()
            if not page:
                raise ServiceFault("restore_journal_unavailable")
            for signed in page:
                if time.monotonic() - started >= MAX_SECONDS:
                    raise ServiceFault("restore_journal_limit")
                # Appends after the challenge are not part of this evidence prefix.
                if len(records) == checkpoint.headSequence:
                    break
                record = signed.record
                size += len(canonical(signed)) + 1
                if size > MAX_HISTORY_BYTES or len(records) >= MAX_HISTORY_RECORDS:
                    raise ServiceFault("restore_journal_limit")
                key = next((key for key in profile.recordKeys if key.keyId == record.keyId), None)
                if (
                    key is None
                    or record.authorityRef != authority
                    or record.streamId != profile.streamId
                    or not profile.identity_epoch <= record.epoch <= profile.epoch
                    or record.identity_epoch != profile.identity_epoch
                    or record.sequence != len(records) + 1
                    or record.previousHash != previous
                    or signed.recordHash != digest(RECORD_DOMAIN, record)
                ):
                    raise ServiceFault("restore_journal_unavailable")
                verify(key.publicKey, RECORD_DOMAIN, record, signed.signature)
                if record.sequence == minimum_head_sequence and (
                    signed.recordHash != minimum_head_hash
                ):
                    raise ServiceFault("restore_journal_unavailable")
                validate_epoch_step(record, records[-1].record if records else None)
                if isinstance(record.data, CustodyData):
                    # The step above joins each opening to the exact seal before it.
                    sealed = records[-1].record if records else None
                    if sealed is not None and isinstance(sealed.data, EpochSealData):
                        for aborted in aborted_transactions(
                            sealed.data.abortedIntents,
                            sealed.epoch,
                            (value.intent.signed for _, value in history.open()),
                        ):
                            del intents[aborted]
                            history.abort(aborted)
                elif record.sequence == 1 or record.transactionId is None:
                    raise ServiceFault("restore_journal_unavailable")
                elif record.phase == "intent":
                    if record.transactionId in intents or not isinstance(
                        record.data,
                        (
                            IntentRequest,
                            AccountingChangeIntent,
                            ChildChangeIntent,
                            SessionChangeIntent,
                            DeliveryChangeIntent,
                            ActionChangeIntent,
                            CollectionPlanIntent,
                            DerivedCollectionPlanIntent,
                            TaskDerivationPlanIntent,
                            ReceivedCollectionIntent,
                            FirstRetentionBoundIntent,
                            RecordRemovalIntent,
                            FileStagingIntent,
                            FileCollectionPlanIntent,
                            AllocationPlanIntent,
                            OriginalRetentionFloorIntent,
                            AllocationClaimCloseIntent,
                            AllocationClaimIntent,
                            AllocationObservationIntent,
                            AllocationTaskIntent,
                            WorkerSessionReplacementIntent,
                            WorkerCheckpointIntent,
                            WorkerStopIntent,
                            WorkerReturnIntent,
                            WorkerReconcileStopIntent,
                            WorkerLaunchIntent,
                            TaskAcceptanceIntent,
                        ),
                    ):
                        raise ServiceFault("restore_journal_unavailable")
                    if isinstance(record.data, FileStagingIntent):
                        parent = intents.get(
                            file_collection_transaction_id(
                                record.authorityRef, record.data.stagingPlan.contentId
                            )
                        ) or intents.get(
                            received_collection_transaction_id(
                                record.authorityRef, record.data.stagingPlan.contentId
                            )
                        )
                        if parent is None or (
                            parent.record.producerServiceId,
                            parent.record.producerKeyId,
                        ) != (record.producerServiceId, record.producerKeyId):
                            raise ServiceFault("restore_journal_unavailable")
                        validate_file_staging_parent(record.data.stagingPlan, parent)
                    if isinstance(record.data, WorkerCheckpointIntent):
                        if any(
                            (
                                isinstance(prior.record.data, WorkerStopIntents)
                                and prior.record.data.stopping.jobId == record.data.checkpoint.jobId
                            )
                            or (
                                isinstance(prior.record.data, WorkerCheckpointIntent)
                                and prior.record.data.checkpoint.checkpointId
                                == record.data.checkpoint.checkpointId
                            )
                            for prior in named(
                                record.data.checkpoint.jobId, record.data.checkpoint.checkpointId
                            )
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        _checkpoint_parent(record, record.data.checkpoint, history, record.sequence)
                    if isinstance(record.data, WorkerStopIntents):
                        _stop_parent(record, record.data.stopping, history)
                    if isinstance(record.data, WorkerSessionReplacementIntent):
                        if any(
                            isinstance(prior.record.data, WorkerStopIntents)
                            and prior.record.data.stopping.jobId == record.data.replacement.jobId
                            for prior in named(record.data.replacement.jobId)
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        _session_parent(record, record.data.replacement, history)
                        target = record.data.replacement.nextSessionId
                        for prior in named(target):
                            prior_value = prior.record.data
                            if isinstance(prior_value, WorkerLaunchIntent) and target in {
                                prior_value.launch.jobId,
                                prior_value.launch.attemptId,
                                prior_value.launch.sessionId,
                                prior_value.launch.resultId,
                            }:
                                raise ServiceFault("restore_journal_unavailable")
                            if (
                                isinstance(prior_value, WorkerSessionReplacementIntent)
                                and prior_value.replacement.nextSessionId == target
                            ):
                                raise ServiceFault("restore_journal_unavailable")
                    if isinstance(record.data, WorkerLaunchIntent):
                        value = record.data.launch
                        identities = {value.jobId, value.attemptId, value.sessionId, value.resultId}
                        if any(
                            isinstance(prior.record.data, WorkerSessionReplacementIntent)
                            and prior.record.data.replacement.nextSessionId in identities
                            for prior in named(*identities)
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        for prior in named(value.taskRef.taskId, *identities):
                            if not isinstance(prior.record.data, WorkerLaunchIntent):
                                continue
                            other = prior.record.data.launch
                            if value.taskRef == other.taskRef or identities.intersection(
                                {other.jobId, other.attemptId, other.sessionId, other.resultId}
                            ):
                                raise ServiceFault("restore_journal_unavailable")
                    if isinstance(record.data, TaskAcceptanceIntent):
                        targets = [record.data.acceptance.taskRef.taskId]
                        if isinstance(record.data.acceptance, ApprovedTaskAcceptancePlan):
                            targets.append(record.data.acceptance.approval.approvalId)
                        if any(
                            isinstance(prior.record.data, TaskAcceptanceIntent)
                            and (
                                prior.record.data.acceptance.taskRef
                                == record.data.acceptance.taskRef
                                or (
                                    isinstance(
                                        prior.record.data.acceptance, ApprovedTaskAcceptancePlan
                                    )
                                    and isinstance(
                                        record.data.acceptance, ApprovedTaskAcceptancePlan
                                    )
                                    and prior.record.data.acceptance.approval.approvalId
                                    == record.data.acceptance.approval.approvalId
                                )
                            )
                            for prior in named(*targets)
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                    if isinstance(record.data, AllocationTaskIntent):
                        require_no_pending_limits(
                            (value.intent.signed for _, value in history.open()),
                            record.data.reconciliation.allocationId,
                        )
                        _task_parent(record, record.data.reconciliation, history)
                    if isinstance(record.data, AccountingChangeIntent):
                        validate_limit_parent(
                            record,
                            (value.intent.signed for _, value in history.open()),
                            # Only an allocation before-state has a parent in this history.
                            history.terminals_naming(before.allocationId)
                            if isinstance(before := record.data.plan.before, AllocationLimitsState)
                            else (),
                        )
                    if isinstance(record.data, AllocationPlanIntent):
                        plan = record.data.allocationPlan
                        if (
                            isinstance(plan, RecoverableAllocationIssuePlan)
                            and plan.replayFacts.parent is not None
                        ):
                            parent = terminals.get(
                                allocation_observation_transaction_id(
                                    authority, plan.replayFacts.parent.allocationId
                                )
                            )
                            if parent is None:
                                raise ServiceFault("restore_journal_unavailable")
                            require_no_pending_limits(
                                (value.intent.signed for _, value in history.open()),
                                plan.replayFacts.parent.allocationId,
                            )
                            validate_allocation_parent(record.data, record, parent)
                            parent_limits = latest_limit_state(
                                history.terminals_naming(plan.replayFacts.parent.allocationId),
                                plan.replayFacts.parent.allocationId,
                            )
                            if parent_limits is not None:
                                require_inherited_limits(
                                    parent_limits.numericLimits, plan.replayFacts.numericLimits
                                )
                    if isinstance(record.data, AllocationClaimCloseIntent):
                        closure = record.data.closure
                        issue_id = allocation_transaction_id(
                            authority, closure.goalId, closure.requesterAgentId, closure.requestId
                        )
                        issue = terminals.get(issue_id)
                        issue_intent = intents.get(issue_id)
                        if (
                            issue is None
                            or issue_intent is None
                            or not isinstance(issue_intent.record.data, AllocationPlanIntent)
                            or not isinstance(issue.record.data, AllocationIssuedCapsule)
                            or issue.record.producerServiceId != record.producerServiceId
                            or issue.record.producerKeyId != record.producerKeyId
                            or allocation_observation_transaction_id(
                                authority, closure.allocationId
                            )
                            in intents
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        validate_allocation_close_issue(closure, issue.record.data)
                    if isinstance(record.data, AllocationClaimIntent):
                        claim = record.data.claim
                        issue_id = allocation_transaction_id(
                            authority, claim.goalId, claim.requesterAgentId, claim.requestId
                        )
                        issue = terminals.get(issue_id)
                        issue_intent = intents.get(issue_id)
                        if (
                            issue is None
                            or issue_intent is None
                            or not isinstance(issue_intent.record.data, AllocationPlanIntent)
                            or not isinstance(issue.record.data, AllocationIssuedCapsule)
                            or issue.record.producerServiceId != record.producerServiceId
                            or issue.record.producerKeyId != record.producerKeyId
                            or allocation_close_transaction_id(authority, claim.allocationId)
                            in intents
                            or allocation_observation_transaction_id(authority, claim.allocationId)
                            in intents
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        validate_allocation_claim_issue(claim, issue.record.data)
                    if isinstance(record.data, AllocationClaimCloseIntent) and (
                        allocation_claim_transaction_id(authority, record.data.closure.allocationId)
                        in intents
                    ):
                        raise ServiceFault("restore_journal_unavailable")
                    if isinstance(
                        record.data,
                        (
                            CollectionPlanIntent,
                            DerivedCollectionPlanIntent,
                            TaskDerivationPlanIntent,
                            ReceivedCollectionIntent,
                            FileCollectionPlanIntent,
                        ),
                    ):
                        target = record.data.inputs.contentId
                        if any(
                            identifier in intents
                            for identifier in (
                                collection_transaction_id(authority, target),
                                derived_collection_transaction_id(authority, target),
                                task_derivation_transaction_id(authority, target),
                                file_collection_transaction_id(authority, target),
                                received_collection_transaction_id(authority, target),
                            )
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                    _record_removal_parents(record, intents, terminals)
                    _captured_task_parent(record, intents, terminals)
                    _delivery_parent(record, delivery_terminals)
                    if isinstance(
                        record.data, (DerivedCollectionPlanIntent, TaskDerivationPlanIntent)
                    ):
                        _derived_parents(record, intents, terminals, history)
                    if isinstance(record.data, AllocationObservationIntent):
                        observation = record.data.observation
                        if record.transactionId != allocation_observation_transaction_id(
                            authority, observation.allocationId
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        issue_id = allocation_transaction_id(
                            authority,
                            observation.goalId,
                            observation.requesterAgentId,
                            observation.requestId,
                        )
                        claim_id = allocation_claim_transaction_id(
                            authority, observation.allocationId
                        )
                        issue_intent, claim_intent = intents.get(issue_id), intents.get(claim_id)
                        observed_issue = terminals.get(issue_id)
                        observed_claim = terminals.get(claim_id)
                        if (
                            issue_intent is None
                            or observed_issue is None
                            or not isinstance(issue_intent.record.data, AllocationPlanIntent)
                            or allocation_close_transaction_id(authority, observation.allocationId)
                            in intents
                        ):
                            raise ServiceFault("restore_journal_unavailable")
                        claim_record = None
                        if claim_intent is not None:
                            if observed_claim is None or not isinstance(
                                claim_intent.record.data, AllocationClaimIntent
                            ):
                                raise ServiceFault("restore_journal_unavailable")
                            claim_record = observed_claim.record
                        require_no_pending_limits(
                            (value.intent.signed for _, value in history.open()),
                            observation.allocationId,
                        )
                        validate_allocation_observation_records(
                            observation,
                            observed_issue.record,
                            claim_record,
                            record,
                            latest_limit_state(
                                history.terminals_naming(observation.allocationId),
                                observation.allocationId,
                            ),
                        )
                    intents[record.transactionId] = signed
                    history.begin(record.transactionId, StoredEntry(signed=signed))
                else:
                    intent = intents.get(record.transactionId)
                    if intent is None or record.transactionId in terminals:
                        raise ServiceFault("restore_journal_unavailable")
                    _terminal(intent, signed)
                    _record_removal_parents(record, intents, terminals)
                    if isinstance(record.data, ReceivedCollectionCompletionCapsule):
                        stage_id = file_staging_transaction_id(authority, record.data.stagingId)
                        stage, stage_terminal = intents.get(stage_id), terminals.get(stage_id)
                        if stage is None or stage_terminal is None:
                            raise ServiceFault("restore_journal_unavailable")
                        validate_received_completion(record.data, intent, stage, stage_terminal)
                    if isinstance(record.data, WorkerSessionReplacedCapsule):
                        _session_parent(record, record.data.plan(), history)
                    if isinstance(record.data, WorkerCheckpointCreatedCapsule):
                        _checkpoint_parent(
                            record, record.data.plan(), history, intent.record.sequence
                        )
                    if isinstance(record.data, WorkerStoppedCapsules):
                        _stop_parent(record, record.data.plan(), history)
                    if isinstance(record.data, WorkerCheckpointStateRemovedCapsule):
                        _checkpoint_removal_parent(
                            authority, intent, record, creations, consumptions
                        )
                        removed.add(record.data.checkpointId)
                    if isinstance(record.data, WorkerCheckpointQuarantinedCapsule):
                        _checkpoint_quarantine_parent(authority, intent, record, creations)
                    continued = _continued_checkpoint(record, removed)
                    if continued is not None:
                        consumptions.setdefault(continued, []).append(signed)
                    if isinstance(record.data, AllocationTaskReconciledCapsule):
                        _task_parent(record, record.data, history)
                    _delivery_parent(record, delivery_terminals)
                    terminals[record.transactionId] = signed
                    history.finish(record.transactionId, StoredEntry(signed=signed))
                    if isinstance(record.data, DeliveryChangeCapsule):
                        delivery_terminals[signed.recordHash] = signed
                    created = checkpoint_creation_id(record.data)
                    if created is not None:
                        creations.setdefault(created, []).append(signed)
                previous = signed.recordHash
                records.append(signed)
        if previous != checkpoint.headHash:
            raise ServiceFault("restore_journal_unavailable")
        complete, unresolved = history.complete_at(checkpoint.headSequence)
        covered, state_root = covered_by(signed.record for signed in records)
        if (checkpoint.coverageScopes, checkpoint.stateRoot) != (covered, state_root):
            raise ServiceFault("restore_journal_unavailable")
        if checkpoint.unresolvedCount != unresolved or checkpoint.completeThrough != complete:
            raise ServiceFault("restore_journal_unavailable")
        guard()
    return VerifiedRestoreEvidence(
        hashlib.sha256(canonical(profile)).hexdigest(), checkpoint, tuple(records)
    )


def read_restore_evidence(
    profile_path: Path,
    authority: AuthorityRef,
    *,
    minimum_head_sequence: int = 0,
    minimum_head_hash: str = ZERO_HASH,
    minimum_checkpoint_revision: int = 0,
) -> VerifiedRestoreEvidence:
    """Join bounded current signed custody evidence for denial-only reconciliation.

    Pending intents remain unknown. Empty coverage, baseline and state root do
    not invalidate denial evidence and never authorize restoring live execution.
    """
    if (
        type(minimum_head_sequence) is not int
        or not 0 <= minimum_head_sequence <= MAX_SAFE
        or type(minimum_checkpoint_revision) is not int
        or not 0 <= minimum_checkpoint_revision <= MAX_SAFE
        or not isinstance(minimum_head_hash, str)
        or re.fullmatch(r"[0-9a-f]{64}", minimum_head_hash) is None
        or (minimum_head_sequence == 0 and minimum_head_hash != ZERO_HASH)
    ):
        raise ServiceFault("invalid_restore_journal", 400)
    try:
        return _read(
            profile_path,
            authority,
            minimum_head_sequence,
            minimum_head_hash,
            minimum_checkpoint_revision,
        )
    except ServiceFault as error:
        if error.code in {"restore_journal_unavailable", "restore_journal_limit"}:
            raise
        raise ServiceFault("restore_journal_unavailable") from None
    except OSError, ValueError, TypeError:
        raise ServiceFault("restore_journal_unavailable") from None
