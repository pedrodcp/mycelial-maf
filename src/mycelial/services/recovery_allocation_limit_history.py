"""Authenticate limit revisions against the published allocation history."""

from __future__ import annotations

from collections.abc import Iterable

from mycelial.services.recovery_allocation_limit_types import (
    AllocationLimitsState,
    allocation_limits_change_id,
)
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    AccountingChangeIntent,
    AllocationObservationIntent,
    AllocationObservedCapsule,
    AllocationTaskIntent,
    AllocationTaskReconciledCapsule,
    JournalRecord,
    RecoverableAllocationClaimedCapsule,
    SignedRecord,
)


def latest_limit_state(
    terminals: Iterable[SignedRecord], allocation: str
) -> AllocationLimitsState | None:
    """Read the latest committed limit fact for exactly one allocation."""
    latest, sequence = None, 0
    for signed in terminals:
        data = signed.record.data
        if (
            isinstance(data, AccountingChangeCapsule)
            and isinstance(data.after, AllocationLimitsState)
            and data.after.allocationId == allocation
            and signed.record.sequence > sequence
        ):
            latest, sequence = data.after, signed.record.sequence
    return latest


def require_no_pending_limits(intents: Iterable[SignedRecord], allocation: str) -> None:
    """Prevent an observation or separate tightening from racing an unresolved revision."""
    for signed in intents:
        data = signed.record.data
        if (
            isinstance(data, AccountingChangeIntent)
            and isinstance(data.plan.before, AllocationLimitsState)
            and data.plan.before.allocationId == allocation
        ):
            raise ValueError("allocation_limit_pending")


def validate_limit_parent(
    record: JournalRecord, pending: Iterable[SignedRecord], terminals: Iterable[SignedRecord]
) -> None:
    """Require exact first claim, current phase and source revision before accepting intent."""
    data = record.data
    if not isinstance(data, AccountingChangeIntent) or not isinstance(
        data.plan.before, AllocationLimitsState
    ):
        return
    state = data.plan.before
    allocation = state.allocationId
    if data.plan.changeId != str(allocation_limits_change_id(allocation, state.revision)):
        raise ValueError("allocation_limit_transaction")
    unresolved = tuple(pending)
    require_no_pending_limits(unresolved, allocation)
    for signed in unresolved:
        intent = signed.record.data
        if (
            isinstance(intent, AllocationObservationIntent)
            and intent.observation.allocationId == allocation
        ) or (
            isinstance(intent, AllocationTaskIntent)
            and intent.reconciliation.allocationId == allocation
        ):
            raise ValueError("allocation_lifecycle_pending")

    first: tuple[RecoverableAllocationClaimedCapsule, SignedRecord] | None = None
    observed: tuple[AllocationObservedCapsule, SignedRecord] | None = None
    published = tuple(terminals)
    for signed in published:
        capsule = signed.record.data
        if (
            isinstance(capsule, RecoverableAllocationClaimedCapsule)
            and capsule.allocationId == allocation
        ):
            first = capsule, signed
        elif isinstance(capsule, AllocationObservedCapsule) and capsule.allocationId == allocation:
            observed = capsule, signed
        elif (
            isinstance(capsule, AllocationTaskReconciledCapsule)
            and capsule.allocationId == allocation
        ):
            raise ValueError("allocation_continuation_closed")
    if first is None:
        raise ValueError("allocation_limit_first_claim_required")
    claim, evidence = first
    anchor: AllocationObservedCapsule | RecoverableAllocationClaimedCapsule
    if observed is not None:
        if (
            state.phase != "accepted"
            or not observed[0].continuationOpen
            or not observed[0].reservationHeld
            or observed[0].acceptanceObservation.state != "accepted"
        ):
            raise ValueError("allocation_limit_phase")
        anchor, proof = observed
    else:
        if state.phase != "claimed":
            raise ValueError("allocation_limit_phase")
        anchor, proof = claim, evidence
    for origin in (evidence.record, proof.record):
        if (
            origin.authorityRef,
            origin.streamId,
            origin.epoch,
            origin.producerServiceId,
            origin.producerKeyId,
        ) != (
            record.authorityRef,
            record.streamId,
            record.epoch,
            record.producerServiceId,
            record.producerKeyId,
        ):
            raise ValueError("allocation_limit_provenance")
    prior = latest_limit_state(published, allocation)
    revision, source_digest = anchor.afterAllocationRevision, anchor.afterRecordSha256
    if prior is not None and prior.anchorRecordHash == proof.recordHash:
        revision, source_digest = prior.revision, prior.recordSha256
    if (
        state.goalId != claim.goalId
        or state.bindingSha256 != claim.bindingSha256
        or state.claimedByAgentId != claim.claimedByAgentId
        or state.claimedAt != claim.claimedAt
        or state.expiresAt != claim.expiresAt
        or state.minimumRequestsUsed != claim.minimumRequestsUsed
        or state.anchorRecordHash != proof.recordHash
        or (state.revision, state.recordSha256) != (revision, source_digest)
        or state.numericLimits != (claim.numericLimits if prior is None else prior.numericLimits)
    ):
        raise ValueError("allocation_limit_source_mismatch")
