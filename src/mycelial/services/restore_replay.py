"""Join a registered control baseline to a challenged, fully verified journal.

The retained prefix is required even when the baseline starts later: an intent
before the snapshot can remain unresolved, or acquire its terminal afterward.
This module supplies authenticated replay inputs, not execution permission or
proof that every owning mutation was captured.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from mycelial.services.recovery_journal import EpochSealData, SignedRecord, aborted_transactions
from mycelial.services.restore_baseline import BaselineEvidence, fetch_current_baseline
from mycelial.services.restore_journal import (
    ZERO_HASH,
    VerifiedRestoreEvidence,
    read_restore_evidence,
)
from mycelial.services.settings import ServiceFault


@dataclass(frozen=True)
class RecoverySnapshot:
    """Keep the exact baseline cut, verified suffix and uncertain obligations together.

    Neither an empty suffix nor an empty pending set establishes source coverage.
    Callers must retain unsupported transitions and require complete capture and
    current live reconciliation before authorizing restored work.
    """

    baseline: BaselineEvidence
    journal: VerifiedRestoreEvidence
    suffix: tuple[SignedRecord, ...]
    pending_at_baseline: tuple[SignedRecord, ...]
    pending_now: tuple[SignedRecord, ...]


def read_recovery_snapshot(
    profile: Path,
    directory: Path,
    *,
    chunk_bytes: int = 262144,
    minimum_head_sequence: int = 0,
    minimum_head_hash: str = ZERO_HASH,
    minimum_checkpoint_revision: int = 0,
) -> RecoverySnapshot:
    """Acquire bounded independent replay inputs and enforce both accepted head floors.

    Baseline bytes and journal records come through the existing authenticated
    SDKs. The later challenged checkpoint must extend both the caller's accepted
    prefix and the checkpoint used to fetch the baseline. The baseline's exact
    sequence/hash must occur in that same verified history. A suffix by itself
    cannot hide earlier unresolved intents or authenticate a different baseline.
    Network acquisition holds no source or quarantine database transaction.
    """
    baseline = fetch_current_baseline(profile, directory, chunk_bytes=chunk_bytes)
    first = baseline.checkpoint
    journal = read_restore_evidence(
        profile,
        first.authorityRef,
        minimum_head_sequence=minimum_head_sequence,
        minimum_head_hash=minimum_head_hash,
        minimum_checkpoint_revision=minimum_checkpoint_revision,
    )
    current = journal.checkpoint
    origin = baseline.baseline.manifest
    if (
        current.authorityRef != first.authorityRef
        or current.streamId != first.streamId
        or current.epoch != first.epoch
        or current.baselineHash != baseline.baseline.file_sha256
        or current.headSequence < first.headSequence
        or current.checkpointRevision < first.checkpointRevision
        or origin.checkpointRevision > first.checkpointRevision
        or origin.headSequence > first.headSequence
    ):
        raise ServiceFault("restore_baseline_mismatch", 400)

    def hash_at(sequence: int) -> str:
        return journal.records[sequence - 1].recordHash if sequence else ZERO_HASH

    if (
        hash_at(first.headSequence) != first.headHash
        or hash_at(origin.headSequence) != origin.headHash
    ):
        raise ServiceFault("restore_baseline_mismatch", 400)

    pending: dict[str, SignedRecord] = {}
    at_baseline: tuple[SignedRecord, ...] = ()
    for signed in journal.records:
        record = signed.record
        if record.phase == "intent":
            if record.transactionId is None:
                raise ServiceFault("restore_journal_unavailable")
            pending[record.transactionId] = signed
        elif isinstance(record.data, EpochSealData):
            for aborted in aborted_transactions(
                record.data.abortedIntents, record.epoch, pending.values()
            ):
                del pending[aborted]
        elif record.phase == "commit":
            if record.transactionId is None or record.transactionId not in pending:
                raise ServiceFault("restore_journal_unavailable")
            del pending[record.transactionId]
        if record.sequence == origin.headSequence:
            at_baseline = tuple(pending.values())
    return RecoverySnapshot(
        baseline,
        journal,
        journal.records[origin.headSequence :],
        at_baseline,
        tuple(pending.values()),
    )
