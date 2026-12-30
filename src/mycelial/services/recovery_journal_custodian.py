"""Retain typed recovery evidence independently of producers and source databases.

This custodian attests durable journal mechanics only. It has no source database
connection, capture baseline or permission to enable restored business authority.
An unanchored suffix is preserved and rejected, never inferred to be a rollback.
"""

from __future__ import annotations

import base64
import contextlib
import fcntl
import hashlib
import os
import re
import socket
import sqlite3
import stat
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Self, cast, get_args
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, model_validator

from mycelial.services.recovery_accounting_change_types import QuotaAccountingState
from mycelial.services.recovery_allocation_limit_history import (
    latest_limit_state,
    require_no_pending_limits,
    validate_limit_parent,
)
from mycelial.services.recovery_allocation_limit_types import (
    AllocationLimitsState,
    require_inherited_limits,
)
from mycelial.services.recovery_baseline import FencedBaseline, read_fenced_baseline
from mycelial.services.recovery_delivery_change_types import DeliveryChangePlan
from mycelial.services.recovery_journal import (
    CAPSULE_TYPES,
    CHECKPOINT_DOMAIN,
    CHECKPOINT_RESERVE,
    MAX_FRAME,
    MAX_HISTORY_BYTES,
    MAX_HISTORY_RECORDS,
    MAX_SAFE,
    RECEIPT_DOMAIN,
    RECORD_DOMAIN,
    REQUEST_DOMAIN,
    RESPONSE_DOMAIN,
    TERMINAL_RESERVE,
    AccountingChangeCapsule,
    AccountingChangeIntent,
    ActionChangeCapsule,
    ActionChangeIntent,
    ActionClaimedCapsule,
    AllocationClaimClosedCapsule,
    AllocationClaimCloseIntent,
    AllocationClaimedCapsule,
    AllocationClaimIntent,
    AllocationClaimTransactionState,
    AllocationIssuedCapsule,
    AllocationObservationIntent,
    AllocationObservationTransactionState,
    AllocationObservedCapsule,
    AllocationPlanIntent,
    AllocationTaskIntent,
    AllocationTaskReconciledCapsule,
    AllocationTaskTransactionState,
    AllocationTransactionState,
    AppendReceipt,
    ApprovedActionClaimedCapsule,
    ApprovedTaskAcceptancePlan,
    AuthorityRegistration,
    BaselineChunk,
    CapturedTaskInputParent,
    ChildChangeCapsule,
    ChildChangeIntent,
    CollectionPlanIntent,
    CollectionTransactionState,
    CommitFileCollectionRpcRequest,
    CoverageLostData,
    CoverageLostRpcRequest,
    CoverageState,
    CustodianSettings,
    CustodyData,
    DeletionRemovalCapsule,
    DeliveryChangeCapsule,
    DeliveryChangeIntent,
    DerivedCollectionPlanIntent,
    DerivedCollectionTransactionState,
    Digest,
    EntityRef,
    EpochLink,
    EpochOpenData,
    EpochSealData,
    ErrorCode,
    FileCollectionCompletionCapsule,
    FileCollectionPlanIntent,
    FileCollectionTransactionState,
    FileStagingCompletionCapsule,
    FileStagingIntent,
    FirstRetentionBoundCapsule,
    FirstRetentionBoundIntent,
    IntentRequest,
    JournalCheckpoint,
    JournalRecord,
    KeyId,
    OperatorRegistry,
    OriginalRetentionFloorIntent,
    PositiveInt,
    ReadBaselineRpcRequest,
    ReceivedCollectionCompletionCapsule,
    ReceivedCollectionIntent,
    RecordLocalRemovedCapsule,
    RecordPage,
    RecordRemovalIntent,
    RecoverableAllocationIssuePlan,
    RemovedRecordPart,
    ReserveAllocationClaimRpcRequest,
    ReserveAllocationCloseRpcRequest,
    ReserveAllocationObservationRpcRequest,
    ReserveAllocationPlanRpcRequest,
    ReserveCollectionPlanRpcRequest,
    ReservedAllocationClaim,
    ReservedAllocationObservation,
    ReservedAllocationPlan,
    ReservedAllocationTask,
    ReservedCollectionPlan,
    ReservedDerivedCollectionPlan,
    ReserveDerivedCollectionPlanRpcRequest,
    ReservedFileCollectionPlan,
    ReservedTaskAcceptance,
    ReservedTaskDerivationPlan,
    ReservedWorkerCheckpoint,
    ReservedWorkerLaunch,
    ReservedWorkerReconciledStop,
    ReservedWorkerSessionReplacement,
    ReserveFileCollectionPlanRpcRequest,
    ReserveRetentionFloorRpcRequest,
    RetentionRecordRef,
    RpcRequest,
    RpcResponse,
    Scope,
    SessionChangeCapsule,
    SessionChangeIntent,
    SignedAllocationClaimRequest,
    SignedAllocationCloseRequest,
    SignedAllocationObservationRequest,
    SignedAllocationPlanRequest,
    SignedBaselineReadRequest,
    SignedCollectionPlanRequest,
    SignedCoverageLostRequest,
    SignedDerivedCollectionPlanRequest,
    SignedFileCollectionCommitRequest,
    SignedFileCollectionPlanRequest,
    SignedRecord,
    SignedRequest,
    SignedRetentionFloorRequest,
    SourceRegistration,
    StagingPlan,
    TaskAcceptanceIntent,
    TaskAcceptanceTransactionState,
    TaskAcceptedCapsules,
    TaskDerivationPlanIntent,
    TaskDerivationTransactionState,
    TransactionId,
    TransactionState,
    TransitionCapsule,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointIntent,
    WorkerCheckpointPlan,
    WorkerCheckpointQuarantinedCapsule,
    WorkerCheckpointStateRemovedCapsule,
    WorkerLaunchClaimedCapsule,
    WorkerLaunchIntent,
    WorkerLaunchTransactionState,
    WorkerReconcileStopIntent,
    WorkerReturnIntent,
    WorkerSessionReplacedCapsule,
    WorkerSessionReplacementIntent,
    WorkerSessionReplacementPlan,
    WorkerSessionReplacementTransactionState,
    WorkerStopIntent,
    WorkerStopIntents,
    WorkerStoppedCapsules,
    WorkerStopPlan,
    aborted_transactions,
    allocation_capsule,
    allocation_claim_transaction_id,
    allocation_close_transaction_id,
    allocation_observation_transaction_id,
    allocation_task_transaction_id,
    allocation_transaction_id,
    authority_completion_hash,
    canonical,
    checkpoint_creation_id,
    collection_capsule,
    collection_transaction_id,
    derived_collection_capsule,
    derived_collection_transaction_id,
    digest,
    file_collection_binding,
    file_collection_transaction_id,
    file_staging_transaction_id,
    first_retention_transaction_id,
    peer_credentials,
    protected_json,
    read_private_key,
    received_collection_transaction_id,
    recv_frame,
    retention_floor_transaction_id,
    secure_directory,
    send_frame,
    sign,
    task_acceptance_transaction_id,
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
    worker_checkpoint_transaction_id,
    worker_launch_transaction_id,
    worker_session_transaction_id,
    worker_stop_transaction_id,
)
from mycelial.services.recovery_journal_archive import (
    ARCHIVE_DOMAIN,
    MANIFEST_BYTES,
    ArchivedEpoch,
    ArchiveDirectory,
    ArchiveManifest,
    StreamArchive,
    manifest_name,
    write_epoch,
)
from mycelial.services.recovery_journal_ledger import (
    Entries,
    StoredEntry,
    Transaction,
    Transactions,
)
from mycelial.services.recovery_session_change_types import (
    CheckpointState,
    JobChannelState,
    SessionChangePlan,
    SessionState,
)
from mycelial.services.settings import ServiceFault

ZERO_HASH = "0" * 64
# Every first-collection phase for one content target. A target may hold at most
# one of these, so switching phase can never mint a fresh first clock.
COLLECTION_INTENTS = (
    CollectionPlanIntent,
    DerivedCollectionPlanIntent,
    FileCollectionPlanIntent,
    TaskDerivationPlanIntent,
    ReceivedCollectionIntent,
)
MAX_RECORDS = 100000
MAX_FILES = 100000
# Two signed boundary frames, a new anchor and its replacement at one rollover.
EPOCH_LINK_BYTES = 40960
# One signed coverage report is below this size, also with all eight scopes.
COVERAGE_LOST_BYTES = 4096
REGISTRY_DOMAIN = b"mycelial-recovery-journal-registry-v1\x00"
REGISTRY_INTENT_DOMAIN = b"mycelial-recovery-registry-intent-v1\x00"
REGISTRY_TERMINAL_DOMAIN = b"mycelial-recovery-registry-terminal-v1\x00"
REGISTRY_INTENT_FILE = "registry-intent.json"
REGISTRY_PROOF_BYTES = 2048
REGISTRY_TEMP_NAME = re.compile(r"\.registry-[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}\.part")
_REQUESTS = TypeAdapter(
    SignedRequest
    | SignedBaselineReadRequest
    | SignedCoverageLostRequest
    | SignedCollectionPlanRequest
    | SignedDerivedCollectionPlanRequest
    | SignedFileCollectionPlanRequest
    | SignedFileCollectionCommitRequest
    | SignedAllocationPlanRequest
    | SignedRetentionFloorRequest
    | SignedAllocationCloseRequest
    | SignedAllocationClaimRequest
    | SignedAllocationObservationRequest
)


class _Closed(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class _Anchor(_Closed):
    version: Literal[1] = 1
    streamId: str
    epoch: int = Field(ge=1, le=MAX_SAFE)
    headSequence: int = Field(ge=0, le=MAX_SAFE)
    headHash: str
    checkpointRevision: int = Field(default=0, ge=0, le=MAX_SAFE)
    checkpointHash: str = ZERO_HASH
    checkpoint: JournalCheckpoint | None = None


class _RegisteredFloor(_Closed):
    authorityKind: Literal["agent", "network", "identity"]
    authorityId: str
    streamId: str
    epoch: int = Field(ge=1, le=MAX_SAFE)
    baselineSha256: str | None = Field(default=None, exclude_if=lambda value: value is None)
    firstEpoch: int | None = Field(
        default=None, ge=1, le=MAX_SAFE, exclude_if=lambda value: value is None
    )
    # The last epoch whose signed opening became durable. Its files must exist from then on.
    openedEpoch: int | None = Field(
        default=None, ge=1, le=MAX_SAFE, exclude_if=lambda value: value is None
    )

    def rollover_to(self, value: _RegisteredFloor) -> bool:
        """Accept only the next epoch of the same stream, opened from a fenced baseline."""
        return (
            value.streamId == self.streamId
            and value.epoch == self.epoch + 1
            and value.firstEpoch == (self.firstEpoch or self.epoch)
            and value.baselineSha256 is not None
        )

    def retained_by(self, value: _RegisteredFloor) -> bool:
        """Keep the stream, its history and any registered baseline within one epoch."""
        return (value.streamId, value.epoch, value.firstEpoch) == (
            self.streamId,
            self.epoch,
            self.firstEpoch,
        ) and (self.baselineSha256 is None or value.baselineSha256 == self.baselineSha256)


class _RegistryFloor(_Closed):
    version: Literal[1] = 1
    registryRevision: int = Field(ge=1, le=MAX_SAFE)
    registrySha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    authorities: list[_RegisteredFloor] = Field(max_length=1024)
    transitionId: TransactionId | None = Field(default=None, exclude_if=lambda value: value is None)


def _opened(floor: _RegistryFloor) -> _RegistryFloor:
    """Name every active epoch as open; the caller proved each signed opening."""
    return floor.model_copy(
        update={
            "authorities": [
                value.model_copy(update={"openedEpoch": value.epoch}) for value in floor.authorities
            ]
        }
    )


def _registry_transition_id(
    before_revision: int, before_sha256: str, after_revision: int, after_sha256: str
) -> str:
    """Bind both revisions and exact protected registry digests to the operation."""
    identity = f"{before_revision}:{before_sha256}:{after_revision}:{after_sha256}"
    return str(uuid5(NAMESPACE_URL, f"urn:mycelial:registry-transition:v1:{identity}"))


class _RegistryProof(_Closed):
    """Retain typed, signed revision evidence outside per-authority journal heads."""

    version: Literal[1] = 1
    kind: Literal["operator_registry_revised"] = "operator_registry_revised"
    transactionId: TransactionId
    keyId: KeyId
    beforeRevision: PositiveInt
    beforeSha256: Digest
    afterRevision: PositiveInt
    afterSha256: Digest
    intentSignature: str = Field(max_length=88)
    terminalSignature: str | None = Field(
        default=None, min_length=88, max_length=88, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def validate_transition(self) -> Self:
        """Require strict increase and an exact stable identity."""
        if (
            self.beforeRevision >= self.afterRevision
            or self.transactionId
            != _registry_transition_id(
                self.beforeRevision, self.beforeSha256, self.afterRevision, self.afterSha256
            )
        ):
            raise ValueError("journal_registry_transition_invalid")
        return self

    def matches_floor(self, floor: _RegistryFloor) -> bool:
        """Join the effective revision to its exact immutable proof."""
        return (self.afterRevision, self.afterSha256, self.transactionId) == (
            floor.registryRevision,
            floor.registrySha256,
            floor.transitionId,
        )


@dataclass
class _Ledger:
    registration: AuthorityRegistration
    anchor: _Anchor
    entries: Entries = field(default_factory=Entries)
    transactions: Transactions = field(default_factory=Transactions)
    segments: list[str] = field(default_factory=list)
    scopes: set[Scope] = field(default_factory=set)
    pending_quota: dict[str, tuple[str | None, str | None, str | None]] = field(
        default_factory=dict
    )
    # The checkpoint chain continues from the closed epoch, never from zero.
    checkpoint_base: tuple[int, str] = (0, ZERO_HASH)
    link: EpochLink | None = None
    # The coverage reports of the present epoch, by sequence.
    lost: list[tuple[int, frozenset[Scope]]] = field(default_factory=list)
    archive: StreamArchive | None = None
    # The archived intents that were still open at the end of the last archived epoch.
    carried: int = 0
    # The size of all segments, also the archived ones.
    size: int = 0

    @property
    def held(self) -> int:
        """Count the records that this process holds, which is what the live limit bounds."""
        return self.entries.live + self.carried

    @property
    def first_epoch(self) -> int:
        """Return the first epoch of the linked history held by this ledger."""
        return self.entries[-1].signed.record.identity_epoch if self.entries else self.anchor.epoch


def _epoch(entry: StoredEntry) -> int:
    return entry.signed.record.epoch


def _unsigned(model: BaseModel) -> dict[str, Any]:
    return model.model_dump(mode="json", exclude={"signature"})


class JournalCustodian:
    """Serve bounded authenticated Unix requests with independently anchored receipts."""

    def __init__(self, config: CustodianSettings) -> None:
        """Require separate private custody, an external anchor and operator key registration."""
        self.config = CustodianSettings.model_validate(config.model_dump())
        if os.getuid() != self.config.custodianUid or os.getuid() == 0:
            raise ServiceFault("journal_identity_mismatch", 403)
        storage, anchors = Path(config.storageDirectory), Path(config.anchorDirectory)
        if (
            storage.resolve() == anchors.resolve()
            or storage.resolve().is_relative_to(anchors.resolve())
            or anchors.resolve().is_relative_to(storage.resolve())
        ):
            raise ServiceFault("journal_unavailable")
        self.storage = secure_directory(storage)
        self.anchors = secure_directory(anchors)
        self.baseline_storage = (
            secure_directory(Path(config.baselineDirectory)) if config.baselineDirectory else None
        )
        self.archive = (
            ArchiveDirectory(
                Path(config.archiveDirectory),
                secure_directory(Path(config.archiveDirectory)),
                config.archiveBytes,
            )
            if config.archiveDirectory
            else None
        )
        # Each stream tries its archive one time after a start or a rollover.
        self._unarchived: set[str] = set()
        self._baseline_cache: dict[str, tuple[tuple[int, ...], FencedBaseline]] = {}
        self._closed = False
        self._poisoned = False
        self._listener: socket.socket | None = None
        self._socket_identity: tuple[int, int] | None = None
        # One stream has one linked ledger. Closed epochs stay in it, so a spent
        # identity or a parent record remains visible after a rollover.
        self._ledgers: dict[str, _Ledger] = {}
        self.record_key = read_private_key(Path(config.recordKeyFile))
        self.checkpoint_key = read_private_key(Path(config.checkpointKeyFile))
        if self.record_key.public_key().public_bytes_raw() == (
            self.checkpoint_key.public_key().public_bytes_raw()
        ):
            raise ServiceFault("journal_unavailable")
        self.lock = os.open(
            ".custodian.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=self.storage
        )
        self._regular(self.lock)
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ServiceFault("journal_unavailable") from None
        self._discard_registry_temporary_files()
        self._floor: _RegistryFloor | None = None
        self._registry()

    def _regular(self, descriptor: int) -> os.stat_result:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != self.config.custodianUid
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
        ):
            raise ServiceFault("journal_unavailable")
        return info

    def _read_owned(self, directory: int, name: str, limit: int) -> bytes | None:
        try:
            descriptor = os.open(
                name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
        except FileNotFoundError:
            return None
        try:
            info = self._regular(descriptor)
            if info.st_size > limit:
                raise ServiceFault("journal_unavailable")
            with os.fdopen(descriptor, "rb", closefd=False) as stream:
                value = stream.read(limit + 1)
            if len(value) > limit:
                raise ServiceFault("journal_unavailable")
            return value
        finally:
            os.close(descriptor)

    def _discard_registry_temporary_files(self) -> None:
        """Discard only unpublished registry staging files under the custody lock."""
        removed = False
        with os.scandir(self.anchors) as entries:
            for count, entry in enumerate(entries, start=1):
                if count > MAX_FILES + 1:
                    raise ServiceFault("journal_capacity_exceeded")
                if REGISTRY_TEMP_NAME.fullmatch(entry.name) is None:
                    continue
                descriptor = os.open(
                    entry.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.anchors
                )
                try:
                    self._regular(descriptor)
                    os.unlink(entry.name, dir_fd=self.anchors)
                    removed = True
                finally:
                    os.close(descriptor)
        if removed:
            os.fsync(self.anchors)

    def _atomic(
        self, directory: int, name: str, model: BaseModel, limit: int, *, registry: bool = False
    ) -> None:
        content = canonical(model)
        if len(content) > limit:
            raise ServiceFault("journal_capacity_exceeded")
        existing = self._read_owned(directory, name, limit)
        del existing
        temporary = f".registry-{uuid4().hex}.part" if registry else f".{uuid4()}.part"
        descriptor = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory,
        )
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, name, src_dir_fd=directory, dst_dir_fd=directory)
            os.fsync(directory)
        except BaseException:
            self._poisoned = True
            raise
        finally:
            try:
                os.unlink(temporary, dir_fd=directory)
            except FileNotFoundError:
                pass

    def _usage(self, *, additional_files: int = 0) -> int:
        total, count = 0, additional_files
        for directory in (self.storage, self.anchors):
            with os.scandir(directory) as entries:
                for entry in entries:
                    count += 1
                    if count > MAX_FILES:
                        raise ServiceFault("journal_capacity_exceeded")
                    descriptor = os.open(
                        entry.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
                    )
                    try:
                        total += self._regular(descriptor).st_size
                    finally:
                        os.close(descriptor)
        return total

    def _capacity(
        self,
        additional: int,
        pending_delta: int = 0,
        *,
        additional_records: int = 0,
        additional_files: int = 0,
        reports_delta: int = 0,
    ) -> None:
        ledgers = self._ledgers.values()
        pending = sum(ledger.transactions.unresolved for ledger in ledgers) + pending_delta
        # A full journal must still accept the end of each scope that it covers.
        reports = reports_delta + sum(
            len(self._covered_at(ledger, ledger.anchor.headSequence)[0])
            for ledger in self._ledgers.values()
        )
        records = sum(ledger.held for ledger in self._ledgers.values())
        # A restore reads the complete history of one stream, so custody never exceeds that.
        history = max((len(ledger.entries) for ledger in ledgers), default=0)
        history_bytes = max((ledger.size for ledger in ledgers), default=0)
        reserved = pending * TERMINAL_RESERVE + reports * COVERAGE_LOST_BYTES
        # A terminal can require its own segment. File-producing writes and new
        # reservations must leave room for every remaining terminal.
        file_reserve = pending + reports if additional_files or pending_delta > 0 else 0
        if (
            pending < 0
            or records + additional_records + pending + reports > MAX_RECORDS
            or history + additional_records + pending + reports > MAX_HISTORY_RECORDS
            or history_bytes + additional + reserved > MAX_HISTORY_BYTES
            or (
                self._usage(additional_files=additional_files + file_reserve)
                + additional
                + reserved
                + CHECKPOINT_RESERVE
                > self.config.totalBytes
            )
        ):
            raise ServiceFault("journal_capacity_exceeded")

    def _registry_proof(
        self, registry: OperatorRegistry, name: str, *, terminal: bool
    ) -> _RegistryProof | None:
        raw = self._read_owned(self.anchors, name, REGISTRY_PROOF_BYTES)
        if raw is None:
            return None
        proof = _RegistryProof.model_validate_json(raw)
        keys = {
            key.publicKey
            for authority in registry.authorities
            for key in authority.recordKeys
            if key.keyId == proof.keyId
        }
        if (
            len(keys) != 1
            or canonical(proof) != raw
            or terminal != (proof.terminalSignature is not None)
        ):
            raise ServiceFault("journal_unavailable")
        key = next(iter(keys))
        verify(
            key,
            REGISTRY_INTENT_DOMAIN,
            proof.model_dump(exclude={"intentSignature", "terminalSignature"}),
            proof.intentSignature,
        )
        if proof.terminalSignature is not None:
            verify(
                key,
                REGISTRY_TERMINAL_DOMAIN,
                proof.model_dump(exclude={"terminalSignature"}),
                proof.terminalSignature,
            )
        return proof

    def _check_registry_capacity(
        self, registry: OperatorRegistry, proposed: _RegistryFloor, *, proof_files: int
    ) -> None:
        """Budget the revision and all unopened streams without using terminal reservations."""
        # Only a new revision must also have space for its later openings.
        revised = self._floor is None or proposed.registryRevision > self._floor.registryRevision
        floor_bytes = len(canonical(_opened(proposed) if revised else proposed))
        if floor_bytes > MAX_FRAME:
            raise ServiceFault("journal_capacity_exceeded")
        current_bytes = len(canonical(self._floor)) if self._floor is not None else 0
        additional_bytes = max(0, floor_bytes - current_bytes) + proof_files * REGISTRY_PROOF_BYTES
        records, boundary_files, reports = 0, 0, 0
        for registration in registry.authorities:
            ledger = self._ledgers.get(registration.streamId)
            if ledger is not None:
                if ledger.anchor.epoch != registration.activeEpoch:
                    additional_bytes += EPOCH_LINK_BYTES
                    records += 2
                    boundary_files += 3
                    reports += self._new_reports(ledger, registration)
                continue
            genesis = self._genesis_entry(registration, proposed.registryRevision)
            frame_bytes = len(canonical(genesis)) + 1
            if frame_bytes > min(MAX_FRAME, self.config.segmentBytes):
                raise ServiceFault("journal_capacity_exceeded")
            anchor = _Anchor(
                streamId=registration.streamId,
                epoch=registration.activeEpoch,
                headSequence=genesis.signed.record.sequence,
                headHash=genesis.signed.recordHash,
            )
            additional_bytes += frame_bytes + len(canonical(anchor))
            records += 1
            boundary_files += 2
        # A rollover replaces the old anchor and adds a segment and an anchor. A
        # full last segment can need one more file for the seal.
        additional_files = proof_files + int(self._floor is None) + boundary_files
        if additional_files or additional_bytes:
            self._capacity(
                additional_bytes,
                additional_records=records,
                additional_files=additional_files,
                reports_delta=reports,
            )

    def _commit_registry_floor(self, registry: OperatorRegistry, proposed: _RegistryFloor) -> None:
        """Publish protected revision evidence before processing any request under it."""
        current = self._floor
        if current is None:
            # Preserve original bootstrap semantics and read existing v1 floors.
            self._check_registry_capacity(registry, proposed, proof_files=0)
            self._atomic(self.anchors, "registry-floor.json", proposed, MAX_FRAME, registry=True)
            self._floor = proposed
            return

        pending = self._registry_proof(registry, REGISTRY_INTENT_FILE, terminal=False)
        if current.transitionId is not None:
            terminal = self._registry_proof(
                registry, f"registry-proof-{current.registryRevision}.json", terminal=True
            )
            if terminal is None:
                if pending is None or not pending.matches_floor(current):
                    raise ServiceFault("journal_unavailable")
            elif not terminal.matches_floor(current):
                raise ServiceFault("journal_unavailable")
            elif pending is not None and pending.afterRevision <= current.registryRevision:
                if terminal.model_copy(update={"terminalSignature": None}) != pending:
                    raise ServiceFault("journal_unavailable")
                pending = None

        if pending is None and current.registryRevision == proposed.registryRevision:
            self._check_registry_capacity(registry, current, proof_files=0)
            return
        terminal_file = f"registry-proof-{proposed.registryRevision}.json"
        if self._registry_proof(registry, terminal_file, terminal=True) is not None:
            raise ServiceFault("journal_unavailable")
        new_intent = pending is None
        if pending is None:
            intent = _RegistryProof(
                transactionId=_registry_transition_id(
                    current.registryRevision,
                    current.registrySha256,
                    proposed.registryRevision,
                    proposed.registrySha256,
                ),
                keyId=self.config.recordKeyId,
                beforeRevision=current.registryRevision,
                beforeSha256=current.registrySha256,
                afterRevision=proposed.registryRevision,
                afterSha256=proposed.registrySha256,
                intentSignature="",
            )
            pending = intent.model_copy(
                update={
                    "intentSignature": sign(
                        self.record_key,
                        REGISTRY_INTENT_DOMAIN,
                        intent.model_dump(exclude={"intentSignature", "terminalSignature"}),
                    )
                }
            )
        elif (
            pending.keyId != self.config.recordKeyId
            or (pending.afterRevision, pending.afterSha256)
            != (proposed.registryRevision, proposed.registrySha256)
            or (
                not pending.matches_floor(current)
                and (pending.beforeRevision, pending.beforeSha256)
                != (current.registryRevision, current.registrySha256)
            )
        ):
            raise ServiceFault("journal_unavailable")

        committed = proposed.model_copy(update={"transitionId": pending.transactionId})
        self._check_registry_capacity(registry, committed, proof_files=2 if new_intent else 1)
        if new_intent:
            self._atomic(
                self.anchors, REGISTRY_INTENT_FILE, pending, REGISTRY_PROOF_BYTES, registry=True
            )
        if committed != current:
            self._atomic(self.anchors, "registry-floor.json", committed, MAX_FRAME, registry=True)
            self._floor = committed
        signature = sign(self.record_key, REGISTRY_TERMINAL_DOMAIN, pending)
        terminal = pending.model_copy(update={"terminalSignature": signature})
        self._atomic(self.anchors, terminal_file, terminal, REGISTRY_PROOF_BYTES, registry=True)
        # The protected file can change during these durable writes. A conflicting
        # proposal never obtains an acknowledgement through the earlier snapshot.
        live = OperatorRegistry.model_validate(protected_json(Path(self.config.registryFile)))
        if digest(REGISTRY_DOMAIN, live) != committed.registrySha256:
            raise ServiceFault("journal_unavailable")

    def _registry(self) -> OperatorRegistry:
        """Recheck live revocation/epoch/revision configuration on every RPC."""
        if self._poisoned:
            raise ServiceFault("journal_unavailable")
        if self._usage() > self.config.totalBytes:
            raise ServiceFault("journal_capacity_exceeded")
        registry = OperatorRegistry.model_validate(protected_json(Path(self.config.registryFile)))
        registry_hash = digest(REGISTRY_DOMAIN, registry)
        floors = [
            _RegisteredFloor(
                authorityKind=registration.authorityRef.kind,
                authorityId=registration.authorityRef.id,
                streamId=registration.streamId,
                epoch=registration.activeEpoch,
                baselineSha256=registration.baseline.fileSha256 if registration.baseline else None,
                firstEpoch=registration.firstEpoch,
            )
            for registration in registry.authorities
        ]
        floors.sort(key=lambda value: (value.authorityKind, value.authorityId))
        if len({(value.authorityKind, value.authorityId) for value in floors}) != len(floors):
            raise ServiceFault("journal_unavailable")
        starting = self._floor is None
        if starting:
            raw = self._read_owned(self.anchors, "registry-floor.json", MAX_FRAME)
            if raw is not None:
                self._floor = _RegistryFloor.model_validate_json(raw)
            elif self._usage() > os.fstat(self.lock).st_size or (
                self.archive is not None and self.archive.names()
            ):
                # An absent independent anchor cannot bless surviving old storage.
                raise ServiceFault("journal_unavailable")
        advancing: dict[str, int] = {}
        if self._floor is not None:
            if registry.registryRevision < self._floor.registryRevision:
                raise ServiceFault("journal_unavailable")
            prior = {
                (value.authorityKind, value.authorityId): value for value in self._floor.authorities
            }
            floors = [
                value.model_copy(update={"openedEpoch": known.openedEpoch})
                if (known := prior.get((value.authorityKind, value.authorityId))) is not None
                else value
                for value in floors
            ]
            current = {(value.authorityKind, value.authorityId): value for value in floors}
            if any(
                identity not in current
                or not (
                    value.retained_by(current[identity]) or value.rollover_to(current[identity])
                )
                for identity, value in prior.items()
            ) or any(
                value.firstEpoch is not None and identity not in prior
                for identity, value in current.items()
            ):
                # Epoch rollover/removal needs protected linkage, not a new genesis.
                raise ServiceFault("journal_epoch_mismatch", 403)
            advancing = {
                value.streamId: value.epoch
                for identity, value in prior.items()
                if current[identity].epoch != value.epoch
            }
            if registry.registryRevision == self._floor.registryRevision and floors != (
                self._floor.authorities
            ):
                raise ServiceFault("journal_unavailable")
            if registry.registryRevision == self._floor.registryRevision and registry_hash != (
                self._floor.registrySha256
            ):
                raise ServiceFault("journal_unavailable")
        elif any(value.firstEpoch is not None for value in floors):
            raise ServiceFault("journal_epoch_mismatch", 403)
        for registration in registry.authorities:
            if any(source.uid in {0, self.config.custodianUid} for source in registration.sources):
                raise ServiceFault("journal_identity_mismatch", 403)
            self._private_keys_registered(registration)
            if registration.baseline is not None:
                baseline = self._registered_baseline(registration)
                prior_baseline = (
                    next(
                        (
                            floor.baselineSha256
                            for floor in self._floor.authorities
                            if floor.authorityId == registration.authorityRef.id
                            and floor.authorityKind == registration.authorityRef.kind
                        ),
                        None,
                    )
                    if self._floor
                    else None
                )
                closing = advancing.get(registration.streamId)
                if prior_baseline is None or closing is not None:
                    # The fenced baseline must name the exact final head. A record
                    # appended after the fence refuses the baseline and the rollover. A
                    # release of the fence takes a checkpoint, which refuses it too.
                    raw = self._read_owned(
                        self.anchors,
                        self._prefix(
                            registration.streamId,
                            registration.activeEpoch if closing is None else closing,
                        )
                        + ".anchor.json",
                        CHECKPOINT_RESERVE,
                    )
                    if raw is None:
                        raise ServiceFault("journal_unavailable")
                    anchor = _Anchor.model_validate_json(raw)
                    if (
                        baseline.manifest.headSequence != anchor.headSequence
                        or baseline.manifest.headHash != anchor.headHash
                        or baseline.manifest.checkpointRevision > anchor.checkpointRevision
                        or (
                            closing is not None
                            and registration.closingCheckpointRevision != anchor.checkpointRevision
                        )
                    ):
                        raise ServiceFault("journal_unavailable")
        # Restore anchored reservations before charging new registry evidence.
        # A pending floor can already name an authority without a published stream.
        if self._floor is not None:
            previous_streams = {value.streamId for value in self._floor.authorities}
            for registration in registry.authorities:
                key = registration.streamId
                if key in previous_streams and key not in self._ledgers:
                    self._load(registration, self._floor.registryRevision, allow_genesis=False)
        for registration in registry.authorities:
            if registration.streamId in advancing:
                # Refuse a wrong list before the protected floor names the new epoch.
                self._aborted(self._ledgers[registration.streamId], registration.abortedIntents)
        updated = _RegistryFloor(
            registryRevision=registry.registryRevision,
            registrySha256=registry_hash,
            authorities=floors,
        )
        self._commit_registry_floor(registry, updated)
        for registration in registry.authorities:
            key = registration.streamId
            if key not in self._ledgers:
                self._load(registration, registry.registryRevision, allow_genesis=True)
            self._ledgers[key].registration = registration
            if self._ledgers[key].anchor.epoch != registration.activeEpoch:
                self._roll_over(self._ledgers[key], registry.registryRevision)
            self._registration_floor(self._ledgers[key])
            self._validate_baseline_head(self._ledgers[key])
        self._record_openings()
        for registration in registry.authorities:
            if registration.streamId in self._unarchived:
                self._unarchived.discard(registration.streamId)
                self._archive_closed(registration, registry.registryRevision)
        self._capacity(0)
        if starting:
            # A prior process can exit after renaming an anchor, before its
            # directory sync. Finish that durability check before serving RPCs.
            os.fsync(self.anchors)
        return registry

    def _record_openings(self) -> None:
        """Remember each open epoch, so that lost files can never look like a new epoch."""
        if self._floor is None:
            raise ServiceFault("journal_unavailable")
        opened = _opened(self._floor)
        if opened == self._floor:
            return
        content = len(canonical(opened))
        if content > MAX_FRAME:
            return
        try:
            self._capacity(content - len(canonical(self._floor)))
        except ServiceFault:
            # Each new revision reserves this space. Only the full storage of an older
            # version has none, and it must still accept its remaining terminals.
            return
        self._atomic(self.anchors, "registry-floor.json", opened, MAX_FRAME, registry=True)
        self._floor = opened

    def _registered_baseline(self, registration: AuthorityRegistration) -> FencedBaseline:
        """Validate exact operator-pinned bytes under a separate finite storage budget."""
        pinned = registration.baseline
        if pinned is None or self.baseline_storage is None or self.config.baselineDirectory is None:
            raise ServiceFault("journal_unavailable")
        total, files = 0, 0
        with os.scandir(self.baseline_storage) as entries:
            for entry in entries:
                files += 1
                if (
                    files > 1024
                    or re.fullmatch(r"[0-9a-f]{64}\.baseline\.jsonl", entry.name) is None
                ):
                    raise ServiceFault("journal_capacity_exceeded")
                descriptor = os.open(
                    entry.name,
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                    dir_fd=self.baseline_storage,
                )
                try:
                    total += self._regular(descriptor).st_size
                finally:
                    os.close(descriptor)
        if total > self.config.baselineBytes:
            raise ServiceFault("journal_capacity_exceeded")
        name = pinned.fileSha256 + ".baseline.jsonl"
        descriptor = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.baseline_storage
        )
        try:
            info = self._regular(descriptor)
            identity = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        finally:
            os.close(descriptor)
        cached = self._baseline_cache.get(pinned.fileSha256)
        if cached is None or cached[0] != identity:
            baseline = read_fenced_baseline(Path(self.config.baselineDirectory) / name)
            if len(self._baseline_cache) >= 1024:
                self._baseline_cache.clear()
            self._baseline_cache[pinned.fileSha256] = (identity, baseline)
        else:
            baseline = cached[1]
        # The file cache authenticates bytes, not newly supplied registration
        # metadata. Check every live registry revision before advancing its floor.
        if (
            baseline.file_sha256 != pinned.fileSha256
            or baseline.manifest != pinned.manifest
            or info.st_size != pinned.fileBytes
        ):
            raise ServiceFault("journal_unavailable")
        return baseline

    def _validate_baseline_head(self, ledger: _Ledger) -> None:
        """Join the baseline to retained history without discarding unresolved intents."""
        if ledger.registration.baseline is None:
            return
        manifest = self._registered_baseline(ledger.registration).manifest
        if (
            not 1 <= manifest.headSequence <= ledger.anchor.headSequence
            or ledger.entries.hash_at(manifest.headSequence) != manifest.headHash
        ):
            raise ServiceFault("journal_unavailable")
        if ledger.link is not None and (
            ledger.link.baselineHash != ledger.registration.baseline.fileSha256
        ):
            raise ServiceFault("journal_unavailable")

    @staticmethod
    def _aborted(ledger: _Ledger, hashes: list[str]) -> set[str]:
        """Name the transactions that a seal of this epoch may settle as never committed."""
        try:
            return aborted_transactions(
                hashes,
                ledger.anchor.epoch,
                (tx.intent.signed for _, tx in ledger.transactions.open()),
            )
        except ValueError:
            raise ServiceFault("journal_unavailable") from None

    def _roll_over(self, ledger: _Ledger, registry_revision: int) -> None:
        """Seal the closed epoch, then open the next one from its registered baseline.

        The protected floor already names the new epoch, and no request is served
        before both signed boundary records are durable. A restart continues after
        the last durable one. Unresolved intents stay in the linked ledger with
        their terminal reservation, except the ones that the operator proved to be
        rolled back. A seal is no evidence of the outcome of the others.
        """
        registration = ledger.registration
        if registration.baseline is None or registration.activeEpoch != ledger.anchor.epoch + 1:
            raise ServiceFault("journal_epoch_mismatch", 403)
        manifest = registration.baseline.manifest
        sealed = ledger.entries[-1].signed.record.data
        head = ledger.anchor.headSequence - int(isinstance(sealed, EpochSealData))
        aborted = self._aborted(ledger, registration.abortedIntents)
        link = EpochLink(
            baselineHash=registration.baseline.fileSha256,
            baselineHeadSequence=manifest.headSequence,
            schemaRevision=manifest.schemaRevision,
            tableSetVersion=manifest.tableSetVersion,
            unresolvedCount=ledger.transactions.unresolved - len(aborted),
            closedGaps=registration.closedGaps,
            coverage=registration.coverage,
        )
        if (
            manifest.headSequence != head
            or ledger.entries.hash_at(head) != manifest.headHash
            or (
                isinstance(sealed, EpochSealData)
                and (sealed.link, sealed.abortedIntents) != (link, registration.abortedIntents)
            )
        ):
            raise ServiceFault("journal_unavailable")
        self._capacity(
            EPOCH_LINK_BYTES,
            additional_records=2,
            additional_files=3,
            reports_delta=self._new_reports(ledger, registration),
        )
        try:
            if not isinstance(sealed, EpochSealData):
                checkpoint = ledger.anchor.checkpoint
                sealed = EpochSealData(
                    registryRevision=registry_revision,
                    attestedBaselineHash=checkpoint.baselineHash if checkpoint else None,
                    link=link,
                    abortedIntents=registration.abortedIntents,
                )
                self._append(ledger, self._boundary(ledger, sealed), pending_delta=0)
            self._start_epoch(ledger, ledger.anchor.epoch + 1)
            # The opening repeats the revision of its seal, also after a restart
            # under a later registry revision.
            opening = EpochOpenData(registryRevision=sealed.registryRevision, link=link)
            self._append(ledger, self._boundary(ledger, opening), pending_delta=0)
            self._unarchived.add(registration.streamId)
        except BaseException:
            self._poisoned = True
            raise

    @staticmethod
    def _start_epoch(ledger: _Ledger, epoch: int) -> None:
        """Use new segments and a new anchor; continue the sequence and checkpoint floors."""
        ledger.checkpoint_base = (ledger.anchor.checkpointRevision, ledger.anchor.checkpointHash)
        ledger.anchor = ledger.anchor.model_copy(update={"epoch": epoch, "checkpoint": None})
        ledger.segments = []

    def _boundary(self, ledger: _Ledger, data: CustodyData) -> StoredEntry:
        first, epoch = ledger.first_epoch, ledger.anchor.epoch
        return self._entry(
            JournalRecord(
                authorityRef=ledger.registration.authorityRef,
                streamId=ledger.registration.streamId,
                epoch=epoch,
                sequence=ledger.anchor.headSequence + 1,
                previousHash=ledger.anchor.headHash,
                keyId=self.config.recordKeyId,
                transactionId=None,
                producerServiceId=None,
                producerKeyId=None,
                phase=data.kind,
                scopes=[],
                entities=[],
                bindingSha256=digest(RECORD_DOMAIN, data),
                firstEpoch=first if first != epoch else None,
                data=data,
            )
        )

    def _private_keys_registered(self, registration: AuthorityRegistration) -> None:
        for key_id, private, keys in (
            (self.config.recordKeyId, self.record_key, registration.recordKeys),
            (self.config.checkpointKeyId, self.checkpoint_key, registration.checkpointKeys),
        ):
            expected = base64.b64encode(private.public_key().public_bytes_raw()).decode()
            if not any(
                key.keyId == key_id and key.publicKey == expected and key.state == "active"
                for key in keys
            ):
                raise ServiceFault("journal_unavailable")

    @staticmethod
    def _prefix(stream: str, epoch: int) -> str:
        return f"{stream}.{epoch}"

    def _anchor_name(self, ledger: _Ledger) -> str:
        return self._prefix(ledger.registration.streamId, ledger.anchor.epoch) + ".anchor.json"

    def _verify_entry(self, ledger: _Ledger, entry: StoredEntry) -> None:
        signed, record = entry.signed, entry.signed.record
        expected_sequence = len(ledger.entries) + 1
        previous = ledger.entries.hash_at(len(ledger.entries)) if ledger.entries else ZERO_HASH
        registration = ledger.registration
        if (
            record.authorityRef != registration.authorityRef
            or record.streamId != registration.streamId
            or record.epoch != ledger.anchor.epoch
            or record.sequence != expected_sequence
            or record.previousHash != previous
            or signed.recordHash != digest(RECORD_DOMAIN, record)
        ):
            raise ServiceFault("journal_unavailable")
        key = next((key for key in registration.recordKeys if key.keyId == record.keyId), None)
        if key is None:
            raise ServiceFault("journal_unavailable")
        # Revoked historical keys authenticate only this exact externally anchored
        # prefix. Fresh appends require an active separately registered private key.
        verify(key.publicKey, RECORD_DOMAIN, record, signed.signature)
        try:
            validate_epoch_step(
                record, ledger.entries[-1].signed.record if ledger.entries else None
            )
        except ValueError:
            raise ServiceFault("journal_unavailable") from None
        if isinstance(record.data, CustodyData):
            if entry.receipt or record.bindingSha256 != digest(RECORD_DOMAIN, record.data):
                raise ServiceFault("journal_unavailable")
            if isinstance(record.data, CoverageLostData) and not (
                set(record.data.scopes) <= self._covered_at(ledger, record.sequence - 1)[0]
            ):
                raise ServiceFault("journal_unavailable")
            if isinstance(record.data, EpochSealData):
                self._aborted(ledger, record.data.abortedIntents)
            return
        receipt = entry.receipt
        if receipt is None or record.transactionId is None:
            raise ServiceFault("journal_unavailable")
        verify(key.publicKey, RECEIPT_DOMAIN, _unsigned(receipt), receipt.signature)
        if (
            receipt.authorityRef != record.authorityRef
            or receipt.streamId != record.streamId
            or receipt.epoch != record.epoch
            or receipt.phase != record.phase
            or receipt.sequence != record.sequence
            or receipt.recordHash != signed.recordHash
            or receipt.bindingSha256 != record.bindingSha256
            or receipt.completionSha256 != authority_completion_hash(record.data)
            or receipt.keyId != record.keyId
            or receipt.transactionId != record.transactionId
        ):
            raise ServiceFault("journal_unavailable")
        self._record_removal_parents(ledger, record)
        self._action_change_parent(ledger, record)
        if record.phase == "intent":
            if (
                not isinstance(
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
                )
                or record.data.transactionId != record.transactionId
                or record.data.bindingSha256 != record.bindingSha256
                or record.data.scopes != record.scopes
                or record.data.entities != record.entities
                or record.transactionId in ledger.transactions
            ):
                raise ServiceFault("journal_unavailable")
            if isinstance(record.data, CollectionPlanIntent) and record.transactionId != (
                collection_transaction_id(record.authorityRef, record.data.inputs.contentId)
            ):
                raise ServiceFault("journal_unavailable")
            if isinstance(
                record.data, AllocationPlanIntent
            ) and record.transactionId != allocation_transaction_id(
                record.authorityRef,
                record.data.inputs.goalId,
                record.data.inputs.requesterAgentId,
                record.data.inputs.requestId,
            ):
                raise ServiceFault("journal_unavailable")
            if isinstance(record.data, AllocationPlanIntent):
                self._allocation_parent(ledger, record.data, record)
            if isinstance(record.data, AccountingChangeIntent):
                try:
                    validate_limit_parent(
                        record,
                        (tx.intent.signed for _, tx in ledger.transactions.open()),
                        # Only an allocation before-state has a parent in this history.
                        ledger.transactions.terminals_naming(before.allocationId)
                        if isinstance(before := record.data.plan.before, AllocationLimitsState)
                        else (),
                    )
                except ValueError:
                    raise ServiceFault("journal_conflict", 409) from None
            if isinstance(record.data, OriginalRetentionFloorIntent) and (
                record.transactionId
                != retention_floor_transaction_id(
                    record.authorityRef, record.data.floor.operationId
                )
                or record.entities
                != [EntityRef(family="retention_policy", id=record.authorityRef.id)]
            ):
                raise ServiceFault("journal_unavailable")
            if isinstance(record.data, AllocationClaimCloseIntent):
                if record.transactionId != allocation_close_transaction_id(
                    record.authorityRef, record.data.closure.allocationId
                ):
                    raise ServiceFault("journal_unavailable")
                self._closure_issue(ledger, record.data.closure, record)
            if isinstance(record.data, AllocationClaimIntent):
                if record.transactionId != allocation_claim_transaction_id(
                    record.authorityRef, record.data.claim.allocationId
                ):
                    raise ServiceFault("journal_unavailable")
                self._claim_issue(ledger, record.data.claim, record)
            if isinstance(record.data, DerivedCollectionPlanIntent):
                if record.transactionId != derived_collection_transaction_id(
                    record.authorityRef, record.data.inputs.contentId
                ):
                    raise ServiceFault("journal_unavailable")
                self._derived_parents(ledger, record.data, record)
            if isinstance(record.data, TaskDerivationPlanIntent):
                if record.transactionId != task_derivation_transaction_id(
                    record.authorityRef, record.data.inputs.contentId
                ):
                    raise ServiceFault("journal_unavailable")
                self._derived_parents(ledger, record.data, record)
            if isinstance(record.data, FileCollectionPlanIntent):
                if record.transactionId != file_collection_transaction_id(
                    record.authorityRef, record.data.inputs.contentId
                ):
                    raise ServiceFault("journal_unavailable")
            if isinstance(record.data, FileStagingIntent):
                self._file_staging_parent(
                    ledger, record.data.stagingPlan, record.producerServiceId, record.producerKeyId
                )
            if isinstance(record.data, COLLECTION_INTENTS):
                self._captured_task_parent(ledger, record)
                self._collection_target(ledger, record)
            if isinstance(record.data, AllocationObservationIntent):
                if record.transactionId != allocation_observation_transaction_id(
                    record.authorityRef, record.data.observation.allocationId
                ):
                    raise ServiceFault("journal_unavailable")
                self._observation_parents(ledger, record)
            if isinstance(record.data, WorkerCheckpointIntent):
                self._checkpoint_parent(
                    ledger,
                    record.data.checkpoint,
                    record.producerServiceId,
                    record.producerKeyId,
                    record.sequence,
                )
            if isinstance(record.data, WorkerStopIntents):
                self._stop_parent(
                    ledger, record.data.stopping, record.producerServiceId, record.producerKeyId
                )
            if isinstance(record.data, WorkerSessionReplacementIntent):
                self._session_parent(
                    ledger, record.data.replacement, record.producerServiceId, record.producerKeyId
                )
                self._session_target(ledger, record.data)
            if isinstance(record.data, WorkerLaunchIntent):
                self._launch_target(ledger, record.data)
            if isinstance(record.data, SessionChangeIntent):
                self._session_chain(
                    ledger, record.data.plan, None, record.producerServiceId, record.producerKeyId
                )
            if isinstance(record.data, DeliveryChangeIntent):
                self._delivery_parent(
                    ledger, record.data.plan, record.producerServiceId, record.producerKeyId
                )
            if isinstance(record.data, TaskAcceptanceIntent):
                self._acceptance_target(ledger, record.data)
            if isinstance(record.data, AllocationTaskIntent):
                self._task_parent(ledger, record.data.reconciliation, record)
            return
        if record.phase != "commit" or not isinstance(record.data, CAPSULE_TYPES):
            raise ServiceFault("journal_unavailable")
        transaction = ledger.transactions.get(record.transactionId)
        if transaction is None or transaction.terminal is not None:
            raise ServiceFault("journal_unavailable")
        intent = transaction.intent.signed
        if (
            record.data.intentHash != intent.recordHash
            or record.data.transition_binding() != intent.record.bindingSha256
            or record.bindingSha256 != intent.record.bindingSha256
            or record.scopes != intent.record.scopes
            or record.entities != intent.record.entities
            or record.producerServiceId != intent.record.producerServiceId
            or record.producerKeyId != intent.record.producerKeyId
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, AccountingChangeIntent) != isinstance(
            record.data, AccountingChangeCapsule
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, ChildChangeIntent) != isinstance(
            record.data, ChildChangeCapsule
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, SessionChangeIntent) != isinstance(
            record.data, SessionChangeCapsule
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(record.data, SessionChangeCapsule):
            self._session_chain(
                ledger,
                record.data.plan,
                record.data.after,
                record.producerServiceId,
                record.producerKeyId,
            )
        if isinstance(intent.record.data, DeliveryChangeIntent) != isinstance(
            record.data, DeliveryChangeCapsule
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(record.data, DeliveryChangeCapsule):
            self._delivery_parent(
                ledger, record.data.plan, record.producerServiceId, record.producerKeyId
            )
        if isinstance(intent.record.data, ActionChangeIntent) != isinstance(
            record.data, ActionChangeCapsule
        ):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, WorkerCheckpointIntent):
            if not isinstance(record.data, WorkerCheckpointCreatedCapsule) or (
                record.data.plan() != intent.record.data.checkpoint
            ):
                raise ServiceFault("journal_unavailable")
            self._checkpoint_parent(
                ledger,
                record.data.plan(),
                record.producerServiceId,
                record.producerKeyId,
                intent.record.sequence,
            )
        elif isinstance(record.data, WorkerCheckpointCreatedCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(record.data, WorkerCheckpointStateRemovedCapsule):
            # Its intent is the generic deletion IntentRequest, never a typed plan.
            if type(intent.record.data) is not IntentRequest:
                raise ServiceFault("journal_unavailable")
            self._checkpoint_removal_parent(
                ledger, record.data, record.producerServiceId, record.producerKeyId
            )
        if isinstance(record.data, WorkerCheckpointQuarantinedCapsule):
            if type(intent.record.data) is not IntentRequest:
                raise ServiceFault("journal_unavailable")
            self._checkpoint_quarantine_parent(
                ledger, record.data, record.producerServiceId, record.producerKeyId
            )
        if isinstance(intent.record.data, WorkerStopIntents):
            if (
                not isinstance(record.data, WorkerStoppedCapsules)
                or record.data.plan() != intent.record.data.stopping
            ):
                raise ServiceFault("journal_unavailable")
            self._stop_parent(
                ledger, record.data.plan(), record.producerServiceId, record.producerKeyId
            )
        elif isinstance(record.data, WorkerStoppedCapsules):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, WorkerSessionReplacementIntent):
            if not isinstance(record.data, WorkerSessionReplacedCapsule) or (
                record.data.plan() != intent.record.data.replacement
            ):
                raise ServiceFault("journal_unavailable")
            self._session_parent(
                ledger, record.data.plan(), record.producerServiceId, record.producerKeyId
            )
        elif isinstance(record.data, WorkerSessionReplacedCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, WorkerLaunchIntent):
            if not isinstance(record.data, WorkerLaunchClaimedCapsule) or (
                record.data.plan() != intent.record.data.launch
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, WorkerLaunchClaimedCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, TaskAcceptanceIntent):
            if not isinstance(record.data, TaskAcceptedCapsules) or (
                record.data.plan() != intent.record.data.acceptance
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, TaskAcceptedCapsules):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, AllocationTaskIntent):
            if record.data != intent.record.data.reconciliation.model_copy(
                update={"intentHash": intent.recordHash}
            ):
                raise ServiceFault("journal_unavailable")
            self._task_parent(ledger, intent.record.data.reconciliation, record)
        elif isinstance(record.data, AllocationTaskReconciledCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, CollectionPlanIntent):
            planned = intent.record.data
            if record.data != collection_capsule(
                planned.inputs, planned.collectionPlan, intent.recordHash
            ):
                raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, FirstRetentionBoundIntent):
            if not isinstance(record.data, FirstRetentionBoundCapsule) or (
                record.data.boundPlan != intent.record.data.boundPlan
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, FirstRetentionBoundCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, RecordRemovalIntent):
            if not isinstance(record.data, RecordLocalRemovedCapsule) or (
                record.data.removalPlan != intent.record.data.removalPlan
            ):
                raise ServiceFault("journal_conflict", 409)
        elif isinstance(record.data, RecordLocalRemovedCapsule):
            raise ServiceFault("journal_conflict", 409)
        if isinstance(intent.record.data, ReceivedCollectionIntent):
            if not isinstance(record.data, ReceivedCollectionCompletionCapsule) or (
                record.data.collectionPlan != intent.record.data.collectionPlan
            ):
                raise ServiceFault("journal_unavailable")
            self._received_completion(ledger, record.data, intent)
        elif isinstance(record.data, ReceivedCollectionCompletionCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, FileStagingIntent):
            if (
                not isinstance(record.data, FileStagingCompletionCapsule)
                or record.data.stagingPlan != intent.record.data.stagingPlan
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, FileStagingCompletionCapsule):
            raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, AllocationPlanIntent):
            allocation = intent.record.data
            if record.data != allocation_capsule(
                allocation.inputs, allocation.allocationPlan, intent.recordHash
            ):
                raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, OriginalRetentionFloorIntent) and record.data != (
            intent.record.data.floor.model_copy(update={"intentHash": intent.recordHash})
        ):
            raise ServiceFault("journal_unavailable")

        if isinstance(intent.record.data, AllocationClaimCloseIntent):
            if record.data != intent.record.data.closure.model_copy(
                update={"intentHash": intent.recordHash}
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, AllocationClaimClosedCapsule):
            raise ServiceFault("journal_unavailable")

        if isinstance(intent.record.data, AllocationClaimIntent):
            if record.data != intent.record.data.claim.model_copy(
                update={"intentHash": intent.recordHash}
            ):
                raise ServiceFault("journal_unavailable")
        elif isinstance(record.data, AllocationClaimedCapsule):
            raise ServiceFault("journal_unavailable")

        if isinstance(intent.record.data, DerivedCollectionPlanIntent):
            planned_derived = intent.record.data
            if record.data != derived_collection_capsule(
                planned_derived.inputs, planned_derived.collectionPlan, intent.recordHash
            ):
                raise ServiceFault("journal_unavailable")
        if isinstance(intent.record.data, TaskDerivationPlanIntent):
            planned_task = intent.record.data
            if record.data != task_derivation_capsule(
                planned_task.inputs, planned_task.collectionPlan, intent.recordHash
            ):
                raise ServiceFault("journal_unavailable")

        if isinstance(intent.record.data, FileCollectionPlanIntent):
            planned_file = intent.record.data
            if not isinstance(record.data, FileCollectionCompletionCapsule):
                raise ServiceFault("journal_unavailable")
            try:
                validate_file_completion(
                    planned_file.inputs, planned_file.collectionPlan, record.data, intent.recordHash
                )
            except ValueError:
                raise ServiceFault("journal_unavailable") from None
        elif isinstance(record.data, FileCollectionCompletionCapsule):
            raise ServiceFault("journal_unavailable")

        if isinstance(intent.record.data, AllocationObservationIntent):
            if record.data != intent.record.data.observation.model_copy(
                update={"intentHash": intent.recordHash}
            ):
                raise ServiceFault("journal_unavailable")
        elif record.data.kind == "allocation_observed":
            raise ServiceFault("journal_unavailable")

    @staticmethod
    def _observation_parents(ledger: _Ledger, record: JournalRecord) -> None:
        """Require the exact issued or claimed state before a first decision."""
        planned = record.data
        if not isinstance(planned, AllocationObservationIntent):
            raise ServiceFault("journal_unavailable")
        observation = planned.observation
        issue = ledger.transactions.get(
            allocation_transaction_id(
                record.authorityRef,
                observation.goalId,
                observation.requesterAgentId,
                observation.requestId,
            )
        )
        claim = ledger.transactions.get(
            allocation_claim_transaction_id(record.authorityRef, observation.allocationId)
        )
        if (
            issue is None
            or issue.terminal is None
            or not isinstance(issue.intent.signed.record.data, AllocationPlanIntent)
            or allocation_close_transaction_id(record.authorityRef, observation.allocationId)
            in ledger.transactions
        ):
            raise ServiceFault("journal_conflict", 409)
        claim_record = None
        if claim is not None:
            if claim.terminal is None or not isinstance(
                claim.intent.signed.record.data, AllocationClaimIntent
            ):
                raise ServiceFault("journal_conflict", 409)
            claim_record = claim.terminal.signed.record
        try:
            require_no_pending_limits(
                (tx.intent.signed for _, tx in ledger.transactions.open()),
                observation.allocationId,
            )
            limits = latest_limit_state(
                ledger.transactions.terminals_naming(observation.allocationId),
                observation.allocationId,
            )
            validate_allocation_observation_records(
                observation, issue.terminal.signed.record, claim_record, record, limits
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _task_parent(
        ledger: _Ledger, capsule: AllocationTaskReconciledCapsule, record: JournalRecord
    ) -> None:
        """Require the current committed task-accounting head, not a historical fork."""
        heads = [
            signed
            for signed in ledger.transactions.terminals_naming(capsule.allocationId)
            if isinstance(
                signed.record.data, (AllocationObservedCapsule, AllocationTaskReconciledCapsule)
            )
            and signed.record.data.allocationId == capsule.allocationId
        ]
        if not heads:
            raise ServiceFault("journal_conflict", 409)
        parent = max(heads, key=lambda item: item.record.sequence)
        data = parent.record.data
        if (
            not isinstance(data, (AllocationObservedCapsule, AllocationTaskReconciledCapsule))
            or parent.recordHash != capsule.previousRecordHash
            or parent.record.transactionId != capsule.previousTransactionId
            or parent.record.producerServiceId != record.producerServiceId
            or parent.record.producerKeyId != record.producerKeyId
        ):
            raise ServiceFault("journal_conflict", 409)
        try:
            require_no_pending_limits(
                (tx.intent.signed for _, tx in ledger.transactions.open()),
                capsule.allocationId,
            )
            limits = latest_limit_state(
                ledger.transactions.terminals_naming(capsule.allocationId), capsule.allocationId
            )
            if limits is not None and limits.anchorRecordHash != parent.recordHash:
                limits = None
            validate_allocation_task_parent(capsule, data, limits)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _collection_target(ledger: _Ledger, record: JournalRecord) -> None:
        """Deny switching phase to manufacture a fresh first clock for the same target."""
        if not isinstance(record.data, COLLECTION_INTENTS):
            raise ServiceFault("journal_unavailable")
        target = record.data.inputs.contentId
        identifiers = (
            collection_transaction_id(record.authorityRef, target),
            derived_collection_transaction_id(record.authorityRef, target),
            file_collection_transaction_id(record.authorityRef, target),
            task_derivation_transaction_id(record.authorityRef, target),
            received_collection_transaction_id(record.authorityRef, target),
        )
        if any(identifier in ledger.transactions for identifier in identifiers):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _record_removal_parents(ledger: _Ledger, record: JournalRecord) -> None:
        """Require prior first intent and exact first terminals for removal."""
        data = record.data
        if not isinstance(data, (RecordRemovalIntent, RecordLocalRemovedCapsule)):
            return
        if isinstance(data, RecordRemovalIntent):
            refs: list[tuple[RetentionRecordRef, RemovedRecordPart | None]] = [
                (data.removalPlan.firstBoundPlan.recordRef, None)
            ]
        else:
            refs = [(part.firstBound.boundPlan.recordRef, part) for part in data.parts]
        for ref, part in refs:
            first = ledger.transactions.get(
                first_retention_transaction_id(record.authorityRef, ref)
            )
            if first is None:
                raise ServiceFault("journal_conflict", 409)
            try:
                validate_record_removal_parent(
                    record,
                    first.intent.signed,
                    first.terminal.signed if first.terminal is not None else None,
                    part,
                )
            except ValueError:
                raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _captured_task_parent(ledger: _Ledger, record: JournalRecord) -> None:
        """Require exact prior signed input capture for the explicit captured-parent subtype."""
        if not isinstance(record.data, (TaskDerivationPlanIntent, ReceivedCollectionIntent)):
            return
        parent = record.data.collectionPlan.taskParent
        if not isinstance(parent, CapturedTaskInputParent):
            return
        prior = ledger.transactions.get(
            first_retention_transaction_id(record.authorityRef, parent.firstBoundRef)
        )
        if prior is None or prior.terminal is None:
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_captured_task_parent(
                parent, prior.intent.signed, prior.terminal.signed, record
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _derived_parents(
        ledger: _Ledger,
        planned: DerivedCollectionPlanIntent | TaskDerivationPlanIntent,
        record: JournalRecord,
    ) -> None:
        """Require committed captured local originals and every earlier signed policy floor.

        A task derivation's explicit sources follow the same rule. Its observed
        task parent has no ledger record and is deliberately not joined here.
        """
        JournalCustodian._captured_task_parent(ledger, record)
        floors = ledger.transactions.retention_floors()
        parents: list[JournalRecord] = []
        for binding in planned.collectionPlan.sourceBindings:
            parent = (
                ledger.transactions.get(
                    collection_transaction_id(record.authorityRef, binding.contentId)
                )
                or ledger.transactions.get(
                    file_collection_transaction_id(record.authorityRef, binding.contentId)
                )
                or ledger.transactions.get(
                    derived_collection_transaction_id(record.authorityRef, binding.contentId)
                )
                or ledger.transactions.get(
                    task_derivation_transaction_id(record.authorityRef, binding.contentId)
                )
                or ledger.transactions.get(
                    received_collection_transaction_id(record.authorityRef, binding.contentId)
                )
            )
            removed = any(
                isinstance(signed.record.data, DeletionRemovalCapsule)
                and signed.record.data.contentId == binding.contentId
                for signed in ledger.transactions.terminals_naming(binding.contentId)
            )
            if parent is None or parent.terminal is None or removed:
                raise ServiceFault("journal_conflict", 409)
            try:
                if isinstance(parent.intent.signed.record.data, ReceivedCollectionIntent):
                    completion = parent.terminal.signed.record.data
                    if not isinstance(completion, ReceivedCollectionCompletionCapsule):
                        raise ServiceFault("journal_conflict", 409)
                    validate_received_parent_record(
                        binding, parent.intent.signed.record, completion, record
                    )
                else:
                    validate_derived_parent_record(
                        binding, parent.intent.signed.record, record, floors
                    )
                parents.append(parent.intent.signed.record)
            except ValueError:
                raise ServiceFault("journal_conflict", 409) from None
        try:
            validate_transitive_ancestry(planned, record.authorityRef, parents)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _claim_issue(
        ledger: _Ledger, claim: AllocationClaimedCapsule, record: JournalRecord
    ) -> None:
        """Require committed first issuance, exact provider and original producer pins."""
        if (
            allocation_close_transaction_id(record.authorityRef, claim.allocationId)
            in ledger.transactions
            or allocation_observation_transaction_id(record.authorityRef, claim.allocationId)
            in ledger.transactions
        ):
            raise ServiceFault("journal_conflict", 409)
        transaction = ledger.transactions.get(
            allocation_transaction_id(
                record.authorityRef, claim.goalId, claim.requesterAgentId, claim.requestId
            )
        )
        if transaction is None or transaction.terminal is None:
            raise ServiceFault("journal_conflict", 409)
        issue_record = transaction.terminal.signed.record
        if not isinstance(issue_record.data, AllocationIssuedCapsule) or (
            issue_record.producerServiceId != record.producerServiceId
            or issue_record.producerKeyId != record.producerKeyId
            or not isinstance(transaction.intent.signed.record.data, AllocationPlanIntent)
        ):
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_allocation_claim_issue(claim, issue_record.data)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _allocation_parent(
        ledger: _Ledger, allocation: AllocationPlanIntent, record: JournalRecord
    ) -> None:
        """Require the child's signed observation link to name the exact accepted parent."""
        plan = allocation.allocationPlan
        if not isinstance(plan, RecoverableAllocationIssuePlan) or plan.replayFacts.parent is None:
            return
        parent = plan.replayFacts.parent
        transaction = ledger.transactions.get(
            allocation_observation_transaction_id(record.authorityRef, parent.allocationId)
        )
        if transaction is None or transaction.terminal is None:
            raise ServiceFault("journal_conflict", 409)
        try:
            require_no_pending_limits(
                (tx.intent.signed for _, tx in ledger.transactions.open()),
                parent.allocationId,
            )
            validate_allocation_parent(allocation, record, transaction.terminal.signed)
            limits = latest_limit_state(
                ledger.transactions.terminals_naming(parent.allocationId), parent.allocationId
            )
            if limits is not None:
                require_inherited_limits(limits.numericLimits, plan.replayFacts.numericLimits)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _closure_issue(
        ledger: _Ledger, closure: AllocationClaimClosedCapsule, record: JournalRecord
    ) -> None:
        """Require an earlier committed first issuance by the same pinned producer."""
        if (
            allocation_claim_transaction_id(record.authorityRef, closure.allocationId)
            in ledger.transactions
            or allocation_observation_transaction_id(record.authorityRef, closure.allocationId)
            in ledger.transactions
        ):
            raise ServiceFault("journal_conflict", 409)
        transaction = ledger.transactions.get(
            allocation_transaction_id(
                record.authorityRef, closure.goalId, closure.requesterAgentId, closure.requestId
            )
        )
        if transaction is None or transaction.terminal is None:
            raise ServiceFault("journal_conflict", 409)
        issue_record = transaction.terminal.signed.record
        if not isinstance(issue_record.data, AllocationIssuedCapsule) or (
            issue_record.producerServiceId != record.producerServiceId
            or issue_record.producerKeyId != record.producerKeyId
            or not isinstance(transaction.intent.signed.record.data, AllocationPlanIntent)
        ):
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_allocation_close_issue(closure, issue_record.data)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _remember(ledger: _Ledger, entry: StoredEntry) -> None:
        record = entry.signed.record
        ledger.entries.append(entry)
        ledger.scopes.update(record.scopes)
        if isinstance(record.data, CoverageLostData):
            ledger.lost.append((record.sequence, frozenset(record.data.scopes)))
        if isinstance(record.data, EpochOpenData):
            ledger.link = record.data.link
            ledger.lost = []
            sealed = ledger.entries[-2].signed.record.data if len(ledger.entries) > 1 else None
            if isinstance(sealed, EpochSealData):
                # The source kept nothing of these, so a later attempt may use the same
                # stable identity with a new intent. The checkpoints of the closed
                # epoch still count them.
                hashes = set(sealed.abortedIntents)
                for identifier, value in ledger.transactions.open():
                    if value.intent.signed.recordHash in hashes:
                        ledger.transactions.abort(identifier)
                        ledger.pending_quota.pop(identifier, None)
        if record.phase == "intent" and record.transactionId is not None:
            JournalCustodian._begin(ledger, record.transactionId, entry)
        elif record.phase == "commit" and record.transactionId is not None:
            ledger.transactions.finish(record.transactionId, entry)
            ledger.pending_quota.pop(record.transactionId, None)

    @staticmethod
    def _begin(ledger: _Ledger, identifier: str, entry: StoredEntry) -> None:
        """Hold an open intent and its quota reservation."""
        record = entry.signed.record
        ledger.transactions.begin(identifier, entry)
        if isinstance(record.data, AccountingChangeIntent) and record.data.plan.family in {
            "storage_usage",
            "publication_usage",
        }:
            ledger.pending_quota[identifier] = (
                record.producerServiceId,
                record.producerKeyId,
                record.data.plan.ownerOperationId,
            )

    def _genesis_entry(
        self, registration: AuthorityRegistration, registry_revision: int
    ) -> StoredEntry:
        """Use identical signed genesis bytes for capacity checks and publication."""
        data = EpochOpenData(registryRevision=registry_revision)
        return self._entry(
            JournalRecord(
                authorityRef=registration.authorityRef,
                streamId=registration.streamId,
                epoch=registration.activeEpoch,
                sequence=1,
                previousHash=ZERO_HASH,
                keyId=self.config.recordKeyId,
                transactionId=None,
                producerServiceId=None,
                producerKeyId=None,
                phase="epoch_open",
                scopes=[],
                entities=[],
                bindingSha256=digest(RECORD_DOMAIN, data),
                data=data,
            )
        )

    def _load(
        self, registration: AuthorityRegistration, registry_revision: int, *, allow_genesis: bool
    ) -> None:
        """Load the linked anchored history, or create an empty stream after publication.

        The history can end one epoch before the active one when a rollover was
        interrupted. Only ``_roll_over`` may continue it, from the signed seal.
        """
        active = registration.activeEpoch
        floor = next(
            value
            for value in (self._floor.authorities if self._floor else [])
            if value.streamId == registration.streamId
        )
        # Before the opening of the active epoch is durable, no request was served in it.
        opening = floor.epoch == active and floor.openedEpoch != active
        first = registration.firstEpoch or active
        ledger = _Ledger(
            registration,
            _Anchor(
                streamId=registration.streamId, epoch=first, headSequence=0, headHash=ZERO_HASH
            ),
        )
        present = first
        archived = self._load_archive(registration, first, active)
        if archived is not None:
            ledger = archived
            present = ledger.anchor.epoch + 1
        for epoch in range(present, active + 1):
            raw = self._read_owned(
                self.anchors,
                self._prefix(registration.streamId, epoch) + ".anchor.json",
                CHECKPOINT_RESERVE,
            )
            names = self._segment_names(registration.streamId, epoch)
            if raw is None:
                if epoch != active or (floor.openedEpoch or 0) >= epoch:
                    raise ServiceFault("journal_unavailable")
                if opening and len(names) == 1 and self._discard_empty(names[0]):
                    names = []
                if names and opening:
                    if epoch != first:
                        self._start_epoch(ledger, epoch)
                    head = len(ledger.entries)
                    self._load_epoch(ledger, ledger.anchor, names, boundary=EpochOpenData)
                    if len(ledger.entries) != head + 1:
                        # Only a complete record is a signed opening.
                        raise ServiceFault("journal_unavailable")
                    break
                if names:
                    raise ServiceFault("journal_unavailable")
                if epoch != first:
                    break
                if not allow_genesis:
                    return
                self._append(
                    ledger, self._genesis_entry(registration, registry_revision), pending_delta=0
                )
                break
            if epoch != first:
                self._start_epoch(ledger, epoch)
            sealing = opening and epoch == active - 1
            self._load_epoch(
                ledger,
                _Anchor.model_validate_json(raw),
                names,
                boundary=EpochSealData if sealing else None,
            )
            last = ledger.entries[-1].signed.record.data if ledger.entries else None
            if epoch < active - 1 and not isinstance(last, EpochSealData):
                raise ServiceFault("journal_unavailable")
            if epoch == active:
                attested = registration.baseline.fileSha256 if registration.baseline else None
            elif isinstance(last, EpochSealData):
                attested = last.attestedBaselineHash
            else:
                # The seal is not durable yet, so it will take this value itself.
                checkpoint = ledger.anchor.checkpoint
                attested = checkpoint.baselineHash if checkpoint else None
            self._validate_checkpoint(ledger, attested)
        self._ledgers[registration.streamId] = ledger
        self._unarchived.add(registration.streamId)

    def _load_archive(
        self, registration: AuthorityRegistration, first: int, active: int
    ) -> _Ledger | None:
        """Verify every archived epoch, and continue after the last one.

        A signed manifest proves that the copy is complete. So a live segment that is
        still present after an interrupted move is only a second copy, and it can go.
        """
        manifests: list[tuple[str, ArchiveManifest]] = []
        anchor: _Anchor | None = None
        for epoch in range(first, active):
            prefix = self._prefix(registration.streamId, epoch)
            raw = self._read_owned(self.anchors, manifest_name(prefix), MANIFEST_BYTES)
            if raw is None:
                break
            try:
                manifest = ArchiveManifest.model_validate_json(raw)
            except ValidationError:
                raise ServiceFault("journal_unavailable") from None
            key = next(
                (key for key in registration.recordKeys if key.keyId == manifest.keyId), None
            )
            pinned = self._read_owned(self.anchors, prefix + ".anchor.json", CHECKPOINT_RESERVE)
            if key is None or pinned is None or canonical(manifest) != raw:
                raise ServiceFault("journal_unavailable")
            verify(key.publicKey, ARCHIVE_DOMAIN, _unsigned(manifest), manifest.signature)
            anchor = _Anchor.model_validate_json(pinned)
            if (
                (manifest.streamId, manifest.epoch) != (registration.streamId, epoch)
                or hashlib.sha256(pinned).hexdigest() != manifest.anchorSha256
                or (anchor.streamId, anchor.epoch) != (registration.streamId, epoch)
                or (anchor.headSequence, anchor.headHash)
                != (manifest.headSequence, manifest.headHash)
            ):
                raise ServiceFault("journal_unavailable")
            manifests.append((prefix, manifest))
        if anchor is None:
            return None
        if self.archive is None:
            raise ServiceFault("journal_unavailable")
        archive = StreamArchive(
            [ArchivedEpoch(self.archive, prefix, manifest) for prefix, manifest in manifests]
        )
        for _, manifest in manifests:
            self._discard_live_copy(registration.streamId, manifest.epoch)
        ledger = _Ledger(
            registration,
            anchor,
            Entries(archive),
            Transactions(archive),
            scopes=set(manifests[-1][1].scopes),
            archive=archive,
            size=sum(epoch.bytes for epoch in archive.epochs),
        )
        for entry in archive.open_intents():
            if entry.signed.record.transactionId is None:
                raise ServiceFault("journal_unavailable")
            self._begin(ledger, entry.signed.record.transactionId, entry)
            ledger.carried += 1
        return ledger

    def _discard_live_copy(self, stream: str, epoch: int) -> None:
        """Remove the live segments of an epoch whose archive is verified."""
        names = self._segment_names(stream, epoch)
        # Keep the numbers contiguous at each step, so that a stop here can continue.
        for name in reversed(names):
            os.unlink(name, dir_fd=self.storage)
        if names:
            os.fsync(self.storage)

    def _archive_closed(self, registration: AuthorityRegistration, registry_revision: int) -> None:
        """Move each closed epoch to the archive, the oldest first.

        An epoch without space in the archive stays live, and the custodian continues.
        """
        stream = registration.streamId
        floor = next(
            value
            for value in (self._floor.authorities if self._floor else [])
            if value.streamId == stream
        )
        if self.archive is None or floor.openedEpoch != registration.activeEpoch:
            return
        ledger = self._ledgers[stream]
        first = ledger.archive.epochs[-1].manifest.epoch + 1 if ledger.archive else None
        moved = False
        for epoch in range(
            first or registration.firstEpoch or registration.activeEpoch, registration.activeEpoch
        ):
            try:
                self._capacity(MANIFEST_BYTES, additional_files=1)
                self._archive_epoch(ledger, epoch)
            except (OSError, sqlite3.Error, ServiceFault) as fault:
                if self._poisoned or (
                    isinstance(fault, ServiceFault) and fault.code != "journal_capacity_exceeded"
                ):
                    self._poisoned = True
                    raise
                # The live files are still complete, so a full archive stops no work.
                with contextlib.suppress(OSError):
                    self.archive.discard(self._prefix(stream, epoch))
                print("journal_archive_deferred", file=sys.stderr, flush=True)
                break
            moved = True
        if not moved:
            return
        # Read the result as the next start would, before any request depends on it.
        del self._ledgers[stream]
        if ledger.archive is not None:
            ledger.archive.close()
        try:
            self._load(registration, registry_revision, allow_genesis=False)
        except BaseException:
            self._poisoned = True
            raise
        self._unarchived.discard(stream)

    def _archive_epoch(self, ledger: _Ledger, epoch: int) -> None:
        """Copy one closed epoch, then sign the manifest that makes the copy valid."""
        if self.archive is None:
            raise ServiceFault("journal_unavailable")
        stream = ledger.registration.streamId
        prefix = self._prefix(stream, epoch)
        pinned = self._read_owned(self.anchors, prefix + ".anchor.json", CHECKPOINT_RESERVE)
        if pinned is None:
            raise ServiceFault("journal_unavailable")
        anchor = _Anchor.model_validate_json(pinned)
        records = [entry for entry in ledger.entries.present() if _epoch(entry) <= epoch]
        scopes = {scope for entry in records for scope in entry.signed.record.scopes}
        if ledger.archive is not None:
            scopes.update(ledger.archive.epochs[-1].manifest.scopes)
        present = [entry for entry in records if _epoch(entry) == epoch]
        head = anchor.headSequence
        finished, waiting = ledger.transactions.closed_at(present[0].signed.record.sequence, head)
        index = write_epoch(
            self.archive,
            self.storage,
            prefix,
            self._segment_names(stream, epoch),
            present,
            finished,
            waiting,
        )
        manifest = ArchiveManifest(
            streamId=stream,
            epoch=epoch,
            firstSequence=present[0].signed.record.sequence,
            headSequence=head,
            headHash=anchor.headHash,
            anchorSha256=hashlib.sha256(pinned).hexdigest(),
            indexSha256=index,
            scopes=sorted(scopes),
            keyId=self.config.recordKeyId,
            signature="",
        )
        manifest = manifest.model_copy(
            update={"signature": sign(self.record_key, ARCHIVE_DOMAIN, _unsigned(manifest))}
        )
        self._atomic(self.anchors, manifest_name(prefix), manifest, MANIFEST_BYTES)

    def _discard_empty(self, name: str) -> bool:
        """Remove the file of an opening whose write never started; it holds no evidence."""
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.storage)
        try:
            if self._regular(descriptor).st_size:
                return False
        finally:
            os.close(descriptor)
        os.unlink(name, dir_fd=self.storage)
        os.fsync(self.storage)
        return True

    def _segment_names(self, stream: str, epoch: int) -> list[str]:
        """List the contiguous segments of one epoch within the finite file bound."""
        pattern = re.compile(re.escape(self._prefix(stream, epoch)) + r"\.([0-9]{8})\.jsonl")
        numbered: list[tuple[int, str]] = []
        with os.scandir(self.storage) as entries:
            count = 0
            for entry in entries:
                count += 1
                if count > MAX_FILES:
                    raise ServiceFault("journal_capacity_exceeded")
                match = pattern.fullmatch(entry.name)
                if match:
                    numbered.append((int(match[1]), entry.name))
        numbered.sort()
        if [index for index, _ in numbered] != list(range(1, len(numbered) + 1)):
            raise ServiceFault("journal_unavailable")
        return [name for _, name in numbered]

    def _load_epoch(
        self,
        ledger: _Ledger,
        anchor: _Anchor,
        names: list[str],
        *,
        boundary: type[EpochSealData | EpochOpenData] | None = None,
    ) -> None:
        """Verify every record of one epoch against its own independent anchor.

        A stop can come after the durable write of a boundary record and before its
        anchor. Only during that rollover, exactly one such signed ``boundary`` may
        follow the anchored head.
        """
        if (anchor.streamId, anchor.epoch) != (ledger.registration.streamId, ledger.anchor.epoch):
            raise ServiceFault("journal_unavailable")
        ledger.anchor = anchor
        loaded_records = sum(item.held for item in self._ledgers.values())
        for name in names:
            descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.storage)
            try:
                if self._regular(descriptor).st_size > self.config.segmentBytes:
                    raise ServiceFault("journal_unavailable")
                with os.fdopen(descriptor, "rb", closefd=False) as stream:
                    while line := stream.readline(MAX_FRAME + 1):
                        if not line.endswith(b"\n") or len(line) > MAX_FRAME:
                            raise ServiceFault("journal_unavailable")
                        if loaded_records + ledger.held >= MAX_RECORDS:
                            raise ServiceFault("journal_capacity_exceeded")
                        stored = StoredEntry.model_validate_json(line)
                        if canonical(stored) + b"\n" != line:
                            raise ServiceFault("journal_unavailable")
                        self._verify_entry(ledger, stored)
                        self._remember(ledger, stored)
                        ledger.size += len(line)
            finally:
                os.close(descriptor)
            ledger.segments.append(name)
        head = len(ledger.entries)
        if (
            boundary is not None
            and head == anchor.headSequence + 1
            and isinstance(ledger.entries[-1].signed.record.data, boundary)
        ):
            head -= 1
        actual_hash = ledger.entries.hash_at(head) if head else ZERO_HASH
        if anchor.headSequence != head or anchor.headHash != actual_hash:
            raise ServiceFault("journal_unavailable")
        if head != len(ledger.entries):
            self._anchor_boundary(ledger, names[-1])

    def _anchor_boundary(self, ledger: _Ledger, segment: str) -> None:
        """Finish the interrupted append of the last verified boundary record."""
        descriptor = os.open(segment, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.storage)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        os.fsync(self.storage)
        last = ledger.entries[-1].signed
        updated = ledger.anchor.model_copy(
            update={"headSequence": last.record.sequence, "headHash": last.recordHash}
        )
        self._atomic(self.anchors, self._anchor_name(ledger), updated, CHECKPOINT_RESERVE)
        ledger.anchor = updated

    def _registration_floor(self, ledger: _Ledger) -> None:
        registration, anchor = ledger.registration, ledger.anchor
        floor = registration.minimumHeadSequence
        if anchor.headSequence < floor or anchor.checkpointRevision < (
            registration.minimumCheckpointRevision
        ):
            raise ServiceFault("journal_unavailable")
        hash_at_floor = ZERO_HASH if floor == 0 else ledger.entries.hash_at(floor)
        if hash_at_floor != registration.minimumHeadHash:
            raise ServiceFault("journal_unavailable")

    def _entry(self, record: JournalRecord) -> StoredEntry:
        signed = SignedRecord(
            record=record,
            signature=sign(self.record_key, RECORD_DOMAIN, record),
            recordHash=digest(RECORD_DOMAIN, record),
        )
        receipt = None
        if record.phase in {"intent", "commit"}:
            if record.transactionId is None:
                raise ServiceFault("journal_unavailable")
            receipt = AppendReceipt(
                authorityRef=record.authorityRef,
                streamId=record.streamId,
                epoch=record.epoch,
                transactionId=record.transactionId,
                phase="intent" if record.phase == "intent" else "commit",
                sequence=record.sequence,
                recordHash=signed.recordHash,
                bindingSha256=record.bindingSha256,
                completionSha256=authority_completion_hash(record.data),
                keyId=record.keyId,
                signature="",
            )
            receipt = receipt.model_copy(
                update={"signature": sign(self.record_key, RECEIPT_DOMAIN, _unsigned(receipt))}
            )
        return StoredEntry(signed=signed, receipt=receipt)

    def _append(
        self, ledger: _Ledger, entry: StoredEntry, *, pending_delta: int, reports_delta: int = 0
    ) -> None:
        if self._poisoned:
            raise ServiceFault("journal_unavailable")
        self._verify_entry(ledger, entry)
        content = canonical(entry) + b"\n"
        if len(content) > min(MAX_FRAME, self.config.segmentBytes):
            raise ServiceFault("journal_capacity_exceeded")
        filename = ledger.segments[-1] if ledger.segments else ""
        if filename:
            info = os.stat(filename, dir_fd=self.storage, follow_symlinks=False)
            if info.st_size + len(content) > self.config.segmentBytes:
                filename = ""
        new_file = not filename
        # The first record of an epoch also adds its anchor. Others replace it.
        new_anchor = not ledger.segments
        self._capacity(
            len(content),
            pending_delta,
            additional_records=1,
            additional_files=int(new_file) + int(new_anchor),
            reports_delta=reports_delta,
        )
        if new_file:
            index = len(ledger.segments) + 1
            if index > 99999999:
                raise ServiceFault("journal_capacity_exceeded")
            filename = (
                self._prefix(ledger.registration.streamId, ledger.anchor.epoch)
                + f".{index:08}.jsonl"
            )
        flags = os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW
        if new_file:
            flags |= os.O_CREAT | os.O_EXCL
        descriptor = os.open(filename, flags, 0o600, dir_fd=self.storage)
        try:
            self._regular(descriptor)
            with os.fdopen(descriptor, "ab", closefd=False) as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.fsync(self.storage)
            updated = ledger.anchor.model_copy(
                update={
                    "headSequence": entry.signed.record.sequence,
                    "headHash": entry.signed.recordHash,
                }
            )
            self._atomic(self.anchors, self._anchor_name(ledger), updated, CHECKPOINT_RESERVE)
            ledger.anchor = updated
            if new_file:
                ledger.segments.append(filename)
            self._remember(ledger, entry)
            ledger.size += len(content)
        except BaseException:
            # Preserve every uncertain byte. No subsequent ACK may adopt a tail
            # whose independently retained head was not durably advanced.
            self._poisoned = True
            raise
        finally:
            os.close(descriptor)

    @staticmethod
    def _covered_at(ledger: _Ledger, head: int) -> tuple[set[Scope], str | None]:
        """Return what the present epoch covers at one of its own records."""
        coverage = ledger.link.coverage if ledger.link is not None else None
        if coverage is None:
            return set(), None
        covered = set(coverage.scopes)
        for sequence, scopes in ledger.lost:
            if sequence <= head:
                covered -= scopes
        return covered, coverage.stateRoot if covered else None

    def _new_reports(self, ledger: _Ledger, registration: AuthorityRegistration) -> int:
        """Count the change in reserved coverage reports when this epoch opens."""
        coverage = registration.coverage
        present, _ = self._covered_at(ledger, ledger.anchor.headSequence)
        return (len(coverage.scopes) if coverage is not None else 0) - len(present)

    def _coverage_lost(
        self, request: CoverageLostRpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> CoverageState:
        """Accept any scope from a registered producer, because a report only removes a claim."""
        if source.role != "producer":
            raise ServiceFault("journal_forbidden", 403)
        covered, _ = self._covered_at(ledger, ledger.anchor.headSequence)
        lost = covered & set(request.lostScopes)
        if lost:
            data = CoverageLostData(
                scopes=sorted(lost),
                reportedByServiceId=source.serviceId,
                reportedByKeyId=source.keyId,
            )
            self._append(
                ledger, self._boundary(ledger, data), pending_delta=0, reports_delta=-len(lost)
            )
        return CoverageState(epoch=ledger.anchor.epoch, coverageScopes=sorted(covered - lost))

    def _validate_checkpoint(self, ledger: _Ledger, baseline_hash: str | None) -> None:
        anchor, checkpoint = ledger.anchor, ledger.anchor.checkpoint
        if checkpoint is None:
            if (anchor.checkpointRevision, anchor.checkpointHash) != ledger.checkpoint_base:
                raise ServiceFault("journal_unavailable")
            return
        registration = ledger.registration
        key = next(
            (key for key in registration.checkpointKeys if key.keyId == checkpoint.keyId), None
        )
        if key is None:
            raise ServiceFault("journal_unavailable")
        verify(key.publicKey, CHECKPOINT_DOMAIN, _unsigned(checkpoint), checkpoint.signature)
        if not 1 <= checkpoint.headSequence <= anchor.headSequence:
            raise ServiceFault("journal_unavailable")
        complete, unresolved = ledger.transactions.complete_at(checkpoint.headSequence)
        if (
            checkpoint.authorityRef != registration.authorityRef
            or checkpoint.streamId != registration.streamId
            or checkpoint.epoch != anchor.epoch
            or checkpoint.headHash != ledger.entries.hash_at(checkpoint.headSequence)
            or checkpoint.checkpointRevision != anchor.checkpointRevision
            or digest(CHECKPOINT_DOMAIN, _unsigned(checkpoint)) != anchor.checkpointHash
            or checkpoint.completeThrough != complete
            or checkpoint.unresolvedCount != unresolved
            or (set(checkpoint.coverageScopes), checkpoint.stateRoot)
            != self._covered_at(ledger, checkpoint.headSequence)
            or (checkpoint.baselineHash is not None and checkpoint.baselineHash != baseline_hash)
        ):
            raise ServiceFault("journal_unavailable")

    def _checkpoint(self, ledger: _Ledger, challenge: str) -> JournalCheckpoint:
        complete, unresolved = ledger.transactions.complete_at(ledger.anchor.headSequence)
        if ledger.anchor.checkpointRevision >= MAX_SAFE:
            raise ServiceFault("journal_capacity_exceeded")
        covered, state_root = self._covered_at(ledger, ledger.anchor.headSequence)
        # The invariant already reserves this bounded atomic-anchor workspace;
        # do not demand a second unreserved checkpoint allocation at a full spool.
        self._capacity(0)
        checkpoint = JournalCheckpoint(
            authorityRef=ledger.registration.authorityRef,
            streamId=ledger.registration.streamId,
            epoch=ledger.anchor.epoch,
            keyId=self.config.checkpointKeyId,
            checkpointRevision=ledger.anchor.checkpointRevision + 1,
            headSequence=ledger.anchor.headSequence,
            headHash=ledger.anchor.headHash,
            completeThrough=complete,
            coverageScopes=sorted(covered),
            baselineHash=ledger.registration.baseline.fileSha256
            if ledger.registration.baseline
            else None,
            stateRoot=state_root,
            unresolvedCount=unresolved,
            previousCheckpointHash=ledger.anchor.checkpointHash,
            challenge=challenge,
            issuedAt=datetime.now(UTC).isoformat(),
            signature="",
        )
        checkpoint = checkpoint.model_copy(
            update={
                "signature": sign(self.checkpoint_key, CHECKPOINT_DOMAIN, _unsigned(checkpoint))
            }
        )
        updated = ledger.anchor.model_copy(
            update={
                "checkpointRevision": checkpoint.checkpointRevision,
                "checkpointHash": digest(CHECKPOINT_DOMAIN, _unsigned(checkpoint)),
                "checkpoint": checkpoint,
            }
        )
        self._atomic(self.anchors, self._anchor_name(ledger), updated, CHECKPOINT_RESERVE)
        ledger.anchor = updated
        return checkpoint

    def _record(
        self,
        ledger: _Ledger,
        request: RpcRequest
        | ReserveCollectionPlanRpcRequest
        | ReserveDerivedCollectionPlanRpcRequest
        | ReserveFileCollectionPlanRpcRequest
        | CommitFileCollectionRpcRequest
        | ReserveAllocationPlanRpcRequest
        | ReserveRetentionFloorRpcRequest
        | ReserveAllocationCloseRpcRequest
        | ReserveAllocationClaimRpcRequest
        | ReserveAllocationObservationRpcRequest,
        data: IntentRequest
        | AccountingChangeIntent
        | ChildChangeIntent
        | SessionChangeIntent
        | DeliveryChangeIntent
        | ActionChangeIntent
        | CollectionPlanIntent
        | DerivedCollectionPlanIntent
        | TaskDerivationPlanIntent
        | ReceivedCollectionIntent
        | FirstRetentionBoundIntent
        | RecordRemovalIntent
        | FileStagingIntent
        | FileCollectionPlanIntent
        | AllocationPlanIntent
        | OriginalRetentionFloorIntent
        | AllocationClaimCloseIntent
        | AllocationClaimIntent
        | AllocationObservationIntent
        | AllocationTaskIntent
        | WorkerSessionReplacementIntent
        | WorkerCheckpointIntent
        | WorkerStopIntent
        | WorkerReturnIntent
        | WorkerReconcileStopIntent
        | WorkerLaunchIntent
        | TaskAcceptanceIntent
        | TransitionCapsule
        | FileCollectionCompletionCapsule,
    ) -> JournalRecord:
        if ledger.anchor.headSequence >= MAX_SAFE:
            raise ServiceFault("journal_capacity_exceeded")
        intent = (
            data
            if isinstance(
                data,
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
            )
            else None
        )
        if isinstance(data, CAPSULE_TYPES):
            if (
                not isinstance(request, (RpcRequest, CommitFileCollectionRpcRequest))
                or request.receipt is None
            ):
                raise ServiceFault("journal_invalid_request", 400)
            transaction = ledger.transactions[request.receipt.transactionId]
            stored_intent = transaction.intent.signed.record.data
            if not isinstance(
                stored_intent,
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
                raise ServiceFault("journal_unavailable")
            intent = stored_intent
        if intent is None:
            raise ServiceFault("journal_invalid_request", 400)
        return JournalRecord(
            authorityRef=ledger.registration.authorityRef,
            streamId=ledger.registration.streamId,
            epoch=ledger.anchor.epoch,
            firstEpoch=ledger.first_epoch if ledger.first_epoch != ledger.anchor.epoch else None,
            sequence=ledger.anchor.headSequence + 1,
            previousHash=ledger.anchor.headHash,
            keyId=self.config.recordKeyId,
            transactionId=intent.transactionId,
            producerServiceId=request.serviceId,
            producerKeyId=request.keyId,
            phase="intent"
            if isinstance(
                data,
                (
                    IntentRequest,
                    AccountingChangeIntent,
                    ActionChangeIntent,
                    ChildChangeIntent,
                    SessionChangeIntent,
                    DeliveryChangeIntent,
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
            )
            else "commit",
            scopes=[scope for scope in intent.scopes],
            entities=intent.entities,
            bindingSha256=intent.bindingSha256,
            data=data,
        )

    @staticmethod
    def _action_change_parent(ledger: _Ledger, record: JournalRecord) -> None:
        """Check any captured spent claim named by a new effect observation."""
        data = record.data
        if not isinstance(data, ActionChangeIntent) or data.plan.family != "broker_actions":
            return
        plan = data.plan
        observed = plan.observation
        if observed is None or observed.claimRecordHash is None:
            return
        claimed = ledger.entries.by_hash(observed.claimRecordHash)
        parent = claimed.signed.record if claimed is not None else None
        if (
            parent is None
            or parent.phase != "commit"
            or parent.sequence >= record.sequence
            or not isinstance(parent.data, (ActionClaimedCapsule, ApprovedActionClaimedCapsule))
            or (
                parent.data.actionId,
                parent.data.claimId,
                parent.data.requestSha256,
                parent.data.bodySha256,
                parent.data.adapterSha256,
                parent.data.parametersSha256,
            )
            != (
                plan.subjectId,
                observed.claimId,
                plan.requestSha256,
                plan.bodySha256,
                observed.adapterSha256,
                observed.parametersSha256,
            )
        ):
            raise ServiceFault("journal_conflict", 409)

    def _open_quota(self, source: SourceRegistration, ledger: _Ledger) -> TransactionState:
        """Return only the requesting producer's own oldest open quota reservation."""
        for transaction_id, (service, key, _) in ledger.pending_quota.items():
            if (service, key) != (source.serviceId, source.keyId):
                continue
            transaction = ledger.transactions[transaction_id]
            self._owner(transaction, source)
            receipt, data = transaction.intent.receipt, transaction.intent.signed.record.data
            if receipt is None or not isinstance(data, AccountingChangeIntent):
                raise ServiceFault("journal_unavailable")
            return TransactionState(
                state="pending",
                intentReceipt=receipt,
                terminalReceipt=None,
                accountingPlan=data.plan,
            )
        raise ServiceFault("journal_not_found", 404)

    @staticmethod
    def _closed_quota(transaction: Transaction) -> bool:
        """Find a quota reservation that its source closed without a SQL change."""
        data = transaction.terminal.signed.record.data if transaction.terminal else None
        return (
            isinstance(data, AccountingChangeCapsule)
            and isinstance(data.after, QuotaAccountingState)
            and data.after.closed
        )

    @staticmethod
    def _owner(transaction: Transaction, source: SourceRegistration) -> None:
        record = transaction.intent.signed.record
        if any(scope not in source.scopes for scope in record.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if source.role != "reader" and (
            record.producerServiceId != source.serviceId or record.producerKeyId != source.keyId
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        if (
            source.role == "producer"
            and "revocation" in record.scopes
            and not source.allows_revocation(record.entities)
        ):
            raise ServiceFault("journal_forbidden", 403)

    def _execute(
        self,
        request: RpcRequest
        | ReadBaselineRpcRequest
        | CoverageLostRpcRequest
        | ReserveCollectionPlanRpcRequest
        | ReserveDerivedCollectionPlanRpcRequest
        | ReserveFileCollectionPlanRpcRequest
        | CommitFileCollectionRpcRequest
        | ReserveAllocationPlanRpcRequest
        | ReserveRetentionFloorRpcRequest
        | ReserveAllocationCloseRpcRequest
        | ReserveAllocationClaimRpcRequest
        | ReserveAllocationObservationRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> (
        AppendReceipt
        | TransactionState
        | JournalCheckpoint
        | RecordPage
        | BaselineChunk
        | CoverageState
        | ReservedCollectionPlan
        | CollectionTransactionState
        | ReservedDerivedCollectionPlan
        | ReservedTaskDerivationPlan
        | ReservedFileCollectionPlan
        | FileCollectionTransactionState
        | DerivedCollectionTransactionState
        | TaskDerivationTransactionState
        | ReservedAllocationPlan
        | AllocationTransactionState
        | ReservedAllocationClaim
        | ReservedAllocationObservation
        | ReservedAllocationTask
        | ReservedWorkerSessionReplacement
        | ReservedWorkerReconciledStop
        | ReservedWorkerCheckpoint
        | ReservedWorkerLaunch
        | ReservedTaskAcceptance
        | WorkerSessionReplacementTransactionState
        | WorkerLaunchTransactionState
        | TaskAcceptanceTransactionState
        | AllocationObservationTransactionState
        | AllocationTaskTransactionState
        | AllocationClaimTransactionState
    ):
        if self._poisoned:
            raise ServiceFault("journal_unavailable")
        if isinstance(request, ReadBaselineRpcRequest):
            return self._baseline_chunk(request, source, ledger)
        if isinstance(request, CoverageLostRpcRequest):
            return self._coverage_lost(request, source, ledger)
        if isinstance(request, ReserveCollectionPlanRpcRequest):
            return self._reserve_collection_plan(request, source, ledger)
        if isinstance(request, ReserveDerivedCollectionPlanRpcRequest):
            return self._reserve_derived_collection_plan(request, source, ledger)
        if isinstance(request, ReserveFileCollectionPlanRpcRequest):
            return self._reserve_file_collection_plan(request, source, ledger)
        if isinstance(request, CommitFileCollectionRpcRequest):
            return self._commit_file_collection(request, source, ledger)
        if isinstance(request, ReserveAllocationPlanRpcRequest):
            return self._reserve_allocation_plan(request, source, ledger)
        if isinstance(request, ReserveRetentionFloorRpcRequest):
            return self._reserve_retention_floor(request, source, ledger)
        if isinstance(request, ReserveAllocationCloseRpcRequest):
            return self._reserve_allocation_close(request, source, ledger)
        if isinstance(request, ReserveAllocationClaimRpcRequest):
            return self._reserve_allocation_claim(request, source, ledger)
        if isinstance(request, ReserveAllocationObservationRpcRequest):
            return self._reserve_allocation_observation(request, source, ledger)
        if request.operation == "records":
            return self._records(request, source, ledger)
        if request.operation == "checkpoint":
            if not ledger.scopes.issubset(set(source.scopes)):
                raise ServiceFault("journal_forbidden", 403)
            if request.challenge is None:
                raise ServiceFault("journal_invalid_request", 400)
            return self._checkpoint(ledger, request.challenge)
        if request.operation == "transaction":
            transaction = ledger.transactions.get(request.transactionId or "")
            if transaction is None:
                raise ServiceFault("journal_not_found", 404)
            self._owner(transaction, source)
            receipt = transaction.intent.receipt
            if receipt is None:
                raise ServiceFault("journal_unavailable")
            if isinstance(transaction.intent.signed.record.data, CollectionPlanIntent):
                planned = transaction.intent.signed.record.data
                return CollectionTransactionState(
                    kind="original_collection_transaction",
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=planned.requestBindingSha256,
                    collectionPlan=planned.collectionPlan,
                )
            if isinstance(transaction.intent.signed.record.data, DerivedCollectionPlanIntent):
                derived = transaction.intent.signed.record.data
                return DerivedCollectionTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=derived.requestBindingSha256,
                    collectionPlan=derived.collectionPlan,
                )
            if isinstance(transaction.intent.signed.record.data, TaskDerivationPlanIntent):
                task_derived = transaction.intent.signed.record.data
                return TaskDerivationTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=task_derived.requestBindingSha256,
                    collectionPlan=task_derived.collectionPlan,
                )
            if isinstance(transaction.intent.signed.record.data, FileCollectionPlanIntent):
                file_plan = transaction.intent.signed.record.data
                completion = (
                    transaction.terminal.signed.record.data if transaction.terminal else None
                )
                if completion is not None and not isinstance(
                    completion, FileCollectionCompletionCapsule
                ):
                    raise ServiceFault("journal_unavailable")
                return FileCollectionTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=file_plan.requestBindingSha256,
                    inputs=file_plan.inputs,
                    collectionPlan=file_plan.collectionPlan,
                    completion=completion,
                )
            if isinstance(transaction.intent.signed.record.data, AllocationPlanIntent):
                allocation = transaction.intent.signed.record.data
                return AllocationTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=allocation.requestBindingSha256,
                    inputs=allocation.inputs,
                    allocationPlan=allocation.allocationPlan,
                )
            if isinstance(transaction.intent.signed.record.data, AllocationClaimIntent):
                claim = transaction.intent.signed.record.data
                return AllocationClaimTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    requestBindingSha256=claim.requestBindingSha256,
                    claim=claim.claim,
                )
            if isinstance(transaction.intent.signed.record.data, AllocationObservationIntent):
                observed = transaction.intent.signed.record.data
                return AllocationObservationTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    observation=observed.observation,
                )
            if isinstance(transaction.intent.signed.record.data, WorkerSessionReplacementIntent):
                replacement_observed = (
                    transaction.terminal.signed.record.data if transaction.terminal else None
                )
                if replacement_observed is not None and not isinstance(
                    replacement_observed, WorkerSessionReplacedCapsule
                ):
                    raise ServiceFault("journal_unavailable")
                return WorkerSessionReplacementTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    replacement=transaction.intent.signed.record.data.replacement,
                    capsule=replacement_observed,
                )
            if isinstance(transaction.intent.signed.record.data, WorkerLaunchIntent):
                launch_observed = (
                    transaction.terminal.signed.record.data if transaction.terminal else None
                )
                if launch_observed is not None and not isinstance(
                    launch_observed, WorkerLaunchClaimedCapsule
                ):
                    raise ServiceFault("journal_unavailable")
                return WorkerLaunchTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    launch=transaction.intent.signed.record.data.launch,
                    capsule=launch_observed,
                )
            if isinstance(transaction.intent.signed.record.data, TaskAcceptanceIntent):
                acceptance_observed = (
                    transaction.terminal.signed.record.data if transaction.terminal else None
                )
                if acceptance_observed is not None and not isinstance(
                    acceptance_observed, TaskAcceptedCapsules
                ):
                    raise ServiceFault("journal_unavailable")
                return TaskAcceptanceTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    acceptance=transaction.intent.signed.record.data.acceptance,
                    capsule=acceptance_observed,
                )
            if isinstance(transaction.intent.signed.record.data, AllocationTaskIntent):
                return AllocationTaskTransactionState(
                    state="committed" if transaction.terminal else "pending",
                    intentReceipt=receipt,
                    terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                    reconciliation=transaction.intent.signed.record.data.reconciliation,
                )
            retained = transaction.intent.signed.record.data
            return TransactionState(
                state="committed" if transaction.terminal else "pending",
                intentReceipt=receipt,
                terminalReceipt=transaction.terminal.receipt if transaction.terminal else None,
                accountingPlan=retained.plan
                if isinstance(retained, AccountingChangeIntent)
                else None,
                actionPlan=retained.plan if isinstance(retained, ActionChangeIntent) else None,
                childPlan=retained.plan if isinstance(retained, ChildChangeIntent) else None,
                sessionPlan=retained.plan if isinstance(retained, SessionChangeIntent) else None,
                deliveryPlan=retained.plan if isinstance(retained, DeliveryChangeIntent) else None,
            )
        if source.role != "producer":
            raise ServiceFault("journal_forbidden", 403)
        if request.operation == "open_quota":
            return self._open_quota(source, ledger)
        if request.operation == "reserve":
            intent = request.intent
            if intent is None:
                raise ServiceFault("journal_invalid_request", 400)
            if isinstance(intent, WorkerCheckpointIntent):
                return self._reserve_checkpoint(request, intent, source, ledger)
            if isinstance(intent, WorkerStopIntents):
                return self._reserve_stop(request, intent, source, ledger)
            if isinstance(intent, WorkerSessionReplacementIntent):
                return self._reserve_session(request, intent, source, ledger)
            if isinstance(intent, WorkerLaunchIntent):
                return self._reserve_launch(request, intent, source, ledger)
            if isinstance(intent, TaskAcceptanceIntent):
                return self._reserve_acceptance(request, intent, source, ledger)
            if isinstance(intent, TaskDerivationPlanIntent):
                return self._reserve_task_derivation(request, intent, source, ledger)
            if isinstance(intent, AllocationTaskIntent):
                return self._reserve_task(request, intent, source, ledger)
            if isinstance(intent, FileStagingIntent):
                self._file_staging_parent(
                    ledger, intent.stagingPlan, source.serviceId, source.keyId
                )
            if (
                isinstance(intent, SessionChangeIntent)
                and intent.transactionId not in ledger.transactions
            ):
                self._session_chain(ledger, intent.plan, None, source.serviceId, source.keyId)
            if (
                isinstance(intent, DeliveryChangeIntent)
                and intent.transactionId not in ledger.transactions
            ):
                self._delivery_parent(ledger, intent.plan, source.serviceId, source.keyId)
            if (
                isinstance(intent, ReceivedCollectionIntent)
                and intent.transactionId not in ledger.transactions
            ):
                received_record = self._record(ledger, request, intent)
                self._captured_task_parent(ledger, received_record)
                self._collection_target(ledger, received_record)
            for entity in intent.entities:
                if entity.family == "memberships":
                    if request.authorityRef.kind != "network":
                        raise ServiceFault("journal_identity_mismatch", 403)
                elif entity.family == "membership_observations":
                    if request.authorityRef.kind != "agent":
                        raise ServiceFault("journal_identity_mismatch", 403)
                elif entity.family == "policy_activations":
                    if request.authorityRef.kind != "agent" or entity.id != request.authorityRef.id:
                        raise ServiceFault("journal_identity_mismatch", 403)
                elif entity.family == "worker_checkpoints":
                    # A continued job's checkpoint creation (W2) is a typed
                    # session change; every other use is a removal or quarantine.
                    if isinstance(intent, SessionChangeIntent):
                        continue
                    if not isinstance(intent, IntentRequest):
                        raise ServiceFault("journal_invalid_request", 400)
                    self._require_checkpoint_retention_intent(request, intent)
                elif entity.family == "retention_records":
                    if not isinstance(intent, (FirstRetentionBoundIntent, RecordRemovalIntent)):
                        raise ServiceFault("journal_invalid_request", 400)
                elif (
                    not isinstance(
                        intent,
                        (
                            AccountingChangeIntent,
                            ActionChangeIntent,
                            ChildChangeIntent,
                            SessionChangeIntent,
                            DeliveryChangeIntent,
                        ),
                    )
                    and (entity.family not in {"registered_content", "broker_actions"})
                    and (entity.id != request.authorityRef.id)
                ):
                    raise ServiceFault("journal_invalid_request", 400)
            if any(scope not in source.scopes for scope in intent.scopes):
                raise ServiceFault("journal_forbidden", 403)
            if "revocation" in intent.scopes and not source.allows_revocation(intent.entities):
                raise ServiceFault("journal_forbidden", 403)
            existing = ledger.transactions.get(intent.transactionId)
            if existing is not None:
                self._owner(existing, source)
                if existing.intent.signed.record.data != intent:
                    raise ServiceFault("journal_conflict", 409)
                if existing.intent.receipt is None:
                    raise ServiceFault("journal_unavailable")
                if self._closed_quota(existing):
                    # The source must not commit SQL under a closed reservation.
                    raise ServiceFault("journal_conflict", 409)
                return existing.intent.receipt
            if isinstance(intent, AccountingChangeIntent) and intent.plan.family in {
                "storage_usage",
                "publication_usage",
            }:
                owner = (source.serviceId, source.keyId, intent.plan.ownerOperationId)
                if owner[2] is None:
                    raise ServiceFault("journal_invalid_request", 400)
                if any(pending != owner for pending in ledger.pending_quota.values()):
                    raise ServiceFault("journal_capture_pending")
            removal_record = self._record(ledger, request, intent)
            self._record_removal_parents(ledger, removal_record)
            self._action_change_parent(ledger, removal_record)
            entry = self._entry(removal_record)
            self._append(ledger, entry, pending_delta=1)
        elif request.operation == "commit":
            receipt, capsule = request.receipt, request.capsule
            if receipt is None or capsule is None:
                raise ServiceFault("journal_invalid_request", 400)
            transaction = ledger.transactions.get(receipt.transactionId)
            if transaction is None:
                raise ServiceFault("journal_not_found", 404)
            self._owner(transaction, source)
            if receipt != transaction.intent.receipt:
                raise ServiceFault("journal_conflict", 409)
            if transaction.terminal is not None:
                if transaction.terminal.signed.record.data != capsule:
                    raise ServiceFault("journal_conflict", 409)
                if transaction.terminal.receipt is None:
                    raise ServiceFault("journal_unavailable")
                return transaction.terminal.receipt
            if (
                capsule.intentHash != receipt.recordHash
                or capsule.transition_binding() != receipt.bindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(transaction.intent.signed.record.data, FileCollectionPlanIntent):
                # File availability is accepted only by its distinct typed RPC.
                raise ServiceFault("journal_invalid_request", 400)
            planned_commit = transaction.intent.signed.record.data
            if isinstance(planned_commit, AccountingChangeIntent) != isinstance(
                capsule, AccountingChangeCapsule
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, ChildChangeIntent) != isinstance(
                capsule, ChildChangeCapsule
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, SessionChangeIntent) != isinstance(
                capsule, SessionChangeCapsule
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(capsule, SessionChangeCapsule):
                self._session_chain(
                    ledger, capsule.plan, capsule.after, source.serviceId, source.keyId
                )
            if isinstance(planned_commit, DeliveryChangeIntent) != isinstance(
                capsule, DeliveryChangeCapsule
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(capsule, DeliveryChangeCapsule):
                self._delivery_parent(ledger, capsule.plan, source.serviceId, source.keyId)
            if isinstance(planned_commit, ActionChangeIntent) != isinstance(
                capsule, ActionChangeCapsule
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, FirstRetentionBoundIntent):
                if not isinstance(capsule, FirstRetentionBoundCapsule) or (
                    capsule.boundPlan != planned_commit.boundPlan
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, FirstRetentionBoundCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, RecordRemovalIntent):
                if not isinstance(capsule, RecordLocalRemovedCapsule) or (
                    capsule.removalPlan != planned_commit.removalPlan
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, RecordLocalRemovedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, ReceivedCollectionIntent):
                if not isinstance(capsule, ReceivedCollectionCompletionCapsule) or (
                    capsule.collectionPlan != planned_commit.collectionPlan
                ):
                    raise ServiceFault("journal_conflict", 409)
                self._received_completion(ledger, capsule, transaction.intent.signed)
            elif isinstance(capsule, ReceivedCollectionCompletionCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, FileStagingIntent):
                if (
                    not isinstance(capsule, FileStagingCompletionCapsule)
                    or capsule.stagingPlan != planned_commit.stagingPlan
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, FileStagingCompletionCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, WorkerCheckpointIntent):
                if not isinstance(capsule, WorkerCheckpointCreatedCapsule) or (
                    capsule.plan() != planned_commit.checkpoint
                ):
                    raise ServiceFault("journal_conflict", 409)
                self._checkpoint_parent(
                    ledger,
                    capsule.plan(),
                    source.serviceId,
                    source.keyId,
                    transaction.intent.signed.record.sequence,
                )
            elif isinstance(capsule, WorkerCheckpointCreatedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(capsule, WorkerCheckpointStateRemovedCapsule):
                if type(planned_commit) is not IntentRequest:
                    raise ServiceFault("journal_conflict", 409)
                self._checkpoint_removal_parent(ledger, capsule, source.serviceId, source.keyId)
            if isinstance(capsule, WorkerCheckpointQuarantinedCapsule):
                if type(planned_commit) is not IntentRequest:
                    raise ServiceFault("journal_conflict", 409)
                self._checkpoint_quarantine_parent(ledger, capsule, source.serviceId, source.keyId)
            if isinstance(planned_commit, WorkerStopIntents):
                if (
                    not isinstance(capsule, WorkerStoppedCapsules)
                    or capsule.plan() != planned_commit.stopping
                ):
                    raise ServiceFault("journal_conflict", 409)
                self._stop_parent(ledger, capsule.plan(), source.serviceId, source.keyId)
            elif isinstance(capsule, WorkerStoppedCapsules):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, WorkerSessionReplacementIntent):
                if not isinstance(capsule, WorkerSessionReplacedCapsule) or (
                    capsule.plan() != planned_commit.replacement
                ):
                    raise ServiceFault("journal_conflict", 409)
                self._session_parent(ledger, capsule.plan(), source.serviceId, source.keyId)
            elif isinstance(capsule, WorkerSessionReplacedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, WorkerLaunchIntent):
                if not isinstance(capsule, WorkerLaunchClaimedCapsule) or (
                    capsule.plan() != planned_commit.launch
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, WorkerLaunchClaimedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, TaskAcceptanceIntent):
                if not isinstance(capsule, TaskAcceptedCapsules) or (
                    capsule.plan() != planned_commit.acceptance
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, TaskAcceptedCapsules):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, AllocationTaskIntent):
                if capsule != planned_commit.reconciliation.model_copy(
                    update={"intentHash": transaction.intent.signed.recordHash}
                ):
                    raise ServiceFault("journal_conflict", 409)
                self._task_parent(
                    ledger, planned_commit.reconciliation, transaction.intent.signed.record
                )
            elif isinstance(capsule, AllocationTaskReconciledCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, CollectionPlanIntent) and capsule != collection_capsule(
                planned_commit.inputs,
                planned_commit.collectionPlan,
                transaction.intent.signed.recordHash,
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, AllocationPlanIntent) and capsule != allocation_capsule(
                planned_commit.inputs,
                planned_commit.allocationPlan,
                transaction.intent.signed.recordHash,
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, OriginalRetentionFloorIntent) and capsule != (
                planned_commit.floor.model_copy(
                    update={"intentHash": transaction.intent.signed.recordHash}
                )
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, AllocationClaimCloseIntent):
                if capsule != planned_commit.closure.model_copy(
                    update={"intentHash": transaction.intent.signed.recordHash}
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, AllocationClaimClosedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, AllocationClaimIntent):
                if capsule != planned_commit.claim.model_copy(
                    update={"intentHash": transaction.intent.signed.recordHash}
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif isinstance(capsule, AllocationClaimedCapsule):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, DerivedCollectionPlanIntent) and capsule != (
                derived_collection_capsule(
                    planned_commit.inputs,
                    planned_commit.collectionPlan,
                    transaction.intent.signed.recordHash,
                )
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, TaskDerivationPlanIntent) and capsule != (
                task_derivation_capsule(
                    planned_commit.inputs,
                    planned_commit.collectionPlan,
                    transaction.intent.signed.recordHash,
                )
            ):
                raise ServiceFault("journal_conflict", 409)
            if isinstance(planned_commit, AllocationObservationIntent):
                if capsule != planned_commit.observation.model_copy(
                    update={"intentHash": transaction.intent.signed.recordHash}
                ):
                    raise ServiceFault("journal_conflict", 409)
            elif capsule.kind == "allocation_observed":
                raise ServiceFault("journal_conflict", 409)
            removal_record = self._record(ledger, request, capsule)
            self._record_removal_parents(ledger, removal_record)
            entry = self._entry(removal_record)
            self._append(ledger, entry, pending_delta=-1)
        else:
            raise ServiceFault("journal_invalid_request", 400)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return entry.receipt

    @staticmethod
    def _received_completion(
        ledger: _Ledger,
        completion: ReceivedCollectionCompletionCapsule,
        intent: SignedRecord,
    ) -> None:
        """Require actual completed staging before receiving collection publication."""
        staging = ledger.transactions.get(
            file_staging_transaction_id(ledger.registration.authorityRef, completion.stagingId)
        )
        if staging is None or staging.terminal is None:
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_received_completion(
                completion, intent, staging.intent.signed, staging.terminal.signed
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _file_staging_parent(
        ledger: _Ledger, plan: StagingPlan, service: str | None, key: str | None
    ) -> None:
        """Require this producer's exact independent first-file plan before staging."""
        parent = ledger.transactions.get(
            file_collection_transaction_id(ledger.registration.authorityRef, plan.contentId)
        ) or ledger.transactions.get(
            received_collection_transaction_id(ledger.registration.authorityRef, plan.contentId)
        )
        if parent is None or (
            parent.intent.signed.record.producerServiceId,
            parent.intent.signed.record.producerKeyId,
        ) != (service, key):
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_file_staging_parent(plan, parent.intent.signed)
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _launch_target(ledger: _Ledger, intent: WorkerLaunchIntent) -> None:
        """Never bind a first job/session identity to different task launch intents."""
        value = intent.launch
        identities = {value.jobId, value.attemptId, value.sessionId, value.resultId}
        for transaction in ledger.transactions.naming(value.taskRef.taskId, *identities):
            prior = transaction.intent.signed.record.data
            if (
                isinstance(prior, WorkerSessionReplacementIntent)
                and prior.replacement.nextSessionId in identities
            ):
                raise ServiceFault("journal_conflict", 409)
            if (
                not isinstance(prior, WorkerLaunchIntent)
                or prior.transactionId == intent.transactionId
            ):
                continue
            other = prior.launch
            if value.taskRef == other.taskRef or identities.intersection(
                {other.jobId, other.attemptId, other.sessionId, other.resultId}
            ):
                raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _require_checkpoint_retention_intent(request: RpcRequest, intent: IntentRequest) -> None:
        """Admit a generic checkpoint-family intent only as its removal or quarantine.

        Checkpoint creation uses its own typed intent. The only generic intents on
        this family are the agent's single deletion-scoped removal and quarantine
        transactions for one checkpoint; any other shape is rejected before anything
        is appended. The creation and producer are checked when either one commits.
        """
        if (
            request.authorityRef.kind != "agent"
            or intent.scopes != ["deletion"]
            or len(intent.entities) != 1
            or intent.transactionId
            not in {
                identity(request.authorityRef, intent.entities[0].id)
                for identity in (
                    worker_checkpoint_removal_transaction_id,
                    worker_checkpoint_quarantine_transaction_id,
                )
            }
        ):
            raise ServiceFault("journal_invalid_request", 400)

    @staticmethod
    def _checkpoint_removal_parent(
        ledger: _Ledger,
        removal: WorkerCheckpointStateRemovedCapsule,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Require the exact committed creation from the same producer before its removal.

        Ticket 47 K4: when a committed K1 continuation already consumed the
        checkpoint, the removal must name that exact terminal; when none did,
        it must name none. A removal can therefore never hide a consumption,
        and ``_checkpoint_not_removed`` refuses a continuation after removal.

        Decision 40: the creation is either ticket 31's
        ``worker_checkpoint_created`` or a continued job's W2
        ``checkpoint_saved`` session change, never both, and exactly one of
        them. A W2 creation joins with the same exactness through
        ``matches_saved`` and must also be signed for the removal's agent.
        """
        creations = [
            t.terminal.signed
            for t in ledger.transactions.naming(removal.checkpointId)
            if t.terminal is not None
            and checkpoint_creation_id(t.terminal.signed.record.data) == removal.checkpointId
        ]
        if len(creations) != 1:
            raise ServiceFault("journal_conflict", 409)
        creation = creations[0]
        data = creation.record.data
        if isinstance(data, WorkerCheckpointCreatedCapsule):
            joined = removal.matches_creation(data)
        else:
            joined = (
                isinstance(data, SessionChangeCapsule)
                and creation.record.authorityRef.kind == "agent"
                and creation.record.authorityRef.id == removal.providerAgentId
                and removal.matches_saved(data)
            )
        if (
            not joined
            or creation.recordHash != removal.creationRecordHash
            or (creation.record.producerServiceId, creation.record.producerKeyId)
            != (service_id, key_id)
        ):
            raise ServiceFault("journal_conflict", 409)
        consumptions = [
            t.terminal.signed
            for t in ledger.transactions.naming(removal.checkpointId)
            if t.terminal is not None
            and isinstance(t.terminal.signed.record.data, SessionChangeCapsule)
            and t.terminal.signed.record.data.plan.continuation is not None
            and t.terminal.signed.record.data.plan.continuation.checkpointId == removal.checkpointId
        ]
        if len(consumptions) > 1:
            raise ServiceFault("journal_conflict", 409)
        if not consumptions:
            if removal.consumptionRecordHash is not None:
                raise ServiceFault("journal_conflict", 409)
            return
        consumption = consumptions[0]
        plan = cast(SessionChangeCapsule, consumption.record.data).plan
        if (
            plan.continuation is None
            or consumption.recordHash != removal.consumptionRecordHash
            or (consumption.record.producerServiceId, consumption.record.producerKeyId)
            != (service_id, key_id)
            or not removal.matches_consumption(plan.continuation)
        ):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _checkpoint_quarantine_parent(
        ledger: _Ledger,
        quarantine: WorkerCheckpointQuarantinedCapsule,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Require the one committed creation from the same producer before its quarantine.

        A continuation or a state removal may commit before or after it: the
        quarantine only denies, so neither order can give the state authority.
        """
        creations = [
            t.terminal.signed
            for t in ledger.transactions.naming(quarantine.checkpointId)
            if t.terminal is not None
            and checkpoint_creation_id(t.terminal.signed.record.data) == quarantine.checkpointId
        ]
        if len(creations) != 1:
            raise ServiceFault("journal_conflict", 409)
        record = creations[0].record
        if (
            creations[0].recordHash != quarantine.creationRecordHash
            or not quarantine.matches_creation(record.authorityRef, record.data)
            or (record.producerServiceId, record.producerKeyId) != (service_id, key_id)
        ):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _checkpoint_not_removed(ledger: _Ledger, plan: SessionChangePlan) -> None:
        """Refuse a K1 continuation of a checkpoint whose state removal is committed.

        The source orders K1 before payload removal under the storage lock and
        publishes K1 before the removal, so a removal committed first proves the
        state was gone when the continuation would have read it (ticket 47 K4).
        """
        if plan.continuation is None:
            return
        checkpoint = plan.continuation.checkpointId
        if any(
            t.terminal is not None
            and isinstance(t.terminal.signed.record.data, WorkerCheckpointStateRemovedCapsule)
            and t.terminal.signed.record.data.checkpointId == checkpoint
            for t in ledger.transactions.naming(checkpoint)
        ):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _checkpoint_parent(
        ledger: _Ledger,
        plan: WorkerCheckpointPlan,
        service_id: str | None,
        key_id: str | None,
        before_sequence: int | None = None,
    ) -> None:
        """Validate the latest channel at reservation time, including historical publication."""
        cut = before_sequence if before_sequence is not None else ledger.anchor.headSequence + 1
        if any(
            isinstance(t.intent.signed.record.data, WorkerStopIntents)
            and t.intent.signed.record.data.stopping.jobId == plan.jobId
            and t.intent.signed.record.sequence < cut
            for t in ledger.transactions.naming(plan.jobId)
        ):
            raise ServiceFault("journal_conflict", 409)
        initials = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and t.terminal.signed.record.sequence < cut
            and isinstance(t.terminal.signed.record.data, WorkerLaunchClaimedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        previous = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and t.terminal.signed.record.sequence < cut
            and isinstance(t.terminal.signed.record.data, WorkerSessionReplacedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        if len(initials) != 1:
            raise ServiceFault("journal_conflict", 409)
        initial = initials[0]
        head = max(previous, key=lambda item: item.record.sequence) if previous else initial
        if (initial.record.producerServiceId, initial.record.producerKeyId) != (service_id, key_id):
            raise ServiceFault("journal_conflict", 409)
        if not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
            raise ServiceFault("journal_conflict", 409)
        prior = (
            head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
        )
        try:
            validate_worker_checkpoint_parent(
                plan, initial.record.data, prior, initial.recordHash, head.recordHash
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    def _reserve_checkpoint(
        self,
        request: RpcRequest,
        intent: WorkerCheckpointIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedWorkerCheckpoint:
        """Retain the first checkpoint ID and original bounds across ambiguous replies."""
        if source.role != "producer" or not set(intent.scopes) <= set(source.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if (
            request.authorityRef.kind != "agent"
            or request.authorityRef.id != intent.checkpoint.providerAgentId
            or intent.transactionId
            != worker_checkpoint_transaction_id(request.authorityRef, intent.checkpoint)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, WorkerCheckpointIntent) or (
                prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedWorkerCheckpoint(
                intentReceipt=existing.intent.receipt, checkpoint=prior.checkpoint
            )
        self._checkpoint_parent(ledger, intent.checkpoint, source.serviceId, source.keyId)
        if any(
            isinstance(t.intent.signed.record.data, WorkerCheckpointIntent)
            and t.intent.signed.record.data.checkpoint.checkpointId
            == intent.checkpoint.checkpointId
            for t in ledger.transactions.naming(intent.checkpoint.checkpointId)
        ):
            raise ServiceFault("journal_conflict", 409)
        entry = self._entry(self._record(ledger, request, intent))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedWorkerCheckpoint(intentReceipt=entry.receipt, checkpoint=intent.checkpoint)

    @staticmethod
    def _terminal_by_hash(ledger: _Ledger, record_hash: str) -> SignedRecord | None:
        """Return the committed terminal record with this exact record hash, if any."""
        entry = ledger.entries.by_hash(record_hash)
        return entry.signed if entry is not None and entry.signed.record.phase == "commit" else None

    @classmethod
    def _delivery_parent(
        cls,
        ledger: _Ledger,
        plan: DeliveryChangePlan,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Authenticate a delivery change's parent link (ticket 48 decision 16).

        A root change (receipt, enqueue, adoption) names no parent. Every other
        change must name a committed terminal of the same producer whose typed
        delivery capsule describes the same row and whose recorded result is
        exactly this plan's ``before`` state: a forged, foreign or stale parent
        is a conflict. The custodian never projects delivery state; latest-head
        and fork detection across the chain belong to ticket 49's joins.
        """
        if plan.parentHash is None:
            return
        signed = cls._terminal_by_hash(ledger, plan.parentHash)
        if signed is None:
            raise ServiceFault("journal_conflict", 409)
        parent = signed.record.data
        if (
            (signed.record.producerServiceId, signed.record.producerKeyId) != (service_id, key_id)
            or not isinstance(parent, DeliveryChangeCapsule)
            or parent.plan.family != plan.family
            or parent.plan.subjectId != plan.subjectId
            or parent.after != plan.before
        ):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _session_job(data: Any) -> str | None:
        """Name the stable job a committed worker or session terminal belongs to."""
        if isinstance(
            data, (WorkerLaunchClaimedCapsule, WorkerSessionReplacedCapsule, WorkerStoppedCapsules)
        ):
            return str(data.jobId)
        if isinstance(data, SessionChangeCapsule):
            after = data.after
            return str(after.jobId)
        return None

    @classmethod
    def _session_chain(
        cls,
        ledger: _Ledger,
        plan: SessionChangePlan,
        after: SessionState | None,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Authenticate a session change's job root and parent link (ticket 47 decision 13).

        A published root must be a committed terminal of the same producer that
        roots this stable job: ticket 31's first launch, a K1 continuation or a
        D1 decision preparation. The parent must be a committed terminal of the
        same producer and the same job. K1 must bind the previous job's committed
        stop and its checkpoint's committed creation. An unpublished or
        uncaptured root (mandatory I3 only) carries no proof to check and never
        authorizes a dependent use. Latest-head and fork detection across the
        chain belong to ticket 49's joins; they are not decided here.
        """
        producer = (service_id, key_id)
        cls._checkpoint_not_removed(ledger, plan)

        def committed(record_hash: str) -> SignedRecord:
            signed = cls._terminal_by_hash(ledger, record_hash)
            if (
                signed is None
                or (
                    signed.record.producerServiceId,
                    signed.record.producerKeyId,
                )
                != producer
            ):
                raise ServiceFault("journal_conflict", 409)
            return signed

        if plan.continuation is not None:
            facts = plan.continuation
            stop = committed(facts.previousStopRecordHash).record.data
            stopped = isinstance(stop, WorkerStoppedCapsules) or (
                isinstance(stop, SessionChangeCapsule)
                and isinstance(stop.after, JobChannelState)
                and stop.after.jobState == "stopped"
            )
            creation = committed(facts.checkpointCreationRecordHash).record.data
            created = (
                isinstance(creation, WorkerCheckpointCreatedCapsule)
                and creation.checkpointId == facts.checkpointId
                and creation.jobId == facts.previousJobId
            ) or (
                isinstance(creation, SessionChangeCapsule)
                and isinstance(creation.after, CheckpointState)
                and creation.after.checkpointId == facts.checkpointId
                and creation.after.jobId == facts.previousJobId
            )
            if not stopped or cls._session_job(stop) != facts.previousJobId or not created:
                raise ServiceFault("journal_conflict", 409)
        root = plan.root
        if root is None or root.state != "published" or root.recordHash is None:
            return
        job = (
            after.jobId
            if isinstance(after, CheckpointState)
            else None
            if plan.family == "worker_checkpoints"
            else plan.subjectId
        )
        anchor = committed(root.recordHash).record.data
        if root.origin == "worker_launch":
            rooted = isinstance(anchor, WorkerLaunchClaimedCapsule)
        else:
            rooted = isinstance(anchor, SessionChangeCapsule) and (
                anchor.plan.operation == root.origin
            )
        if not rooted or (job is not None and cls._session_job(anchor) != job):
            raise ServiceFault("journal_conflict", 409)
        if plan.parentHash is None:
            raise ServiceFault("journal_conflict", 409)
        parent_job = cls._session_job(committed(plan.parentHash).record.data)
        if parent_job is None or parent_job != cls._session_job(anchor):
            raise ServiceFault("journal_conflict", 409)

    @staticmethod
    def _stop_parent(
        ledger: _Ledger,
        plan: WorkerStopPlan,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Join the last committed generation and the original supervisor/job claim."""
        initials = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and isinstance(t.terminal.signed.record.data, WorkerLaunchClaimedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        previous = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and isinstance(t.terminal.signed.record.data, WorkerSessionReplacedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        if len(initials) != 1:
            raise ServiceFault("journal_conflict", 409)
        initial = initials[0]
        head = max(previous, key=lambda value: value.record.sequence) if previous else initial
        if (initial.record.producerServiceId, initial.record.producerKeyId) != (service_id, key_id):
            raise ServiceFault("journal_conflict", 409)
        if not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
            raise ServiceFault("journal_conflict", 409)
        prior = (
            head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
        )
        try:
            validate_worker_stop_parent(
                plan, initial.record.data, prior, initial.recordHash, head.recordHash
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _session_parent(
        ledger: _Ledger,
        plan: WorkerSessionReplacementPlan,
        service_id: str | None,
        key_id: str | None,
    ) -> None:
        """Join the last committed generation and the original supervisor/job claim."""
        if any(
            isinstance(t.intent.signed.record.data, WorkerStopIntents)
            and t.intent.signed.record.data.stopping.jobId == plan.jobId
            for t in ledger.transactions.naming(plan.jobId)
        ):
            raise ServiceFault("journal_conflict", 409)

        initials = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and isinstance(t.terminal.signed.record.data, WorkerLaunchClaimedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        previous = [
            t.terminal.signed
            for t in ledger.transactions.naming(plan.jobId)
            if t.terminal is not None
            and isinstance(t.terminal.signed.record.data, WorkerSessionReplacedCapsule)
            and t.terminal.signed.record.data.jobId == plan.jobId
        ]
        if len(initials) != 1:
            raise ServiceFault("journal_conflict", 409)
        initial = initials[0]
        head = max(previous, key=lambda value: value.record.sequence) if previous else initial
        if (initial.record.producerServiceId, initial.record.producerKeyId) != (service_id, key_id):
            raise ServiceFault("journal_conflict", 409)
        if not isinstance(initial.record.data, WorkerLaunchClaimedCapsule):
            raise ServiceFault("journal_conflict", 409)
        prior = (
            head.record.data if isinstance(head.record.data, WorkerSessionReplacedCapsule) else None
        )
        try:
            validate_worker_session_parent(
                plan, initial.record.data, prior, initial.recordHash, head.recordHash
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None

    @staticmethod
    def _session_target(ledger: _Ledger, intent: WorkerSessionReplacementIntent) -> None:
        """Reserve each public channel identity once, including unresolved reservations."""
        target = intent.replacement.nextSessionId
        for transaction in ledger.transactions.naming(target):
            prior = transaction.intent.signed.record.data
            if isinstance(prior, WorkerLaunchIntent) and target in {
                prior.launch.jobId,
                prior.launch.attemptId,
                prior.launch.sessionId,
                prior.launch.resultId,
            }:
                raise ServiceFault("journal_conflict", 409)
            if (
                isinstance(prior, WorkerSessionReplacementIntent)
                and prior.transactionId != intent.transactionId
                and prior.replacement.nextSessionId == target
            ):
                raise ServiceFault("journal_conflict", 409)

    def _reserve_stop(
        self,
        request: RpcRequest,
        intent: WorkerStopIntents,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> AppendReceipt | ReservedWorkerReconciledStop:
        """Reserve one exact genuine supervisor outcome before task/capacity release."""
        if source.role != "producer" or not set(intent.scopes) <= set(source.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if (
            request.authorityRef.kind != "agent"
            or request.authorityRef.id != intent.stopping.providerAgentId
            or intent.transactionId
            != worker_stop_transaction_id(request.authorityRef, intent.stopping.jobId)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if isinstance(intent, WorkerReconcileStopIntent):
                if (
                    not isinstance(prior, WorkerReconcileStopIntent)
                    or prior.stopping.stable_binding() != intent.stopping.stable_binding()
                ):
                    raise ServiceFault("journal_conflict", 409)
                if existing.intent.receipt is None:
                    raise ServiceFault("journal_unavailable")
                return ReservedWorkerReconciledStop(
                    intentReceipt=existing.intent.receipt, reconciliation=prior.stopping
                )
            if prior != intent:
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return existing.intent.receipt
        self._stop_parent(ledger, intent.stopping, source.serviceId, source.keyId)
        entry = self._entry(self._record(ledger, request, intent))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        if isinstance(intent, WorkerReconcileStopIntent):
            return ReservedWorkerReconciledStop(
                intentReceipt=entry.receipt, reconciliation=intent.stopping
            )
        return entry.receipt

    def _reserve_session(
        self,
        request: RpcRequest,
        intent: WorkerSessionReplacementIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedWorkerSessionReplacement:
        """Retain one first task identity across duplicate proposals and source loss."""
        if source.role != "producer" or not set(intent.scopes) <= set(source.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if (
            request.authorityRef.kind != "agent"
            or request.authorityRef.id != intent.replacement.providerAgentId
            or intent.transactionId
            != worker_session_transaction_id(request.authorityRef, intent.replacement)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, WorkerSessionReplacementIntent) or (
                prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedWorkerSessionReplacement(
                intentReceipt=existing.intent.receipt, replacement=prior.replacement
            )
        self._session_parent(ledger, intent.replacement, source.serviceId, source.keyId)
        self._session_target(ledger, intent)
        entry = self._entry(self._record(ledger, request, intent))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedWorkerSessionReplacement(
            intentReceipt=entry.receipt, replacement=intent.replacement
        )

    def _reserve_launch(
        self,
        request: RpcRequest,
        intent: WorkerLaunchIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedWorkerLaunch:
        """Retain one first task identity across duplicate proposals and source loss."""
        if source.role != "producer" or not set(intent.scopes) <= set(source.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if (
            request.authorityRef.kind != "agent"
            or request.authorityRef.id != intent.launch.providerAgentId
            or intent.transactionId
            != worker_launch_transaction_id(request.authorityRef, intent.launch)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, WorkerLaunchIntent) or (
                prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedWorkerLaunch(intentReceipt=existing.intent.receipt, launch=prior.launch)
        self._launch_target(ledger, intent)
        entry = self._entry(self._record(ledger, request, intent))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedWorkerLaunch(intentReceipt=entry.receipt, launch=intent.launch)

    @staticmethod
    def _acceptance_target(ledger: _Ledger, intent: TaskAcceptanceIntent) -> None:
        """Bind each task ID to only one original acceptance intent."""
        named = [intent.acceptance.taskRef.taskId]
        if isinstance(intent.acceptance, ApprovedTaskAcceptancePlan):
            named.append(intent.acceptance.approval.approvalId)
        for transaction in ledger.transactions.naming(*named):
            prior = transaction.intent.signed.record.data
            if (
                isinstance(prior, TaskAcceptanceIntent)
                and prior.transactionId != intent.transactionId
                and (
                    prior.acceptance.taskRef == intent.acceptance.taskRef
                    or (
                        isinstance(prior.acceptance, ApprovedTaskAcceptancePlan)
                        and isinstance(intent.acceptance, ApprovedTaskAcceptancePlan)
                        and prior.acceptance.approval.approvalId
                        == intent.acceptance.approval.approvalId
                    )
                )
            ):
                raise ServiceFault("journal_conflict", 409)

    def _reserve_acceptance(
        self,
        request: RpcRequest,
        intent: TaskAcceptanceIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedTaskAcceptance:
        """Retain one first task identity across duplicate proposals and source loss."""
        if source.role != "producer" or not set(intent.scopes) <= set(source.scopes):
            raise ServiceFault("journal_forbidden", 403)
        if (
            request.authorityRef.kind != "agent"
            or request.authorityRef.id != intent.acceptance.providerAgentId
            or intent.transactionId
            != task_acceptance_transaction_id(request.authorityRef, intent.acceptance)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, TaskAcceptanceIntent) or (
                prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedTaskAcceptance(
                intentReceipt=existing.intent.receipt, acceptance=prior.acceptance
            )
        self._acceptance_target(ledger, intent)
        entry = self._entry(self._record(ledger, request, intent))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedTaskAcceptance(intentReceipt=entry.receipt, acceptance=intent.acceptance)

    def _reserve_task(
        self,
        request: RpcRequest,
        intent: AllocationTaskIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedAllocationTask:
        """Pin the first complete proof for an exact source CAS and closure target."""
        if (
            source.role != "producer"
            or "accounting" not in source.scopes
            or request.authorityRef.kind != "agent"
        ):
            raise ServiceFault("journal_forbidden", 403)
        if intent.transactionId != allocation_task_transaction_id(
            request.authorityRef, intent.reconciliation
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, AllocationTaskIntent) or (
                prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedAllocationTask(
                intentReceipt=existing.intent.receipt, reconciliation=prior.reconciliation
            )
        record = self._record(ledger, request, intent)
        self._task_parent(ledger, intent.reconciliation, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedAllocationTask(
            intentReceipt=entry.receipt, reconciliation=intent.reconciliation
        )

    def _reserve_collection_plan(
        self,
        request: ReserveCollectionPlanRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedCollectionPlan:
        """Pin the first plan and its intent together before any covered source write.

        A later proposal is never an instruction to refresh the first collection
        clock. Only exact stable inputs may recover that same independently
        durable plan, including when its deadline has subsequently expired.
        """
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        collection = request.collectionRequest
        if collection.transactionId != collection_transaction_id(
            request.authorityRef, collection.inputs.contentId
        ):
            raise ServiceFault("journal_conflict", 409)
        stable_binding = collection.inputs.stable_binding()
        existing = ledger.transactions.get(collection.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if (
                not isinstance(prior, CollectionPlanIntent)
                or prior.inputs != collection.inputs
                or prior.requestBindingSha256 != stable_binding
            ):
                raise ServiceFault("journal_conflict", 409)
            receipt = existing.intent.receipt
            if receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedCollectionPlan(
                kind="original_collection_reserved",
                intentReceipt=receipt,
                requestBindingSha256=prior.requestBindingSha256,
                collectionPlan=prior.collectionPlan,
            )

        # Do not perform this temporal admission check before looking up a
        # durable first plan. An expired prior plan remains retrievable evidence;
        # a new intent with an already-expired proposal grants no useful custody.
        now = datetime.now(UTC)
        proposal = collection.proposal
        if (
            datetime.fromisoformat(proposal.collectedAt) > now
            or min(
                datetime.fromisoformat(proposal.originalDeleteBy),
                datetime.fromisoformat(proposal.effectiveDeleteBy),
                datetime.fromisoformat(collection.inputs.requiredDeleteBy),
            )
            <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        try:
            capsule = collection_capsule(collection.inputs, proposal)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        planned = CollectionPlanIntent(
            kind="original_collection_planned",
            transactionId=collection.transactionId,
            bindingSha256=capsule.transition_binding(),
            requestBindingSha256=stable_binding,
            scopes=["deletion"],
            entities=[EntityRef(family="registered_content", id=collection.inputs.contentId)],
            inputs=collection.inputs,
            collectionPlan=proposal,
        )
        record = self._record(ledger, request, planned)
        self._collection_target(ledger, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedCollectionPlan(
            kind="original_collection_reserved",
            intentReceipt=entry.receipt,
            requestBindingSha256=stable_binding,
            collectionPlan=proposal,
        )

    def _reserve_file_collection_plan(
        self,
        request: ReserveFileCollectionPlanRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedFileCollectionPlan:
        """Pin the first plan and its intent together before any covered source write.

        A later proposal is never an instruction to refresh the first collection
        clock. Only exact stable inputs may recover that same independently
        durable plan, including when its deadline has subsequently expired.
        """
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        collection = request.collectionRequest
        if collection.transactionId != file_collection_transaction_id(
            request.authorityRef, collection.inputs.contentId
        ):
            raise ServiceFault("journal_conflict", 409)
        stable_binding = collection.inputs.stable_binding()
        existing = ledger.transactions.get(collection.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if (
                not isinstance(prior, FileCollectionPlanIntent)
                or prior.inputs != collection.inputs
                or prior.requestBindingSha256 != stable_binding
            ):
                raise ServiceFault("journal_conflict", 409)
            receipt = existing.intent.receipt
            if receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedFileCollectionPlan(
                kind="file_collection_reserved",
                intentReceipt=receipt,
                requestBindingSha256=prior.requestBindingSha256,
                inputs=prior.inputs,
                collectionPlan=prior.collectionPlan,
            )

        # Do not perform this temporal admission check before looking up a
        # durable first plan. An expired prior plan remains retrievable evidence;
        # a new intent with an already-expired proposal grants no useful custody.
        now = datetime.now(UTC)
        proposal = collection.proposal
        if (
            datetime.fromisoformat(proposal.collectedAt) > now
            or min(
                datetime.fromisoformat(proposal.originalDeleteBy),
                datetime.fromisoformat(proposal.effectiveDeleteBy),
                datetime.fromisoformat(collection.inputs.requiredDeleteBy),
            )
            <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        try:
            capsule = file_collection_binding(collection.inputs, proposal)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        planned = FileCollectionPlanIntent(
            kind="file_collection_planned",
            transactionId=collection.transactionId,
            bindingSha256=capsule,
            requestBindingSha256=stable_binding,
            scopes=["deletion"],
            entities=[EntityRef(family="registered_content", id=collection.inputs.contentId)],
            inputs=collection.inputs,
            collectionPlan=proposal,
        )
        record = self._record(ledger, request, planned)
        self._collection_target(ledger, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedFileCollectionPlan(
            kind="file_collection_reserved",
            intentReceipt=entry.receipt,
            requestBindingSha256=stable_binding,
            inputs=collection.inputs,
            collectionPlan=proposal,
        )

    def _reserve_task_derivation(
        self,
        request: RpcRequest,
        intent: TaskDerivationPlanIntent,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedTaskDerivationPlan:
        """Pin the first task-derivation plan and its intent before any covered source write.

        Exact stable inputs recover an earlier first plan, even after it expires;
        a later proposal never refreshes its clock. Explicit sources must be
        committed captured parents. The task parent is an observation that custody
        cannot verify, so it is retained as uncaptured rather than joined.
        """
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        if request.authorityRef.kind != "agent" or (
            intent.transactionId
            != task_derivation_transaction_id(request.authorityRef, intent.inputs.contentId)
        ):
            raise ServiceFault("journal_conflict", 409)
        existing = ledger.transactions.get(intent.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if (
                not isinstance(prior, TaskDerivationPlanIntent)
                or prior.inputs != intent.inputs
                or prior.requestBindingSha256 != intent.requestBindingSha256
            ):
                raise ServiceFault("journal_conflict", 409)
            receipt = existing.intent.receipt
            if receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedTaskDerivationPlan(
                intentReceipt=receipt,
                requestBindingSha256=prior.requestBindingSha256,
                collectionPlan=prior.collectionPlan,
            )
        # Temporal admission follows the first-plan lookup, as for other phases.
        now = datetime.now(UTC)
        proposal = intent.collectionPlan
        if (
            datetime.fromisoformat(proposal.collectedAt) > now
            or min(
                datetime.fromisoformat(proposal.originalDeleteBy),
                datetime.fromisoformat(proposal.effectiveDeleteBy),
                datetime.fromisoformat(intent.inputs.requiredDeleteBy),
            )
            <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        record = self._record(ledger, request, intent)
        self._collection_target(ledger, record)
        self._derived_parents(ledger, intent, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedTaskDerivationPlan(
            intentReceipt=entry.receipt,
            requestBindingSha256=intent.requestBindingSha256,
            collectionPlan=proposal,
        )

    def _reserve_derived_collection_plan(
        self,
        request: ReserveDerivedCollectionPlanRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedDerivedCollectionPlan:
        """Pin the first plan and its intent together before any covered source write.

        A later proposal is never an instruction to refresh the first collection
        clock. Only exact stable inputs may recover that same independently
        durable plan, including when its deadline has subsequently expired.
        """
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        collection = request.collectionRequest
        if collection.transactionId != derived_collection_transaction_id(
            request.authorityRef, collection.inputs.contentId
        ):
            raise ServiceFault("journal_conflict", 409)
        stable_binding = collection.inputs.stable_binding()
        existing = ledger.transactions.get(collection.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if (
                not isinstance(prior, DerivedCollectionPlanIntent)
                or prior.inputs != collection.inputs
                or prior.requestBindingSha256 != stable_binding
            ):
                raise ServiceFault("journal_conflict", 409)
            receipt = existing.intent.receipt
            if receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedDerivedCollectionPlan(
                kind="derived_collection_reserved",
                intentReceipt=receipt,
                requestBindingSha256=prior.requestBindingSha256,
                collectionPlan=prior.collectionPlan,
            )

        # Do not perform this temporal admission check before looking up a
        # durable first plan. An expired prior plan remains retrievable evidence;
        # a new intent with an already-expired proposal grants no useful custody.
        now = datetime.now(UTC)
        proposal = collection.proposal
        if (
            datetime.fromisoformat(proposal.collectedAt) > now
            or min(
                datetime.fromisoformat(proposal.originalDeleteBy),
                datetime.fromisoformat(proposal.effectiveDeleteBy),
                datetime.fromisoformat(collection.inputs.requiredDeleteBy),
            )
            <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        try:
            capsule = derived_collection_capsule(collection.inputs, proposal)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        planned = DerivedCollectionPlanIntent(
            kind="derived_collection_planned",
            transactionId=collection.transactionId,
            bindingSha256=capsule.transition_binding(),
            requestBindingSha256=stable_binding,
            scopes=["deletion"],
            entities=[EntityRef(family="registered_content", id=collection.inputs.contentId)],
            inputs=collection.inputs,
            collectionPlan=proposal,
        )
        record = self._record(ledger, request, planned)
        self._collection_target(ledger, record)
        self._derived_parents(ledger, planned, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedDerivedCollectionPlan(
            kind="derived_collection_reserved",
            intentReceipt=entry.receipt,
            requestBindingSha256=stable_binding,
            collectionPlan=proposal,
        )

    def _reserve_allocation_plan(
        self,
        request: ReserveAllocationPlanRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedAllocationPlan:
        """Pin first issuance before SQL without granting a new unit on an exact retry."""
        if source.role != "producer" or "accounting" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        allocation = request.allocationRequest
        inputs, proposal = allocation.inputs, allocation.proposal
        if allocation.transactionId != allocation_transaction_id(
            request.authorityRef, inputs.goalId, inputs.requesterAgentId, inputs.requestId
        ):
            raise ServiceFault("journal_conflict", 409)
        stable_binding = inputs.stable_binding()
        existing = ledger.transactions.get(allocation.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if (
                not isinstance(prior, AllocationPlanIntent)
                or prior.inputs != inputs
                or prior.requestBindingSha256 != stable_binding
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedAllocationPlan(
                intentReceipt=existing.intent.receipt,
                requestBindingSha256=prior.requestBindingSha256,
                inputs=prior.inputs,
                allocationPlan=prior.allocationPlan,
            )
        now = datetime.now(UTC)
        if (
            datetime.fromisoformat(proposal.issuedAt) > now
            or datetime.fromisoformat(inputs.acceptBy) <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        try:
            capsule = allocation_capsule(inputs, proposal)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        planned = AllocationPlanIntent(
            transactionId=allocation.transactionId,
            bindingSha256=capsule.transition_binding(),
            requestBindingSha256=stable_binding,
            scopes=["accounting"],
            entities=[
                EntityRef(family="goals", id=inputs.goalId),
                EntityRef(family="request_allocations", id=proposal.allocationId),
            ],
            inputs=inputs,
            allocationPlan=proposal,
        )
        entry = self._entry(self._record(ledger, request, planned))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedAllocationPlan(
            intentReceipt=entry.receipt,
            requestBindingSha256=stable_binding,
            inputs=inputs,
            allocationPlan=proposal,
        )

    def _reserve_retention_floor(
        self,
        request: ReserveRetentionFloorRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> AppendReceipt:
        """Retain one exact revision-scoped floor before the covered policy SQL commit."""
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        floor_request = request.floorRequest
        if floor_request.transactionId != retention_floor_transaction_id(
            request.authorityRef, floor_request.capsule.operationId
        ):
            raise ServiceFault("journal_conflict", 409)
        planned = OriginalRetentionFloorIntent(
            transactionId=floor_request.transactionId,
            bindingSha256=floor_request.capsule.transition_binding(),
            requestBindingSha256=floor_request.requestBindingSha256,
            scopes=["deletion"],
            entities=[EntityRef(family="retention_policy", id=request.authorityRef.id)],
            floor=floor_request.capsule,
        )
        existing = ledger.transactions.get(planned.transactionId)
        if existing is not None:
            self._owner(existing, source)
            if existing.intent.signed.record.data != planned:
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return existing.intent.receipt
        entry = self._entry(self._record(ledger, request, planned))
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return entry.receipt

    def _reserve_allocation_close(
        self, request: ReserveAllocationCloseRpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> AppendReceipt:
        """Reserve exact closure with terminal space before source reservation release."""
        if source.role != "producer" or "accounting" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        close = request.closeRequest
        if close.transactionId != allocation_close_transaction_id(
            request.authorityRef, close.capsule.allocationId
        ):
            raise ServiceFault("journal_conflict", 409)
        planned = AllocationClaimCloseIntent(
            transactionId=close.transactionId,
            bindingSha256=close.capsule.transition_binding(),
            scopes=["accounting"],
            entities=[
                EntityRef(family="goals", id=close.capsule.goalId),
                EntityRef(family="request_allocations", id=close.capsule.allocationId),
            ],
            closure=close.capsule,
        )
        existing = ledger.transactions.get(planned.transactionId)
        if existing is not None:
            self._owner(existing, source)
            if existing.intent.signed.record.data != planned:
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return existing.intent.receipt
        record = self._record(ledger, request, planned)
        self._closure_issue(ledger, close.capsule, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return entry.receipt

    def _reserve_allocation_claim(
        self, request: ReserveAllocationClaimRpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> ReservedAllocationClaim:
        """Pin the first exact provider claim before SQL without refreshing retry time."""
        if source.role != "producer" or "accounting" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        claim_request = request.claimRequest
        proposal = claim_request.claim
        if claim_request.transactionId != allocation_claim_transaction_id(
            request.authorityRef, proposal.allocationId
        ):
            raise ServiceFault("journal_conflict", 409)
        stable_binding = proposal.stable_binding()
        existing = ledger.transactions.get(claim_request.transactionId)
        if existing is not None:
            self._owner(existing, source)
            prior = existing.intent.signed.record.data
            if not isinstance(prior, AllocationClaimIntent) or (
                prior.requestBindingSha256 != stable_binding
            ):
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedAllocationClaim(
                intentReceipt=existing.intent.receipt,
                requestBindingSha256=prior.requestBindingSha256,
                claim=prior.claim,
            )
        # A retry recovers history above; a fresh intent cannot invent a claim
        # after its bound or promise a future claim time.
        now = datetime.now(UTC)
        if datetime.fromisoformat(proposal.claimedAt) > now or (
            datetime.fromisoformat(proposal.expiresAt) <= now
        ):
            raise ServiceFault("journal_invalid_request", 400)
        planned = AllocationClaimIntent(
            transactionId=claim_request.transactionId,
            bindingSha256=proposal.transition_binding(),
            requestBindingSha256=stable_binding,
            scopes=["accounting"],
            entities=[
                EntityRef(family="goals", id=proposal.goalId),
                EntityRef(family="request_allocations", id=proposal.allocationId),
            ],
            claim=proposal,
        )
        record = self._record(ledger, request, planned)
        self._claim_issue(ledger, proposal, record)
        # An already committed definite closure cannot become a claimed reservation.
        closed = ledger.transactions.get(
            allocation_close_transaction_id(request.authorityRef, proposal.allocationId)
        )
        if closed is not None:
            raise ServiceFault("journal_conflict", 409)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedAllocationClaim(
            intentReceipt=entry.receipt, requestBindingSha256=stable_binding, claim=proposal
        )

    def _commit_file_collection(
        self, request: CommitFileCollectionRpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> AppendReceipt:
        """Accept availability only after the source's verified durable completion fact."""
        if source.role != "producer" or "deletion" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        receipt, completion = request.receipt, request.completion
        transaction = ledger.transactions.get(receipt.transactionId)
        if transaction is None:
            raise ServiceFault("journal_not_found", 404)
        self._owner(transaction, source)
        planned = transaction.intent.signed.record.data
        if (
            not isinstance(planned, FileCollectionPlanIntent)
            or receipt != transaction.intent.receipt
        ):
            raise ServiceFault("journal_conflict", 409)
        try:
            validate_file_completion(
                planned.inputs,
                planned.collectionPlan,
                completion,
                transaction.intent.signed.recordHash,
            )
        except ValueError:
            raise ServiceFault("journal_conflict", 409) from None
        if transaction.terminal is not None:
            if transaction.terminal.signed.record.data != completion:
                raise ServiceFault("journal_conflict", 409)
            if transaction.terminal.receipt is None:
                raise ServiceFault("journal_unavailable")
            return transaction.terminal.receipt
        if datetime.fromisoformat(completion.availableAt) > datetime.now(UTC):
            raise ServiceFault("journal_invalid_request", 400)
        entry = self._entry(self._record(ledger, request, completion))
        self._append(ledger, entry, pending_delta=-1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return entry.receipt

    def _reserve_allocation_observation(
        self,
        request: ReserveAllocationObservationRpcRequest,
        source: SourceRegistration,
        ledger: _Ledger,
    ) -> ReservedAllocationObservation:
        """Retain one exact first provider decision before source mutation or slot reuse."""
        if source.role != "producer" or "accounting" not in source.scopes:
            raise ServiceFault("journal_forbidden", 403)
        proposed = request.observationRequest
        observation = proposed.observation
        if proposed.transactionId != allocation_observation_transaction_id(
            request.authorityRef, observation.allocationId
        ):
            raise ServiceFault("journal_conflict", 409)
        planned = AllocationObservationIntent(
            transactionId=proposed.transactionId,
            bindingSha256=observation.transition_binding(),
            scopes=["accounting"],
            entities=[
                EntityRef(family="goals", id=observation.goalId),
                EntityRef(family="request_allocations", id=observation.allocationId),
            ],
            observation=observation,
        )
        existing = ledger.transactions.get(planned.transactionId)
        if existing is not None:
            self._owner(existing, source)
            if existing.intent.signed.record.data != planned:
                raise ServiceFault("journal_conflict", 409)
            if existing.intent.receipt is None:
                raise ServiceFault("journal_unavailable")
            return ReservedAllocationObservation(
                intentReceipt=existing.intent.receipt, observation=observation
            )
        if datetime.fromisoformat(observation.acceptanceObservation.observedAt) > datetime.now(UTC):
            raise ServiceFault("journal_invalid_request", 400)
        record = self._record(ledger, request, planned)
        self._observation_parents(ledger, record)
        entry = self._entry(record)
        self._append(ledger, entry, pending_delta=1)
        if entry.receipt is None:
            raise ServiceFault("journal_unavailable")
        return ReservedAllocationObservation(intentReceipt=entry.receipt, observation=observation)

    def _baseline_chunk(
        self, request: ReadBaselineRpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> BaselineChunk:
        """Disclose control state only to an active reader registered for every scope."""
        if source.role != "reader" or not set(get_args(Scope)).issubset(set(source.scopes)):
            raise ServiceFault("journal_forbidden", 403)
        pinned = ledger.registration.baseline
        if pinned is None or pinned.fileSha256 != request.baselineHash:
            raise ServiceFault("journal_not_found", 404)
        baseline = self._registered_baseline(ledger.registration)
        if request.offset > pinned.fileBytes:
            raise ServiceFault("journal_invalid_request", 400)
        value = baseline.read_chunk(request.offset, request.limit)
        return BaselineChunk(
            baseline=pinned,
            offset=request.offset,
            data=base64.b64encode(value).decode("ascii"),
            eof=request.offset + len(value) == pinned.fileBytes,
        )

    def _records(
        self, request: RpcRequest, source: SourceRegistration, ledger: _Ledger
    ) -> RecordPage:
        """Read one bounded contiguous page under current whole-stream reader authority.

        Never filter inaccessible records into a misleading gap-free suffix.
        The cached scope union is rebuilt only from verified signed records and
        compared with the freshly registered reader on every request.
        """
        if source.role != "reader" or not ledger.scopes.issubset(set(source.scopes)):
            raise ServiceFault("journal_forbidden", 403)
        after, limit = request.afterSequence, request.limit
        if after is None or limit is None or after > ledger.anchor.headSequence:
            raise ServiceFault("journal_invalid_request", 400)
        previous = ZERO_HASH if after == 0 else ledger.entries.hash_at(after)

        def page(records: list[SignedRecord]) -> RecordPage:
            return RecordPage(
                authorityRef=ledger.registration.authorityRef,
                streamId=ledger.registration.streamId,
                epoch=ledger.anchor.epoch,
                afterSequence=after,
                previousHash=previous,
                headSequence=ledger.anchor.headSequence,
                headHash=ledger.anchor.headHash,
                records=records,
            )

        if after == ledger.anchor.headSequence:
            return page([])
        selected: list[SignedRecord] = []
        size = 0
        for entry in ledger.entries[after : after + limit]:
            if not selected:
                # Ed25519 signatures have exactly 88 canonical base64 characters.
                # Measure the full response envelope, not just its records: future
                # large accepted capsules must remain readable under MAX_FRAME.
                envelope = RpcResponse(
                    requestHash=digest(REQUEST_DOMAIN, request),
                    keyId=self.config.recordKeyId,
                    result=page([entry.signed]),
                    signature="A" * 88,
                )
                size = len(canonical(envelope))
            else:
                # In canonical form, one more list item adds its own bytes and a comma.
                size += 1 + len(canonical(entry.signed))
            if size > MAX_FRAME:
                break
            selected.append(entry.signed)
        if not selected:
            raise ServiceFault("journal_capacity_exceeded")
        return page(selected)

    def _authorize(
        self,
        signed: SignedRequest
        | SignedBaselineReadRequest
        | SignedCoverageLostRequest
        | SignedCollectionPlanRequest
        | SignedDerivedCollectionPlanRequest
        | SignedFileCollectionPlanRequest
        | SignedFileCollectionCommitRequest
        | SignedAllocationPlanRequest
        | SignedRetentionFloorRequest
        | SignedAllocationCloseRequest
        | SignedAllocationClaimRequest
        | SignedAllocationObservationRequest,
        peer_uid: int,
        registry: OperatorRegistry,
    ) -> tuple[SourceRegistration, _Ledger]:
        request = signed.request
        registration = next(
            (
                registration
                for registration in registry.authorities
                if registration.authorityRef == request.authorityRef
            ),
            None,
        )
        if registration is None:
            raise ServiceFault("journal_identity_mismatch", 403)
        if request.streamId != registration.streamId or request.epoch != registration.activeEpoch:
            raise ServiceFault("journal_epoch_mismatch", 403)
        # Client profiles pin a minimum, not an exact global revision. Identity,
        # key, UID and scopes still come from the current live registry below.
        if request.registryRevision > registry.registryRevision:
            raise ServiceFault("journal_identity_mismatch", 403)
        source = next(
            (
                source
                for source in registration.sources
                if source.serviceId == request.serviceId
                and source.keyId == request.keyId
                and source.uid == peer_uid
                and source.state == "active"
            ),
            None,
        )
        if source is None:
            raise ServiceFault("journal_identity_mismatch", 403)
        verify(source.publicKey, REQUEST_DOMAIN, request, signed.signature)
        return source, self._ledgers[registration.streamId]

    def _handle(self, connection: socket.socket) -> None:
        _, peer_uid, _ = peer_credentials(connection)
        connection.settimeout(self.config.requestSeconds)
        signed = _REQUESTS.validate_python(recv_frame(connection))
        request_hash = digest(REQUEST_DOMAIN, signed.request)
        result: (
            AppendReceipt
            | TransactionState
            | JournalCheckpoint
            | RecordPage
            | BaselineChunk
            | CoverageState
            | ReservedCollectionPlan
            | CollectionTransactionState
            | ReservedDerivedCollectionPlan
            | ReservedTaskDerivationPlan
            | ReservedFileCollectionPlan
            | FileCollectionTransactionState
            | DerivedCollectionTransactionState
            | TaskDerivationTransactionState
            | ReservedAllocationPlan
            | AllocationTransactionState
            | ReservedAllocationClaim
            | ReservedAllocationObservation
            | ReservedAllocationTask
            | ReservedWorkerSessionReplacement
            | ReservedWorkerReconciledStop
            | ReservedWorkerCheckpoint
            | ReservedWorkerLaunch
            | ReservedTaskAcceptance
            | WorkerSessionReplacementTransactionState
            | WorkerLaunchTransactionState
            | TaskAcceptanceTransactionState
            | AllocationObservationTransactionState
            | AllocationTaskTransactionState
            | AllocationClaimTransactionState
            | None
        ) = None
        error: ErrorCode | None = None
        try:
            registry = self._registry()
            source, ledger = self._authorize(signed, peer_uid, registry)
            result = self._execute(signed.request, source, ledger)
        except ServiceFault as fault:
            error = (
                cast(ErrorCode, fault.code)
                if fault.code in get_args(ErrorCode)
                else "journal_unavailable"
            )
        response = RpcResponse(
            requestHash=request_hash,
            keyId=self.config.recordKeyId,
            result=result,
            error=error,
            signature="",
        )
        response = response.model_copy(
            update={"signature": sign(self.record_key, RESPONSE_DOMAIN, _unsigned(response))}
        )
        send_frame(connection, response)

    def serve_forever(self) -> None:
        """Serve one bounded request at a time; never create unbounded worker threads."""
        path = Path(self.config.socketPath)
        if not path.is_absolute() or path.resolve() != path:
            raise ServiceFault("journal_unavailable")
        parent = path.parent.stat()
        if (
            parent.st_uid != self.config.custodianUid
            or parent.st_gid != self.config.socketGroup
            or (stat.S_IMODE(parent.st_mode) != 0o750)
        ):
            raise ServiceFault("journal_unavailable")
        try:
            existing = path.lstat()
        except FileNotFoundError:
            existing = None
        if existing is not None:
            if not stat.S_ISSOCK(existing.st_mode) or existing.st_uid != self.config.custodianUid:
                raise ServiceFault("journal_unavailable")
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.settimeout(self.config.requestSeconds)
                try:
                    probe.connect(str(path))
                except ConnectionRefusedError:
                    pass
                else:
                    raise ServiceFault("journal_unavailable")
            path.unlink()
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._listener = listener
        listener.bind(str(path))
        os.chmod(path, 0o660)
        info = path.lstat()
        if info.st_gid != self.config.socketGroup:
            raise ServiceFault("journal_unavailable")
        self._socket_identity = (info.st_dev, info.st_ino)
        listener.listen(self.config.maximumConnections)
        listener.settimeout(0.5)
        try:
            while not self._closed:
                try:
                    connection, _ = listener.accept()
                except TimeoutError:
                    continue
                except OSError:
                    if self._closed:
                        break
                    raise
                with connection:
                    try:
                        self._handle(connection)
                    except OSError, ServiceFault, ValidationError, ValueError:
                        # No received content or private failure text is logged.
                        # A malformed/readiness probe receives no trusted success.
                        continue
        finally:
            self.close()

    def close(self) -> None:
        """Release custody descriptors without deleting any record, anchor or obligation."""
        if self._closed:
            return
        self._closed = True
        if self._listener is not None:
            self._listener.close()
        path = Path(self.config.socketPath)
        try:
            info = path.lstat()
            if self._socket_identity == (info.st_dev, info.st_ino):
                path.unlink()
        except FileNotFoundError:
            pass
        os.close(self.lock)
        os.close(self.storage)
        os.close(self.anchors)
        if self.baseline_storage is not None:
            os.close(self.baseline_storage)
        if self.archive is not None:
            os.close(self.archive.descriptor)
        for ledger in self._ledgers.values():
            if ledger.archive is not None:
                ledger.archive.close()
