"""Authenticate bounded independent custody without granting source execution authority.

The Unix kernel pins peers; registered Ed25519 keys pin producers and custodians.
Journal/checkpoint keys and domains are independent of backup signing. Initial
checkpoints deliberately attest no captured source coverage or reconciled state.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import os
import socket
import stat
import struct
import time
from collections.abc import Iterable, Iterator, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Annotated, Any, Literal, Self
from uuid import NAMESPACE_URL, UUID, uuid5

import rfc8785
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, model_validator

from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.recovery_accounting_change_types import AccountingChangePlan, AccountingState
from mycelial.services.recovery_action_change_base import RequesterActionChangePlan
from mycelial.services.recovery_allocation_limit_types import AllocationLimitsState
from mycelial.services.recovery_approval_change_types import (
    ApprovalChangePlan,
    ConfigurationApprovalClaimPlan,
)
from mycelial.services.recovery_approval_consumption_types import (
    ApprovalConsumption as ApprovalConsumption,
)
from mycelial.services.recovery_approval_consumption_types import (
    ApprovalConsumptionPlan as ApprovalConsumptionPlan,
)
from mycelial.services.recovery_broker_change_types import BrokerActionChangePlan
from mycelial.services.recovery_child_change_types import (
    MAX_CAPSULE_BYTES as CHILD_CAPSULE_BYTES,
)
from mycelial.services.recovery_child_change_types import ChildChangePlan, ChildState
from mycelial.services.recovery_delivery_change_types import (
    MAX_CAPSULE_BYTES as DELIVERY_CAPSULE_BYTES,
)
from mycelial.services.recovery_delivery_change_types import (
    DeliveryChangePlan,
    DeliveryScope,
    DeliveryState,
)
from mycelial.services.recovery_disclosure_change_types import DisclosureActionChangePlan
from mycelial.services.recovery_session_change_types import (
    MAX_CAPSULE_BYTES as SESSION_CAPSULE_BYTES,
)
from mycelial.services.recovery_session_change_types import (
    CheckpointState,
    ContinuationFacts,
    SessionChangePlan,
    SessionScope,
    SessionState,
)
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body
from mycelial.services.worker_launch_controls import LaunchControlObservation, LaunchRecoveryFacts

MAX_SAFE = 2**53 - 1
MAX_FRAME = 1048576
MAX_FRAME_SECONDS = 60.0
MAX_CAPSULE = 1040000
TERMINAL_RESERVE = MAX_FRAME + 65536
CHECKPOINT_RESERVE = 65536
REQUEST_DOMAIN = b"mycelial-recovery-journal-request-v1\x00"
RESPONSE_DOMAIN = b"mycelial-recovery-journal-response-v1\x00"
RECORD_DOMAIN = b"mycelial-recovery-journal-record-v1\x00"
RECEIPT_DOMAIN = b"mycelial-recovery-journal-receipt-v1\x00"
CHECKPOINT_DOMAIN = b"mycelial-recovery-journal-checkpoint-v1\x00"
Version = Annotated[int, Field(ge=1, le=1)]
SafeInt = Annotated[int, Field(ge=0, le=MAX_SAFE)]
PositiveInt = Annotated[int, Field(ge=1, le=MAX_SAFE)]
Uuid = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
# Source commands may derive a stable UUIDv5 for an irreversible exact retry.
# Authority, stream, service and business-entity identities remain UUIDv4.
TransactionId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
MAX_ABORTED_INTENTS = 256
# One planned stop closes at most this many capture gaps.
MAX_CLOSED_GAPS = 100000
# A restore reads and verifies the complete linked history of a stream, also its archived
# epochs. So custody accepts no record that a restore could not read again.
# The reader holds the records in memory: 280,000 small ones needed 1.4 GiB.
MAX_HISTORY_RECORDS = 300_000
MAX_HISTORY_BYTES = 512 * 1024 * 1024
AbortedIntents = Annotated[list[Digest], Field(max_length=MAX_ABORTED_INTENTS)]
KeyId = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")]
Scope = Literal[
    "deletion", "revocation", "fencing", "accounting", "action", "child", "session", "delivery"
]
RevocationFamily = Literal[
    "identity_revocations", "memberships", "membership_observations", "policy_activations"
]
ErrorCode = Literal[
    "journal_conflict",
    "journal_identity_mismatch",
    "journal_unavailable",
    "journal_capacity_exceeded",
    "journal_capture_pending",
    "journal_invalid_request",
    "journal_epoch_mismatch",
    "journal_checkpoint_challenge_mismatch",
    "journal_not_found",
    "journal_forbidden",
]


class JournalModel(BaseModel):
    """Reject unknown fields, coercion and changes after validation."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class AuthorityRef(JournalModel):
    """Name one independently registered framework authority."""

    kind: Literal["agent", "network", "identity"]
    id: Uuid


class BaselineFence(JournalModel):
    """Record an operator-observed connection fence, never physical worker stopping."""

    databaseSha256: Digest
    connectionsAllowed: Literal[False] = False
    otherConnections: Literal[0] = 0
    preparedTransactions: Literal[0] = 0
    fencedAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the observed fence clock in explicit UTC."""
        if datetime.fromisoformat(self.fencedAt).utcoffset() != timedelta(0):
            raise ValueError("baseline_timezone_required")
        return self


class BaselineHeader(JournalModel):
    """Pin the snapshot to its source, frozen catalogue and independently read head."""

    version: Version = 1
    enrollmentId: Uuid
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    headSequence: SafeInt
    headHash: Digest
    checkpointRevision: PositiveInt
    schemaRevision: str = Field(min_length=5, max_length=64)
    tableSetVersion: str = Field(min_length=1, max_length=64)
    fence: BaselineFence
    coverageScopes: list[Scope] = Field(default_factory=list, max_length=0)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject a catalogue belonging to a different authority kind."""
        from mycelial.services.restore_records import SUPPORTED_CATALOGS

        catalogue = SUPPORTED_CATALOGS.get(self.schemaRevision)
        if catalogue is None or self.tableSetVersion != self.authorityRef.kind + "-" + catalogue:
            raise ValueError("baseline_authority_mismatch")
        return self


class BaselineManifest(BaselineHeader):
    """Bind a fully consumed bounded control snapshot without inventing past coverage."""

    rows: int = Field(ge=1, le=100000)
    recordBytes: int = Field(ge=1, le=134217728)
    recordsSha256: Digest
    stateRoot: Digest
    familyCounts: dict[str, SafeInt] = Field(max_length=85)

    @model_validator(mode="after")
    def valid_manifest(self) -> Self:
        """Account for every frozen family, including empty ones."""
        from mycelial.services.restore_records import catalog_families

        if set(self.familyCounts) != set(catalog_families(self.schemaRevision)) or (
            sum(self.familyCounts.values()) != self.rows or self.familyCounts["instance"] != 1
        ):
            raise ValueError("baseline_invalid_counts")
        return self


class BaselineRegistration(JournalModel):
    """Pin exact baseline bytes through protected operator trust, outside source storage."""

    fileSha256: Digest
    fileBytes: int = Field(ge=1, le=134217728)
    manifest: BaselineManifest


class BaselineChunk(JournalModel):
    """Authenticate one bounded byte range of the independently pinned safe baseline."""

    kind: Literal["baseline_chunk"] = "baseline_chunk"
    baseline: BaselineRegistration
    offset: SafeInt
    data: str = Field(max_length=349528)
    eof: bool

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require canonical base64, exact EOF and progress within the pinned file."""
        content = base64.b64decode(self.data, validate=True)
        end = self.offset + len(content)
        if (
            base64.b64encode(content).decode("ascii") != self.data
            or len(content) > 262144
            or end > self.baseline.fileBytes
            or self.eof != (end == self.baseline.fileBytes)
            or (not content and not self.eof)
        ):
            raise ValueError("baseline_invalid_chunk")
        return self

    def content(self) -> bytes:
        """Decode only the already validated bounded wire value."""
        return base64.b64decode(self.data, validate=True)


class KeyRegistration(JournalModel):
    """Retain historical keys without allowing fresh revoked writes."""

    keyId: KeyId
    publicKey: str = Field(min_length=44, max_length=44)
    state: Literal["active", "retired", "revoked"]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require canonical raw Ed25519 public-key encoding."""
        _public_key(self.publicKey)
        return self


class SourceRegistration(JournalModel):
    """Pin the exact kernel UID, service identity and signing key."""

    serviceId: Uuid
    uid: int = Field(ge=0, le=2147483647)
    keyId: KeyId
    publicKey: str = Field(min_length=44, max_length=44)
    role: Literal["producer", "reader"]
    scopes: list[Scope] = Field(min_length=1, max_length=8)
    state: Literal["active", "retired", "revoked"]
    revocationFamilies: list[RevocationFamily] = Field(
        default_factory=list, max_length=4, exclude_if=lambda families: not families
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep keys and explicit scopes canonical."""
        _public_key(self.publicKey)
        if self.scopes != sorted(set(self.scopes)):
            raise ValueError("journal_scopes_not_canonical")
        if self.revocationFamilies and (
            self.role != "producer"
            or "revocation" not in self.scopes
            or self.revocationFamilies != sorted(set(self.revocationFamilies))
            or (
                any(
                    value in {"identity_revocations", "memberships"}
                    for value in self.revocationFamilies
                )
                and any(
                    value in {"membership_observations", "policy_activations"}
                    for value in self.revocationFamilies
                )
            )
        ):
            raise ValueError("journal_revocation_families_invalid")
        return self

    def allows_revocation(self, entities: list[EntityRef]) -> bool:
        """Require an explicit family grant for new runtime revocation producers."""
        families = self.revocationFamilies or ["identity_revocations", "memberships"]
        return all(entity.family in families for entity in entities)


class EpochCoverage(JournalModel):
    """Name the scopes that one fenced baseline and the records after it cover."""

    scopes: list[Scope] = Field(min_length=1, max_length=8)
    stateRoot: Digest

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep one canonical list."""
        if self.scopes != sorted(set(self.scopes)):
            raise ValueError("journal_scopes_not_canonical")
        return self


class ClosedGaps(JournalModel):
    """Count and digest the source gaps that one fenced baseline replaces."""

    count: int = Field(ge=1, le=MAX_CLOSED_GAPS)
    sha256: Digest


class AuthorityRegistration(JournalModel):
    """Pin epochs and independent custody/checkpoint keys outside source storage."""

    authorityRef: AuthorityRef
    streamId: Uuid
    activeEpoch: PositiveInt
    recordKeys: list[KeyRegistration] = Field(min_length=1, max_length=64)
    checkpointKeys: list[KeyRegistration] = Field(min_length=1, max_length=64)
    sources: list[SourceRegistration] = Field(min_length=1, max_length=1024)
    minimumCheckpointRevision: SafeInt
    minimumHeadSequence: SafeInt
    minimumHeadHash: Digest
    baseline: BaselineRegistration | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # Set at the first rollover and never changed again. Epochs from this one up
    # to the active one form one linked history. Absent means a single epoch.
    firstEpoch: PositiveInt | None = Field(default=None, exclude_if=lambda value: value is None)
    # The exact last checkpoint of the closing epoch that the proposal read. A release of
    # the source takes a new one, so custody refuses each proposal that is older than it.
    closingCheckpointRevision: PositiveInt | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # The operator names each intent of the closing epoch whose source transaction
    # definitely rolled back. The seal of that epoch signs the list.
    abortedIntents: AbortedIntents = Field(default_factory=list, exclude_if=lambda value: not value)
    closedGaps: ClosedGaps | None = Field(default=None, exclude_if=lambda value: value is None)
    coverage: EpochCoverage | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Forbid interchangeable producer, record and checkpoint identities."""
        keys: list[KeyRegistration | SourceRegistration] = [
            *self.recordKeys,
            *self.checkpointKeys,
            *self.sources,
        ]
        if len({k.keyId for k in keys}) != len(keys) or len({k.publicKey for k in keys}) != len(
            keys
        ):
            raise ValueError("journal_key_role_reuse")
        linked = self.firstEpoch is not None
        if self.firstEpoch is not None and (
            self.firstEpoch >= self.activeEpoch or self.baseline is None
        ):
            raise ValueError("journal_invalid_epoch_link")
        if self.baseline is not None and (
            self.baseline.manifest.authorityRef != self.authorityRef
            or self.baseline.manifest.streamId != self.streamId
            # A linked epoch opens from the baseline of the epoch that it closes.
            or self.baseline.manifest.epoch != self.activeEpoch - int(linked)
        ):
            raise ValueError("baseline_identity_mismatch")
        if self.abortedIntents and (
            not linked or self.abortedIntents != sorted(set(self.abortedIntents))
        ):
            raise ValueError("journal_invalid_aborted_intents")
        if self.closingCheckpointRevision is not None and not linked:
            raise ValueError("journal_invalid_epoch_link")
        if self.closedGaps is not None and not linked:
            raise ValueError("journal_invalid_closed_gaps")
        if self.coverage is not None and (
            not linked
            or self.baseline is None
            or self.coverage.stateRoot != self.baseline.manifest.stateRoot
        ):
            raise ValueError("journal_invalid_coverage")
        return self


class OperatorRegistry(JournalModel):
    """Supply live operator trust independently of archive signer registration."""

    version: Version
    registryRevision: PositiveInt
    authorities: list[AuthorityRegistration] = Field(min_length=1, max_length=1024)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep authority/stream lookup unambiguous."""
        if len({(a.authorityRef.kind, a.authorityRef.id) for a in self.authorities}) != len(
            self.authorities
        ):
            raise ValueError("journal_duplicate_authority")
        if len({a.streamId for a in self.authorities}) != len(self.authorities):
            raise ValueError("journal_duplicate_stream")
        return self


class CustodianSettings(JournalModel):
    """Bound independent private storage and its protected local listener."""

    version: Version
    socketPath: str = Field(min_length=1, max_length=100)
    custodianUid: int = Field(ge=0, le=2147483647)
    socketGroup: int = Field(ge=0, le=2147483647)
    storageDirectory: str = Field(min_length=1, max_length=4096)
    anchorDirectory: str = Field(min_length=1, max_length=4096)
    registryFile: str = Field(min_length=1, max_length=4096)
    recordKeyFile: str = Field(min_length=1, max_length=4096)
    recordKeyId: KeyId
    checkpointKeyFile: str = Field(min_length=1, max_length=4096)
    checkpointKeyId: KeyId
    totalBytes: int = Field(ge=TERMINAL_RESERVE * 2, le=MAX_SAFE)
    segmentBytes: int = Field(ge=MAX_FRAME, le=134217728)
    maximumConnections: int = Field(ge=1, le=64)
    requestSeconds: int = Field(ge=1, le=60)
    baselineDirectory: str | None = Field(default=None, exclude_if=lambda value: value is None)
    baselineBytes: int = Field(default=0, ge=0, le=MAX_SAFE, exclude_if=lambda value: value == 0)
    # Closed epochs move here and no longer count toward ``totalBytes``.
    archiveDirectory: str | None = Field(default=None, exclude_if=lambda value: value is None)
    archiveBytes: int = Field(default=0, ge=0, le=MAX_SAFE, exclude_if=lambda value: value == 0)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Separate current anchors, segments, keys, registry and socket paths."""
        optional = tuple(
            value for value in (self.baselineDirectory, self.archiveDirectory) if value is not None
        )
        values = (
            self.socketPath,
            self.storageDirectory,
            self.anchorDirectory,
            self.registryFile,
            self.recordKeyFile,
            self.checkpointKeyFile,
            *optional,
        )
        if any(not Path(v).is_absolute() or "\x00" in v for v in values):
            raise ValueError("journal_absolute_paths_required")
        store, anchor = Path(self.storageDirectory).resolve(), Path(self.anchorDirectory).resolve()
        if store.is_relative_to(anchor) or anchor.is_relative_to(store):
            raise ValueError("journal_anchor_not_independent")
        directories = [store, anchor]
        for name, limit, code in (
            (self.baselineDirectory, self.baselineBytes, "journal_baseline_custody_invalid"),
            (self.archiveDirectory, self.archiveBytes, "journal_archive_custody_invalid"),
        ):
            if (name is None) != (limit == 0):
                raise ValueError(code)
            if name is None:
                continue
            directory = Path(name).resolve()
            if any(
                directory.is_relative_to(path) or path.is_relative_to(directory)
                for path in directories
            ):
                raise ValueError(code)
            directories.append(directory)
        for value in (
            self.socketPath,
            self.registryFile,
            self.recordKeyFile,
            self.checkpointKeyFile,
        ):
            path = Path(value).resolve()
            if any(path.is_relative_to(directory) for directory in directories):
                raise ValueError("journal_custody_overlap")
        if self.recordKeyFile == self.checkpointKeyFile or self.recordKeyId == self.checkpointKeyId:
            raise ValueError("journal_key_role_reuse")
        if self.segmentBytes > self.totalBytes:
            raise ValueError("journal_segment_exceeds_budget")
        return self


class ClientProfile(JournalModel):
    """Select independently protected current custody trust, never archive paths."""

    version: Version
    socketPath: str = Field(min_length=1, max_length=100)
    custodianUid: int = Field(ge=0, le=2147483647)
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt = Field(
        description="Minimum accepted live operator registry revision"
    )
    serviceId: Uuid
    keyId: KeyId
    signingKeyFile: str = Field(min_length=1, max_length=4096)
    recordKeys: list[KeyRegistration] = Field(min_length=1, max_length=64)
    checkpointKeys: list[KeyRegistration] = Field(min_length=1, max_length=64)
    minimumCheckpointRevision: SafeInt
    minimumHeadSequence: SafeInt
    minimumHeadHash: Digest
    firstEpoch: PositiveInt | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def identity_epoch(self) -> int:
        """Return the epoch in stable transaction IDs, so a rollover never renews a spent one."""
        return self.epoch if self.firstEpoch is None else self.firstEpoch

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject relative paths and key-role substitution."""
        if not Path(self.socketPath).is_absolute() or not Path(self.signingKeyFile).is_absolute():
            raise ValueError("journal_absolute_paths_required")
        # The floor of a linked profile also bounds receipts of the closed epochs.
        if self.firstEpoch is not None and (
            self.firstEpoch >= self.epoch or self.minimumHeadSequence == 0
        ):
            raise ValueError("journal_invalid_epoch_link")
        keys = [*self.recordKeys, *self.checkpointKeys]
        if len({k.keyId for k in keys}) != len(keys) or len({k.publicKey for k in keys}) != len(
            keys
        ):
            raise ValueError("journal_key_role_reuse")
        return self


class EntityRef(JournalModel):
    """Name a supported control entity, never a table or executable path."""

    family: Literal[
        "coordinator",
        "identity_revocations",
        "memberships",
        "membership_observations",
        "policy_activations",
        "registered_content",
        "goals",
        "request_allocations",
        "retention_policy",
        "broker_actions",
        "work_tasks",
        "approvals",
        "configuration_claims",
        "disclosure_decisions",
        "disclosure_sends",
        "work_attempts",
        "work_capacity",
        "worker_jobs",
        "worker_checkpoints",
        "storage_usage",
        "publication_usage",
        "retention_records",
        "work_attempts",
        "goal_work",
        "decision_jobs",
        "inbox",
        "outbox",
    ]
    id: Uuid


class IntentRequest(JournalModel):
    """Reserve a stable transaction before covered source mutation."""

    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["fencing", "revocation", "deletion", "action"]] = Field(
        min_length=1, max_length=1
    )
    entities: list[EntityRef] = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject duplicate entity bindings and oversized reservation input."""
        if len({(e.family, e.id) for e in self.entities}) != len(self.entities):
            raise ValueError("journal_duplicate_entity")
        family = {
            "fencing": "coordinator",
            "revocation": "identity_revocations",
            "deletion": "registered_content",
            "action": "broker_actions",
        }[self.scopes[0]]
        if self.scopes == ["revocation"] and self.entities[0].family in {
            "memberships",
            "membership_observations",
            "policy_activations",
        }:
            family = self.entities[0].family
        # Saved checkpoint state is retained under its own family, not as
        # registered content; its removal and quarantine keep that identity.
        if self.scopes == ["deletion"] and self.entities[0].family == "worker_checkpoints":
            family = "worker_checkpoints"
        if (
            family != "identity_revocations"
            and self.scopes[0] != "fencing"
            and len(self.entities) != 1
        ):
            raise ValueError("journal_single_entity_required")
        if any(entity.family != family for entity in self.entities):
            raise ValueError("journal_scope_family_mismatch")
        if len(canonical(self)) > 32768:
            raise ValueError("journal_intent_too_large")
        return self


class FenceCapsule(JournalModel):
    """Carry one typed source transition without claiming global capture coverage."""

    kind: Literal["coordinator_fenced"]
    intentHash: Digest
    beforeGeneration: SafeInt
    afterGeneration: PositiveInt
    holderId: Uuid

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep business generations increasing and JSON safe."""
        if self.afterGeneration <= self.beforeGeneration:
            raise ValueError("journal_generation_not_increasing")
        return self

    def transition_binding(self) -> str:
        """Hash the transition separately from its later intent transport link."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


class EpochLink(JournalModel):
    """Name the fenced baseline that starts an epoch and what stayed unresolved."""

    baselineHash: Digest
    baselineHeadSequence: PositiveInt
    schemaRevision: str = Field(min_length=5, max_length=64)
    tableSetVersion: str = Field(min_length=1, max_length=64)
    unresolvedCount: SafeInt
    # The capture gaps that this baseline replaces. The source removes exactly this set.
    closedGaps: ClosedGaps | None = Field(default=None, exclude_if=lambda value: value is None)
    # A scope stays covered until the source reports a change without a record.
    coverage: EpochCoverage | None = Field(default=None, exclude_if=lambda value: value is None)


class EpochOpenData(JournalModel):
    """Open a registered epoch without inventing a source baseline."""

    kind: Literal["epoch_open"] = "epoch_open"
    registryRevision: PositiveInt
    link: EpochLink | None = Field(default=None, exclude_if=lambda value: value is None)


class EpochSealData(JournalModel):
    """Close an epoch and name the intents that definitely never committed.

    Each other open intent stays unresolved. A seal proves no stopped work.
    """

    kind: Literal["epoch_seal"] = "epoch_seal"
    registryRevision: PositiveInt
    attestedBaselineHash: Digest | None
    link: EpochLink
    abortedIntents: AbortedIntents = Field(default_factory=list, exclude_if=lambda value: not value)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep one canonical list."""
        if self.abortedIntents != sorted(set(self.abortedIntents)):
            raise ValueError("journal_invalid_aborted_intents")
        return self


class CoverageLostData(JournalModel):
    """End the coverage of scopes in which the source committed a change without a record."""

    kind: Literal["coverage_lost"] = "coverage_lost"
    scopes: list[Scope] = Field(min_length=1, max_length=8)
    reportedByServiceId: Uuid
    reportedByKeyId: KeyId

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep one canonical list."""
        if self.scopes != sorted(set(self.scopes)):
            raise ValueError("journal_scopes_not_canonical")
        return self


# The custodian itself signs these. No producer transaction owns them.
CustodyData = EpochOpenData | EpochSealData | CoverageLostData


class IdentityRevokedCapsule(JournalModel):
    """Bind one scoped identity denial without carrying secrets, diagnostics or policy."""

    kind: Literal["identity_revoked"]
    intentHash: Digest
    issuer: str = Field(min_length=1, max_length=2048)
    referenceKind: Literal["issuer", "client", "proof", "client_key"]
    reference: str = Field(min_length=1, max_length=256)

    def transition_binding(self) -> str:
        """Hash the exact public denial independently of its intent transport link."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


MembershipState = Literal["requested", "approved", "suspended", "removed"]


class MembershipChangePlan(JournalModel):
    """Reserve exact network-owned membership before-state and one permitted CAS change."""

    kind: Literal["membership_changed"]
    intentHash: Digest
    agentId: Uuid
    ownerId: Uuid
    memberPrincipalId: Uuid
    actorPrincipalId: Uuid
    commandId: Uuid
    commandBodySha256: Digest
    ledgerBindingSha256: Digest
    beforeRevision: PositiveInt
    afterRevision: PositiveInt
    beforeState: MembershipState
    afterState: Literal["approved", "suspended", "removed"]
    beforeRecordSha256: Digest
    beforeChangedAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Permit one original revision increment and only the owned membership lifecycle."""
        transitions = {
            "requested": {"approved", "removed"},
            "approved": {"suspended", "removed"},
            "suspended": {"approved", "removed"},
            "removed": set(),
        }
        if (
            self.afterRevision != self.beforeRevision + 1
            or self.afterState not in transitions[self.beforeState]
        ):
            raise ValueError("journal_invalid_membership_change")
        _utc_instant(self.beforeChangedAt)
        return self

    def transition_binding(self) -> str:
        """Seal every known identity, command, before-state and target before source SQL."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()


class MembershipChangedCapsule(MembershipChangePlan):
    """Retain actual membership SQL after-state, never a token or private reason."""

    changedAt: str = Field(min_length=20, max_length=40)
    afterRecordSha256: Digest
    eventId: Uuid
    eventBodySha256: Digest

    @model_validator(mode="after")
    def valid_clock(self) -> Self:
        """Reject a source clock regression without renewing membership authority."""
        if _utc_instant(self.changedAt) < _utc_instant(self.beforeChangedAt):
            raise ValueError("journal_invalid_membership_clock")
        return self

    def transition_binding(self) -> str:
        """Join the reservation; the full signed terminal also binds actual SQL observations."""
        return hashlib.sha256(
            canonical(
                self.model_dump(
                    exclude={
                        "intentHash",
                        "changedAt",
                        "afterRecordSha256",
                        "eventId",
                        "eventBodySha256",
                    }
                )
            )
        ).hexdigest()


def membership_change_transaction_id(
    authority: AuthorityRef,
    stream: str,
    epoch: int,
    service: str,
    key: str,
    actor: str,
    command: str,
) -> str:
    """Keep one stable command identity within its actual registered network source epoch."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-membership-change-v1",
                    authority.model_dump(),
                    stream,
                    epoch,
                    service,
                    key,
                    actor,
                    command,
                ]
            ).decode("utf-8"),
        )
    )


class MembershipObservationState(JournalModel):
    """Retain the local revision, denial floor and finite reason for one member."""

    revision: SafeInt
    state: Literal["unknown", "requested", "approved", "suspended", "removed"]
    blocked: bool
    conflictRevision: int = Field(ge=-1, le=MAX_SAFE)
    reasonCode: Literal[
        "authority_unavailable",
        "membership_conflict",
        "membership_current",
        "membership_unknown",
        "membership_requested",
        "membership_approved",
        "membership_suspended",
        "membership_removed",
    ]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep denied observations and their reasons consistent with the floor."""
        if (
            (self.revision == 0) != (self.state == "unknown")
            or self.conflictRevision > self.revision
            or (
                not self.blocked
                and (self.state, self.reasonCode) != ("approved", "membership_current")
            )
            or (self.conflictRevision == self.revision and not self.blocked)
            or (self.reasonCode == "membership_current" and self.blocked)
            or (self.reasonCode == "membership_conflict" and self.conflictRevision != self.revision)
            or (self.reasonCode == "authority_unavailable" and self.state != "approved")
            or (
                self.reasonCode
                not in {"membership_current", "membership_conflict", "authority_unavailable"}
                and self.reasonCode != f"membership_{self.state}"
            )
        ):
            raise ValueError("journal_invalid_membership_observation")
        return self


class MembershipObservationPlan(JournalModel):
    """Bind one installed event, live response or local outage to its exact revision floor."""

    kind: Literal["membership_observed"] = "membership_observed"
    changeId: TransactionId
    agentId: Uuid
    networkId: Uuid
    sequence: PositiveInt
    observationKind: Literal["event", "event_conflict", "live", "live_conflict", "unavailable"]
    actorPrincipalId: Uuid | None
    bodySha256: Digest | None
    queryId: Uuid | None = None
    observedAt: str | None = Field(default=None, min_length=20, max_length=40)
    eventRevision: PositiveInt | None = None
    eventState: MembershipState | None = None
    before: MembershipObservationState | None
    after: MembershipObservationState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep event identity and mandatory restrictive transitions explicit."""
        before, after = self.before, self.after
        event = self.observationKind in {"event", "event_conflict"}
        conflict = self.observationKind in {"event_conflict", "live_conflict"}
        unavailable = self.observationKind == "unavailable"
        live = self.observationKind in {"live", "live_conflict"}
        if (
            event != (self.bodySha256 is not None)
            or event != (self.eventRevision is not None)
            or event != (self.eventState is not None)
            or unavailable != (self.actorPrincipalId is None)
            or live != (self.queryId is not None)
            or ((live or event) != (self.observedAt is not None))
            or (before is None and (unavailable or conflict))
            or (
                self.observationKind == "event"
                and (
                    after.revision != self.eventRevision
                    or after.state != self.eventState
                    or not after.blocked
                )
            )
            or (
                self.observationKind == "event_conflict"
                and (
                    before is None
                    or before.revision != self.eventRevision
                    or before.state == self.eventState
                )
            )
        ):
            raise ValueError("journal_invalid_observation_transition")
        if self.observedAt is not None:
            _utc_instant(self.observedAt)
        if before is None:
            return self
        if (
            after.revision < before.revision
            or (before.state == "removed" and after.state != "removed")
            or after.conflictRevision < before.conflictRevision
            or (
                (conflict or unavailable)
                and (
                    after.revision != before.revision
                    or after.state != before.state
                    or not after.blocked
                )
            )
            or (conflict and after.reasonCode != "membership_conflict")
            or (unavailable and after.conflictRevision != before.conflictRevision)
        ):
            raise ValueError("journal_invalid_observation_transition")
        return self

    def transition_binding(self) -> str:
        """Bind the immutable event input or the planned local observation."""
        if self.bodySha256 is not None:
            # The authenticated event remains exact when source CAS replans its
            # effect. The terminal signs the actual before/after state separately.
            fields = self.model_dump(
                include={
                    "changeId",
                    "agentId",
                    "networkId",
                    "actorPrincipalId",
                    "bodySha256",
                    "observedAt",
                    "eventRevision",
                    "eventState",
                }
            )
            return hashlib.sha256(canonical({"kind": "membership_event", **fields})).hexdigest()
        return hashlib.sha256(
            canonical(self.model_dump(exclude={"intentHash", "recordedAt", "eventReceiptSha256"}))
        ).hexdigest()


class MembershipObservedCapsule(MembershipObservationPlan):
    """Seal the actual observation clock and exact durable event acknowledgement."""

    intentHash: Digest
    recordedAt: str = Field(min_length=20, max_length=40)
    eventReceiptSha256: Digest | None = None

    @model_validator(mode="after")
    def valid_clock_and_receipt(self) -> Self:
        """Record a receipt only when the accepted event has one."""
        _utc_instant(self.recordedAt)
        if (self.eventReceiptSha256 is not None) != (self.observationKind == "event"):
            raise ValueError("journal_invalid_observation_receipt")
        return self


PolicySlot = Literal["policy", "limits"]


class PolicyActivationState(JournalModel):
    """Bind an exact owner activation epoch without its definition body."""

    activationId: Uuid
    revision: PositiveInt
    definitionSha256: Digest
    state: Literal["active", "revoked"]


class PolicyActivationPlan(JournalModel):
    """Reserve a singleton policy or limits change and the authority it replaces."""

    kind: Literal["policy_activation_changed"] = "policy_activation_changed"
    changeId: TransactionId
    agentId: Uuid
    sequence: PositiveInt
    slot: PolicySlot
    actorPrincipalId: Uuid
    commandId: Uuid
    bodySha256: Digest
    before: PolicyActivationState | None
    after: PolicyActivationState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require one revision increment and an exact current revocation target."""
        if self.before is None:
            if self.after.revision != 1 or self.after.state != "active":
                raise ValueError("journal_invalid_policy_activation")
        elif (
            self.after.revision != self.before.revision + 1
            or self.after.activationId == self.before.activationId
            or (
                self.after.state == "revoked"
                and (
                    self.before.state != "active"
                    or self.before.definitionSha256 != self.after.definitionSha256
                )
            )
        ):
            raise ValueError("journal_invalid_policy_activation")
        return self

    def transition_binding(self) -> str:
        """Pin the original and replacement policy dependencies independently of the clock."""
        return hashlib.sha256(
            canonical(self.model_dump(exclude={"intentHash", "recordedAt"}))
        ).hexdigest()


class PolicyActivationChangedCapsule(PolicyActivationPlan):
    """Retain the actual activation or revocation clock."""

    intentHash: Digest
    recordedAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid_clock(self) -> Self:
        """Keep control clocks in explicit UTC."""
        _utc_instant(self.recordedAt)
        return self


AuthorityChangePlan = MembershipObservationPlan | PolicyActivationPlan
AuthorityChangeCapsule = MembershipObservedCapsule | PolicyActivationChangedCapsule


def authority_completion_hash(data: JournalModel) -> str | None:
    """Bind actual completion metadata for signed typed receipts."""
    if isinstance(
        data,
        (
            AuthorityChangeCapsule,
            AccountingChangeCapsule,
            ActionChangeCapsule,
            ChildChangeCapsule,
            SessionChangeCapsule,
            DeliveryChangeCapsule,
        ),
    ):
        return hashlib.sha256(canonical(data)).hexdigest()
    return None


def authority_change_entity(plan: AuthorityChangePlan) -> EntityRef:
    """Name the exact local membership observation or policy authority."""
    return EntityRef(
        family=(
            "membership_observations"
            if isinstance(plan, MembershipObservationPlan)
            else "policy_activations"
        ),
        id=plan.agentId,
    )


def authority_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Keep one recovery transaction for a stable change in its producer epoch."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-authority-change-v1",
                    authority.model_dump(),
                    stream,
                    epoch,
                    service,
                    key,
                    change,
                ]
            ).decode(),
        )
    )


class ActionClaimedCapsule(JournalModel):
    """Retain one policy-allowed claim without parameters, credentials or effect assertions.

    Approval-based dispatch requires its separate atomic consumption capsule and
    is not represented by this type. The claim uses its existing random action
    UUID in a distinct namespace: one action has exactly one irreversible claim.
    This stable public identifier is bookkeeping, never a dispatch credential.
    """

    kind: Literal["action_claimed"]
    intentHash: Digest
    actionId: Uuid
    claimId: Uuid
    jobId: Uuid
    taskId: Uuid
    operationId: Uuid
    generation: PositiveInt
    actionKeySha256: Digest
    requestSha256: Digest
    bodySha256: Digest
    parametersSha256: Digest
    adapterSha256: Digest
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    actionCreatedAt: str = Field(min_length=20, max_length=40)
    completeBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the sole spent claim and reject an invalid original action lifetime."""
        if self.claimId != self.actionId or _utc_instant(self.actionCreatedAt) >= _utc_instant(
            self.completeBy
        ):
            raise ValueError("journal_invalid_action_claim")
        return self

    def transition_binding(self) -> str:
        """Fingerprint the exact immutable source intent, policy epoch and spent claim."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()


class ApprovedActionClaimPlan(JournalModel):
    """Reserve stable source/approval facts before SQL without inventing an observed clock.

    This source-only plan is not a journal commit type. SQL chooses consumedAt
    and its after-record hash; the complete terminal signature then retains those
    observed facts. The reservation seals every business identity, before-state,
    policy binding, lifetime and exact revision delta needed for that mutation.
    """

    kind: Literal["approved_action_claimed"]
    intentHash: Digest
    actionId: Uuid
    claimId: Uuid
    jobId: Uuid
    taskId: Uuid
    operationId: Uuid
    generation: PositiveInt
    actionKeySha256: Digest
    requestSha256: Digest
    bodySha256: Digest
    parametersSha256: Digest
    adapterSha256: Digest
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    actionCreatedAt: str = Field(min_length=20, max_length=40)
    completeBy: str = Field(min_length=20, max_length=40)
    approval: ApprovalConsumptionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the sole action claim and prevent extending its original authority bound."""
        if self.claimId != self.actionId or (
            _utc_instant(self.actionCreatedAt) >= _utc_instant(self.completeBy)
            or _utc_instant(self.approval.expiresAt) > _utc_instant(self.completeBy)
        ):
            raise ValueError("journal_invalid_approved_action_claim")
        return self

    def transition_binding(self) -> str:
        """Hash every planned field; observed fields exist only on the full commit type."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()


class ApprovedActionClaimedCapsule(ApprovedActionClaimPlan):
    """Retain atomic claim/consumption as signed evidence, never a reusable grant."""

    approval: ApprovalConsumption

    def transition_binding(self) -> str:
        """Join the exact reservation; the full terminal signature binds SQL observations."""
        return hashlib.sha256(
            canonical(
                self.model_dump(
                    exclude={
                        "intentHash": True,
                        "approval": {"consumedAt", "afterRecordSha256"},
                    }
                )
            )
        ).hexdigest()


class ActionObservationPlan(JournalModel):
    """Reserve one finite source observation, never authoritative business-effect proof."""

    kind: Literal["action_observed"]
    intentHash: Digest
    actionId: Uuid
    claimId: Uuid
    claimRecordHash: Digest
    outcome: Literal["succeeded", "failed", "unknown"]
    effectState: Literal["unknown", "confirmed_not_applied"]
    responseStatus: int | None = Field(default=None, ge=100, le=599)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Only the sole claimed action can acquire an observation of this kind."""
        if self.actionId != self.claimId or (
            self.effectState == "confirmed_not_applied" and self.outcome != "failed"
        ):
            raise ValueError("journal_invalid_action_observation")
        return self

    def transition_binding(self) -> str:
        """Bind all known proposed facts before the owning receipt mutation."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()


class ActionObservedCapsule(ActionObservationPlan):
    """Retain actual source receipt metadata without response bytes or effect inference."""

    receiptId: Uuid
    observedAt: str = Field(min_length=20, max_length=40)
    receiptSha256: Digest
    resultSha256: Digest | None

    @model_validator(mode="after")
    def valid_observation(self) -> Self:
        """Require an explicit original receipt instant, never a refreshed recovery clock."""
        _utc_instant(self.observedAt)
        return self

    def transition_binding(self) -> str:
        """Join the reservation; the signed terminal also binds every SQL observation."""
        return hashlib.sha256(
            canonical(
                self.model_dump(
                    exclude={
                        "intentHash",
                        "receiptId",
                        "observedAt",
                        "receiptSha256",
                        "resultSha256",
                    }
                )
            )
        ).hexdigest()


ActionClaimPlan = ActionClaimedCapsule | ApprovedActionClaimPlan
ActionClaimCapsule = ActionClaimedCapsule | ApprovedActionClaimedCapsule


def action_claim_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, action: str
) -> str:
    """Bind one stable action phase to its independently registered producer epoch."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-action-claim-v1",
                    authority.model_dump(),
                    stream,
                    epoch,
                    service,
                    key,
                    action,
                ]
            ).decode("utf-8"),
        )
    )


def action_observation_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, action: str
) -> str:
    """Bind the separate observed-outcome phase to its independently registered producer epoch."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-action-observation-v1",
                    authority.model_dump(),
                    stream,
                    epoch,
                    service,
                    key,
                    action,
                ]
            ).decode("utf-8"),
        )
    )


def _utc_instant(value: str) -> datetime:
    """Require explicit UTC retention evidence, never local or inferred clocks."""
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() != timedelta(0):
        raise ValueError("journal_utc_required")
    return instant


class DeletionObligationCapsule(JournalModel):
    """Retain only exact content identity, ancestry and already-permitted clocks."""

    kind: Literal["content_expiry_obligated"]
    intentHash: Digest
    contentId: Uuid
    contentSha256: Digest
    metadataSha256: Digest
    contentClass: Literal["input", "result", "knowledge"]
    collectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)
    sourceIds: list[Uuid] = Field(max_length=63)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject extending lifetimes, duplicate ancestry or ambiguous clocks."""
        collected = _utc_instant(self.collectedAt)
        original = _utc_instant(self.originalDeleteBy)
        effective = _utc_instant(self.effectiveDeleteBy)
        if original <= collected or effective > original:
            raise ValueError("journal_invalid_retention_bound")
        if self.sourceIds != sorted(set(self.sourceIds)) or self.contentId in self.sourceIds:
            raise ValueError("journal_invalid_retention_ancestry")
        return self

    def transition_binding(self) -> str:
        """Bind minimal permitted metadata without exposing original content."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


class DeletionRemovalCapsule(JournalModel):
    """Observe local logical removal separately from its obligation or remote erasure."""

    kind: Literal["content_local_removed"]
    intentHash: Digest
    contentId: Uuid
    obligationBindingSha256: Digest
    deleteBy: str = Field(min_length=20, max_length=40)
    removedAt: str = Field(min_length=20, max_length=40)
    payloadBytesReclaimed: SafeInt

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject expiry removal preceding the bound it purports to satisfy."""
        if _utc_instant(self.removedAt) < _utc_instant(self.deleteBy):
            raise ValueError("journal_invalid_removal_clock")
        return self

    def transition_binding(self) -> str:
        """Bind the exact observed proof and the independently recorded obligation."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


RetentionRecordKind = Literal[
    "configuration_body",
    "event_configuration",
    "network_configuration",
    "work_request",
    "task_input",
    "worker_result",
    "plan_body",
    "broker_action",
    "broker_result",
    "work_attempt",
    "validation",
    "disclosure_decision",
    "disclosure_send",
    "disclosure_offer",
    "membership_event",
    "membership_reason",
    "command_result",
    "safety_result",
    "performance",
    "observation",
    "inbox",
    "outbox",
]
RetentionRole = Literal["input", "result", "knowledge", "history", "configuration"]
RETENTION_RECORD_ROLES: dict[RetentionRecordKind, RetentionRole] = {
    "configuration_body": "configuration",
    "event_configuration": "configuration",
    "network_configuration": "configuration",
    "work_request": "input",
    "task_input": "input",
    "worker_result": "result",
    "plan_body": "input",
    "broker_action": "input",
    "broker_result": "result",
    "work_attempt": "history",
    "validation": "result",
    "disclosure_decision": "history",
    "disclosure_send": "history",
    "disclosure_offer": "history",
    "membership_event": "history",
    "membership_reason": "history",
    "command_result": "history",
    "safety_result": "history",
    "performance": "history",
    "observation": "knowledge",
    "inbox": "history",
    "outbox": "history",
}


# These fixed SQL records contain more than one independently bounded private value.
# Their wire inputs keep the existing one-MiB limit; the retained aggregate is bounded too.
RETENTION_AGGREGATE_LIMITS: dict[RetentionRecordKind, int] = {
    "task_input": 2097152,
    "work_attempt": 2097152,
    "broker_action": 2097152,
    "broker_result": 2097152,
}


class RetentionRecordRef(JournalModel):
    """Name one fixed catalogue record without exposing private composite keys."""

    recordKind: RetentionRecordKind
    recordId: Uuid
    recordKeySha256: Digest


class FirstRetentionBoundPlan(JournalModel):
    """Pin a first clock and a finite future body before its owning SQL mutation."""

    recordRef: RetentionRecordRef
    contentRole: RetentionRole
    requestBindingSha256: Digest
    collectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)
    maximumBytes: int = Field(ge=0, le=2097152)
    retentionPolicyRevision: PositiveInt
    sourceBindingsSha256: Digest
    sourceDeleteBy: list[Annotated[str, Field(min_length=20, max_length=40)]] = Field(max_length=64)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject invented clocks, extended source ceilings, and mismatched catalogue roles."""
        collected = _utc_instant(self.collectedAt)
        original = _utc_instant(self.originalDeleteBy)
        effective = _utc_instant(self.effectiveDeleteBy)
        expected = RETENTION_RECORD_ROLES.get(self.recordRef.recordKind)
        if (
            self.contentRole != expected
            or self.maximumBytes
            > RETENTION_AGGREGATE_LIMITS.get(self.recordRef.recordKind, 1048576)
            or not collected < effective <= original
            or any(original > _utc_instant(value) for value in self.sourceDeleteBy)
        ):
            raise ValueError("journal_invalid_first_retention_bound")
        return self

    def transition_binding(self) -> str:
        """Bind one complete first plan without claiming that its body exists."""
        return hashlib.sha256(canonical(self)).hexdigest()


class FirstRetentionBoundCapsule(JournalModel):
    """Observe the exact body bound in owning SQL without retaining private body values."""

    kind: Literal["first_retention_bound"]
    intentHash: Digest
    boundPlan: FirstRetentionBoundPlan
    contentSha256: Digest
    metadataSha256: Digest
    sizeBytes: SafeInt
    boundAt: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Permit only actual bounded collection beneath the independently planned ceiling."""
        if (
            self.sizeBytes > self.boundPlan.maximumBytes
            or not _utc_instant(self.boundPlan.collectedAt)
            <= _utc_instant(self.boundAt)
            < _utc_instant(self.effectiveDeleteBy)
            or _utc_instant(self.effectiveDeleteBy) > _utc_instant(self.boundPlan.effectiveDeleteBy)
        ):
            raise ValueError("journal_invalid_first_retention_completion")
        return self

    def transition_binding(self) -> str:
        """Join actual body facts to their independently prior first plan."""
        return self.boundPlan.transition_binding()


def first_retention_transaction_id(authority: AuthorityRef, record: RetentionRecordRef) -> str:
    """Keep one first transaction for each fixed catalogue key within an authority."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-first-retention-bound-v1",
                    authority.model_dump(),
                    record.recordKind,
                    record.recordId,
                    record.recordKeySha256,
                ]
            ).decode(),
        )
    )


class FirstRetentionBoundIntent(JournalModel):
    """Retain one complete first-bound plan independently before source mutation."""

    kind: Literal["first_retention_bound_planned"] = "first_retention_bound_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    boundPlan: FirstRetentionBoundPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the exact closed record and first plan without granting content authority."""
        if (
            self.scopes != ["deletion"]
            or self.bindingSha256 != self.boundPlan.transition_binding()
            or self.entities
            != [
                EntityRef(
                    family="retention_records",
                    id=self.boundPlan.recordRef.recordId,
                )
            ]
        ):
            raise ValueError("journal_invalid_first_retention_intent")
        return self


# Broker results and the second task-input part are removed with their fixed owner.
SQL_REMOVAL_KINDS = frozenset(RETENTION_RECORD_ROLES) - {"observation", "broker_result"}


class RecordRemovalPlan(JournalModel):
    """Prepay an independent local SQL removal obligation for one closed owning record."""

    firstBoundPlan: FirstRetentionBoundPlan
    firstIntentHash: Digest

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject separate observations/results and the folded task input part as primary owners."""
        ref = self.firstBoundPlan.recordRef
        if ref.recordKind not in SQL_REMOVAL_KINDS or (
            ref.recordKind == "task_input"
            and ref.recordKeySha256 != hashlib.sha256(rfc8785.dumps(ref.recordId)).hexdigest()
        ):
            raise ValueError("journal_invalid_record_removal")
        return self

    def transition_binding(self) -> str:
        """Bind only immutable first facts; actual removal facts arrive after owning SQL."""
        return hashlib.sha256(canonical(self)).hexdigest()


def record_removal_transaction_id(authority: AuthorityRef, record: RetentionRecordRef) -> str:
    """Separate removal custody from the already committed first-bound transaction."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                ["mycelial-record-removal-v1", authority.model_dump(), record.model_dump()]
            ).decode(),
        )
    )


class RecordRemovalIntent(JournalModel):
    """Reserve finite removal evidence before body admission or an existing body's cleanup."""

    kind: Literal["record_removal_planned"] = "record_removal_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    removalPlan: RecordRemovalPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the same fixed primary owner and immutable independent obligation."""
        ref = self.removalPlan.firstBoundPlan.recordRef
        if self.bindingSha256 != self.removalPlan.transition_binding() or self.entities != [
            EntityRef(family="retention_records", id=ref.recordId)
        ]:
            raise ValueError("journal_invalid_record_removal")
        return self


class RemovedRecordPart(JournalModel):
    """Join one actually committed first part without publishing private body values."""

    firstBound: FirstRetentionBoundCapsule
    firstCommitHash: Digest


class RecordLocalRemovedCapsule(JournalModel):
    """Attest local owning SQL removal; this proves no remote erasure or scope completeness."""

    kind: Literal["record_local_removed"] = "record_local_removed"
    intentHash: Digest
    removalPlan: RecordRemovalPlan
    parts: list[RemovedRecordPart] = Field(min_length=1, max_length=2)
    deleteBy: str = Field(min_length=20, max_length=40)
    removedAt: str = Field(min_length=20, max_length=40)
    bytesRemoved: SafeInt

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Allow only each primary record and its fixed, optional result or input part."""
        first = self.parts[0].firstBound
        primary = self.removalPlan.firstBoundPlan.recordRef
        if first.boundPlan != self.removalPlan.firstBoundPlan or (
            first.intentHash != self.removalPlan.firstIntentHash
            or _utc_instant(self.deleteBy) > _utc_instant(self.removedAt)
            or any(
                _utc_instant(self.deleteBy) > _utc_instant(part.firstBound.effectiveDeleteBy)
                or _utc_instant(part.firstBound.boundAt) > _utc_instant(self.removedAt)
                for part in self.parts
            )
        ):
            raise ValueError("journal_invalid_record_removal")
        if len(self.parts) == 2:
            secondary = self.parts[1].firstBound.boundPlan.recordRef
            expected_kind = {"broker_action": "broker_result", "task_input": "task_input"}.get(
                primary.recordKind
            )
            key = (
                f"{primary.recordId}/input"
                if primary.recordKind == "task_input"
                else primary.recordId
            )
            if (
                secondary.recordKind != expected_kind
                or secondary.recordKeySha256 != hashlib.sha256(rfc8785.dumps(key)).hexdigest()
                or secondary == primary
                or (
                    primary.recordKind == "broker_action" and secondary.recordId != primary.recordId
                )
            ):
                raise ValueError("journal_invalid_record_removal")
        return self

    def transition_binding(self) -> str:
        """Retain the independently prior obligation binding across actual expiry floors."""
        return self.removalPlan.transition_binding()


class AllocationIssueInputs(JournalModel):
    """Pin the existing goal/requester/request identity and exact binding."""

    goalId: Uuid
    requestId: Uuid
    operationId: Uuid
    requesterAgentId: Uuid
    recipientAgentId: Uuid
    bindingSha256: Digest
    acceptBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an explicit absolute UTC acceptance bound."""
        _utc_instant(self.acceptBy)
        return self

    def stable_binding(self) -> str:
        """Exclude generated allocation identity and issuance time from retry identity."""
        return hashlib.sha256(canonical(self)).hexdigest()


class AllocationParentReplay(JournalModel):
    """Bind a descendant's original parent allocation and published acceptance."""

    allocationId: Uuid
    observationRecordHash: Digest


class AllocationReplayFacts(JournalModel):
    """Retain only the frozen control binding and named numeric inherited limits.

    Descriptive limits metadata, schema bodies and arbitrary configuration values
    never enter this object. The closed binding retains permitted contract references.
    """

    binding: dict[str, Any]
    numericLimits: dict[str, Annotated[int, Field(ge=-MAX_SAFE, le=MAX_SAFE)]]
    parent: AllocationParentReplay | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject unknown/missing control limits and oversized or untyped bindings."""
        if set(self.numericLimits) != set(LIMITS) or len(rfc8785.dumps(self.binding)) > 4096:
            raise ValueError("journal_invalid_allocation_replay")
        try:
            validate_record("AllocationBinding", self.binding)
        except ServiceFault:
            raise ValueError("journal_invalid_allocation_replay") from None
        delegated = self.binding["scope"] == "accepted_task"
        if delegated != (self.parent is not None) or (
            delegated
            and self.binding["parentTaskRef"]["agentId"] != self.binding["requesterAgentId"]
        ):
            raise ValueError("journal_invalid_allocation_replay")
        for key in ("name", "version"):
            value = self.binding["capabilityRef"][key]
            # Match the frozen control catalogue's bounded identity strings;
            # wire-schema minLength alone permits values its view would omit.
            if not 1 <= len(value.encode()) <= 2048 or "\x00" in value:
                raise ValueError("journal_invalid_allocation_replay")
        return self


class AllocationIssuePlan(JournalModel):
    """Pin first issuance and exact source accounting/CAS snapshots before SQL."""

    allocationId: Uuid
    issuedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)
    beforeGoalRevision: PositiveInt
    afterGoalRevision: PositiveInt
    beforeRequestsUsed: SafeInt
    afterRequestsUsed: PositiveInt
    unitsCharged: Annotated[int, Field(ge=1, le=1)]
    reservationHeld: bool
    inheritedLimitsSha256: Digest
    depth: int = Field(ge=1, le=64)
    allocationRecordSha256: Digest
    policyRevision: SafeInt
    limitsRevision: SafeInt

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Allow exactly one charged held unit; unknown peer outcomes never refund it."""
        if (
            self.afterGoalRevision != self.beforeGoalRevision + 1
            or self.afterRequestsUsed != self.beforeRequestsUsed + 1
            or self.reservationHeld is not True
            or _utc_instant(self.issuedAt) >= _utc_instant(self.expiresAt)
        ):
            raise ValueError("journal_invalid_allocation_accounting")
        return self


class RecoverableAllocationIssuePlan(AllocationIssuePlan):
    """Add reconstructible controls without changing historical plan serialization."""

    replayFacts: AllocationReplayFacts


AllocationPlan = RecoverableAllocationIssuePlan | AllocationIssuePlan


class AllocationIssuedCapsule(AllocationIssuePlan):
    """Retain exact issuance and cumulative delta without private/request JSON."""

    kind: Literal["allocation_issued"]
    intentHash: Digest
    goalId: Uuid
    requestId: Uuid
    operationId: Uuid
    requesterAgentId: Uuid
    recipientAgentId: Uuid
    bindingSha256: Digest

    def transition_binding(self) -> str:
        """Bind the full first issuance, excluding only its intent transport link."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


class RecoverableAllocationIssuedCapsule(AllocationIssuedCapsule):
    """Retain the same spent issuance with its independently pinned safe controls."""

    replayFacts: AllocationReplayFacts


def allocation_transaction_id(
    authority: AuthorityRef, goal_id: str, requester_agent_id: str, request_id: str
) -> str:
    """Use the source unique key, never a new allocation UUID, clock or binding hash."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="goals", id=goal_id)
    EntityRef(family="coordinator", id=requester_agent_id)
    EntityRef(family="coordinator", id=request_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-allocation-issue-v1",
                    authority.model_dump(),
                    goal_id,
                    requester_agent_id,
                    request_id,
                    "allocation_issue",
                ]
            ).decode("utf-8"),
        )
    )


def allocation_capsule(
    inputs: AllocationIssueInputs, plan: AllocationIssuePlan, intent_hash: str = "0" * 64
) -> AllocationIssuedCapsule:
    """Join stable request facts with independently pinned first issuance."""
    if plan.expiresAt != inputs.acceptBy:
        raise ValueError("journal_allocation_expiry_mismatch")
    capsule_type = (
        RecoverableAllocationIssuedCapsule
        if isinstance(plan, RecoverableAllocationIssuePlan)
        else AllocationIssuedCapsule
    )
    if isinstance(plan, RecoverableAllocationIssuePlan):
        binding = plan.replayFacts.binding
        if (
            hashlib.sha256(rfc8785.dumps(binding)).hexdigest() != inputs.bindingSha256
            or binding["rootGoalRef"]["goalId"] != inputs.goalId
            or (
                binding["scope"] == "goal_plan"
                and (
                    binding["rootGoalRef"]["agentId"] != inputs.requesterAgentId or plan.depth != 1
                )
            )
            or (binding["scope"] == "accepted_task" and plan.depth < 2)
            or any(
                binding[key] != getattr(inputs, key)
                for key in ("requestId", "operationId", "requesterAgentId", "recipientAgentId")
            )
            or binding["acceptBy"] != inputs.acceptBy
        ):
            raise ValueError("journal_allocation_replay_mismatch")
    return capsule_type(
        **plan.model_dump(),
        kind="allocation_issued",
        intentHash=intent_hash,
        **inputs.model_dump(exclude={"acceptBy"}),
    )


class AllocationClaimClosedCapsule(JournalModel):
    """Close definite unclaimed expiry without refunding its first cumulative charge."""

    kind: Literal["allocation_claim_closed"]
    intentHash: Digest
    goalId: Uuid
    allocationId: Uuid
    requesterAgentId: Uuid
    requestId: Uuid
    bindingSha256: Digest
    beforeAllocationRevision: PositiveInt
    afterAllocationRevision: PositiveInt
    beforeRecordSha256: Digest
    afterRecordSha256: Digest
    expiresAt: str = Field(min_length=20, max_length=40)
    closedAt: str = Field(min_length=20, max_length=40)
    minimumRequestsUsed: PositiveInt
    reason: Literal["acceptance_elapsed"]
    reservationHeld: bool
    unitsCharged: Annotated[int, Field(ge=1, le=1)]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Pin deterministic closure time and exactly one source record revision."""
        _utc_instant(self.expiresAt)
        if (
            self.reservationHeld is not False
            or self.closedAt != self.expiresAt
            or self.afterAllocationRevision != self.beforeAllocationRevision + 1
        ):
            raise ValueError("journal_invalid_allocation_close")
        return self

    def transition_binding(self) -> str:
        """Bind all closure facts except the intent transport link."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()


def validate_allocation_close_issue(
    closure: AllocationClaimClosedCapsule, issue: AllocationIssuedCapsule
) -> None:
    """Require this narrow closure to release only its unchanged captured first issuance."""
    if (
        closure.goalId != issue.goalId
        or closure.allocationId != issue.allocationId
        or closure.requesterAgentId != issue.requesterAgentId
        or closure.requestId != issue.requestId
        or closure.bindingSha256 != issue.bindingSha256
        or closure.expiresAt != issue.expiresAt
        or closure.minimumRequestsUsed != issue.afterRequestsUsed
        or closure.beforeAllocationRevision != 1
        or closure.beforeRecordSha256 != issue.allocationRecordSha256
    ):
        raise ValueError("journal_allocation_close_issue_mismatch")


def allocation_close_transaction_id(authority: AuthorityRef, allocation_id: str) -> str:
    """Retain one closure identity across retries without a clock or producer reset."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="request_allocations", id=allocation_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-allocation-close-v1",
                    authority.model_dump(),
                    allocation_id,
                    "allocation_claim_close",
                ]
            ).decode("utf-8"),
        )
    )


class AllocationClaimCloseIntentRequest(JournalModel):
    """Reserve the complete deterministic closure before changing source SQL."""

    transactionId: TransactionId
    capsule: AllocationClaimClosedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an unlinked capsule before its independently pinned first intent."""
        if self.capsule.intentHash != "0" * 64:
            raise ValueError("journal_invalid_allocation_close")
        return self


class AllocationClaimedCapsule(JournalModel):
    """Pin first provider claim while retaining the original charge and reservation."""

    kind: Literal["allocation_claimed"]
    intentHash: Digest
    goalId: Uuid
    allocationId: Uuid
    requesterAgentId: Uuid
    requestId: Uuid
    bindingSha256: Digest
    claimedByAgentId: Uuid
    beforeAllocationRevision: PositiveInt
    afterAllocationRevision: PositiveInt
    beforeRecordSha256: Digest
    afterRecordSha256: Digest
    expiresAt: str = Field(min_length=20, max_length=40)
    claimedAt: str = Field(min_length=20, max_length=40)
    minimumRequestsUsed: PositiveInt
    reservationHeld: bool
    unitsCharged: Annotated[int, Field(ge=1, le=1)]
    inheritedLimitsSha256: Digest
    policyRevision: SafeInt
    limitsRevision: SafeInt

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require one held charged unit and a first claim before its absolute expiry."""
        if (
            self.reservationHeld is not True
            or self.afterAllocationRevision != self.beforeAllocationRevision + 1
            or _utc_instant(self.claimedAt) >= _utc_instant(self.expiresAt)
        ):
            raise ValueError("journal_invalid_allocation_claim")
        return self

    def transition_binding(self) -> str:
        """Bind the entire first plan except its intent transport link."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()

    def stable_binding(self) -> str:
        """Recover the first plan despite later proposed clocks or policy snapshots.

        Policy and limits revisions remain fully bound in the first plan. The
        source must reject a stale plan, never replace it with a refreshed one.
        """
        return hashlib.sha256(
            canonical(
                self.model_dump(
                    exclude={
                        "intentHash",
                        "claimedAt",
                        "afterRecordSha256",
                        "inheritedLimitsSha256",
                        "numericLimits",
                        "policyRevision",
                        "limitsRevision",
                    }
                )
            )
        ).hexdigest()


class RecoverableAllocationClaimedCapsule(AllocationClaimedCapsule):
    """Retain the claimed numeric controls without descriptive profile metadata.

    The full profile hash and source after-record hash still bind the original
    claim. First-plan retry identity excludes these proposed limits, while its
    transition binding and signed intent include every retained numeric value.
    """

    numericLimits: dict[str, Annotated[int, Field(ge=-MAX_SAFE, le=MAX_SAFE)]]

    @model_validator(mode="after")
    def numeric_controls(self) -> Self:
        """Use exactly the frozen control catalogue, with no arbitrary numeric keys."""
        if set(self.numericLimits) != set(LIMITS):
            raise ValueError("journal_invalid_allocation_claim_limits")
        return self


AllocationClaimPlan = RecoverableAllocationClaimedCapsule | AllocationClaimedCapsule


def allocation_claim_transaction_id(authority: AuthorityRef, allocation_id: str) -> str:
    """Use one authority/allocation/claim identity independent of time and producer."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="request_allocations", id=allocation_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-allocation-claim-v1",
                    authority.model_dump(),
                    allocation_id,
                    "allocation_claim",
                ]
            ).decode("utf-8"),
        )
    )


def validate_allocation_claim_issue(
    claim: AllocationClaimedCapsule, issue: AllocationIssuedCapsule
) -> None:
    """Require the exact unchanged captured first issuance and addressed provider."""
    if (
        claim.goalId != issue.goalId
        or claim.allocationId != issue.allocationId
        or claim.requesterAgentId != issue.requesterAgentId
        or claim.requestId != issue.requestId
        or claim.bindingSha256 != issue.bindingSha256
        or claim.expiresAt != issue.expiresAt
        or claim.claimedByAgentId != issue.recipientAgentId
        or claim.minimumRequestsUsed != issue.afterRequestsUsed
        or claim.beforeAllocationRevision != 1
        or claim.beforeRecordSha256 != issue.allocationRecordSha256
        or _utc_instant(claim.claimedAt) < _utc_instant(issue.issuedAt)
    ):
        raise ValueError("journal_allocation_claim_issue_mismatch")


class AllocationClaimIntentRequest(JournalModel):
    """Propose a full first claim without letting retry clocks replace it."""

    transactionId: TransactionId
    claim: AllocationClaimPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the first plan proposal to be unlinked."""
        if self.claim.intentHash != "0" * 64:
            raise ValueError("journal_invalid_allocation_claim")
        return self


class ObservationTaskRef(JournalModel):
    """Retain only the addressed provider and task identity, never task content."""

    agentId: Uuid
    taskId: Uuid


class ProviderAcceptedObservation(JournalModel):
    """Retain the exact provider acceptance identity and its original observation clock."""

    state: Literal["accepted"]
    reportedByAgentId: Uuid
    observedAt: str = Field(min_length=20, max_length=40)
    taskRef: ObservationTaskRef

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an explicit UTC clock and a task belonging to the reporting provider."""
        _utc_instant(self.observedAt)
        if self.taskRef.agentId != self.reportedByAgentId:
            raise ValueError("journal_invalid_observation_provider")
        return self


class ProviderNegativeObservation(JournalModel):
    """Retain a definite negative decision without inventing a task or null fields."""

    state: Literal["declined", "withdrawn", "expired"]
    reportedByAgentId: Uuid
    observedAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an explicit UTC clock for the original provider decision."""
        _utc_instant(self.observedAt)
        return self


class AllocationObservedCapsule(JournalModel):
    """Pin one first provider decision without refunding its cumulative charged unit."""

    kind: Literal["allocation_observed"]
    intentHash: Digest
    goalId: Uuid
    allocationId: Uuid
    requesterAgentId: Uuid
    requestId: Uuid
    bindingSha256: Digest
    beforeAllocationRevision: PositiveInt
    afterAllocationRevision: PositiveInt
    beforeRecordSha256: Digest
    afterRecordSha256: Digest
    acceptanceObservation: ProviderAcceptedObservation | ProviderNegativeObservation
    minimumRequestsUsed: PositiveInt
    reservationHeld: bool
    continuationOpen: bool
    unitsCharged: Annotated[int, Field(ge=1, le=1)]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain the accepted hold and allow an already stopped task to stay closed."""
        accepted = self.acceptanceObservation.state == "accepted"
        if (
            self.afterAllocationRevision != self.beforeAllocationRevision + 1
            or self.reservationHeld is not accepted
            or (self.continuationOpen and not accepted)
        ):
            raise ValueError("journal_invalid_allocation_observation")
        return self

    def transition_binding(self) -> str:
        """Bind the exact provider decision and source CAS snapshots except intent linkage."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()

    def stable_binding(self) -> str:
        """Retain every fixed decision fact; no generated retry clock is permitted."""
        return self.transition_binding()


def allocation_observation_transaction_id(authority: AuthorityRef, allocation_id: str) -> str:
    """Use one first-observation identity per authority/allocation and fixed phase."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="request_allocations", id=allocation_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-allocation-observation-v1",
                    authority.model_dump(),
                    allocation_id,
                    "allocation_observation",
                ]
            ).decode("utf-8"),
        )
    )


def validate_allocation_observation_parents(
    observation: AllocationObservedCapsule,
    issue: AllocationIssuedCapsule,
    claim: AllocationClaimedCapsule | None,
    limits: AllocationLimitsState | None = None,
) -> None:
    """Bind the decision to the exact issued or claimed state it follows."""
    decision = observation.acceptanceObservation
    if claim is None:
        if decision.state == "accepted" or limits is not None:
            raise ValueError("journal_acceptance_requires_claim")
        revision, record_hash = 1, issue.allocationRecordSha256
    else:
        validate_allocation_claim_issue(claim, issue)
        revision, record_hash = claim.afterAllocationRevision, claim.afterRecordSha256
        if limits is not None:
            if limits.phase != "claimed" or limits.allocationId != claim.allocationId:
                raise ValueError("journal_allocation_observation_parent_mismatch")
            revision, record_hash = limits.revision, limits.recordSha256
    if (
        observation.goalId != issue.goalId
        or observation.allocationId != issue.allocationId
        or observation.requesterAgentId != issue.requesterAgentId
        or observation.requestId != issue.requestId
        or observation.bindingSha256 != issue.bindingSha256
        or observation.minimumRequestsUsed != issue.afterRequestsUsed
        or observation.beforeAllocationRevision != revision
        or observation.beforeRecordSha256 != record_hash
        or decision.reportedByAgentId != issue.recipientAgentId
        or _utc_instant(decision.observedAt) < _utc_instant(issue.issuedAt)
        or (
            decision.state == "accepted"
            and _utc_instant(decision.observedAt) >= _utc_instant(issue.expiresAt)
        )
    ):
        raise ValueError("journal_allocation_observation_parent_mismatch")


class WorkerLaunchPlan(JournalModel):
    """Pin initial job/session identities and exact authority before capacity leaves pending."""

    providerAgentId: Uuid
    taskRef: ObservationTaskRef
    jobId: Uuid
    attemptId: Uuid
    sessionId: Uuid
    resultId: Uuid
    generation: Literal[1] = 1
    beforeTaskRevision: PositiveInt
    beforeTaskSha256: Digest
    acceptedTermsSha256: Digest
    inputSha256: Digest
    inputProvenanceSha256: Digest
    inputReferencesSha256: Digest
    handlerSha256: Digest
    handlerActivationId: Uuid
    handlerActivationRevision: PositiveInt
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    inheritedLimitsSha256: Digest
    acceptedAt: str = Field(min_length=20, max_length=40)
    taskCompleteBy: str = Field(min_length=20, max_length=40)
    inputCollectedAt: str = Field(min_length=20, max_length=40)
    inputDeleteBy: str = Field(min_length=20, max_length=40)
    completeBy: str = Field(min_length=20, max_length=40)
    pendingReservationHeld: Literal[True] = True
    recovery: LaunchRecoveryFacts | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Forbid widened original work/input windows or another agent's task."""
        deadline = _utc_instant(self.completeBy)
        if (
            self.taskRef.agentId != self.providerAgentId
            or len({self.jobId, self.attemptId, self.sessionId, self.resultId}) != 4
            or not _utc_instant(self.acceptedAt) < deadline <= _utc_instant(self.taskCompleteBy)
            or not _utc_instant(self.inputCollectedAt)
            < deadline
            <= _utc_instant(self.inputDeleteBy)
        ):
            raise ValueError("journal_invalid_worker_launch_plan")
        if self.recovery is not None:
            row = self.recovery.beforeTask
            view = row["record"]
            # Deferred input_sha256 hashes the delivery envelope; inputSha256
            # hashes the worker value. Both are sealed, but they are distinct.
            if (
                row["task_id"] != self.taskRef.taskId
                or view["taskRef"] != self.taskRef.model_dump()
                or view["requesterAgentId"] != row["requester_id"]
                or view["revision"] != self.beforeTaskRevision
                or view["acceptedTerms"].get("requestId") != row["request_id"]
                or view["acceptedTerms"].get("completeBy") != self.taskCompleteBy
                or row["input_collected_at"] != self.inputCollectedAt
                or row["input_delete_by"] != self.inputDeleteBy
                or view["lifecycle"] != "open"
                or view["progress"] not in {"waiting", "ready"}
            ):
                raise ValueError("journal_invalid_launch_recovery_facts")
        return self

    def transition_binding(self) -> str:
        """Bind every first identity and source authority fact; contain no session secret."""
        return hashlib.sha256(canonical(self)).hexdigest()

    def stable_binding(self) -> str:
        """Recover original generated IDs across an ambiguous reservation reply."""
        return hashlib.sha256(
            canonical(
                self.model_dump(exclude={"jobId", "attemptId", "sessionId", "resultId", "recovery"})
            )
        ).hexdigest()


class WorkerCapacity(JournalModel):
    """Record actual bounded queue occupancy without treating it as a complete ledger."""

    pending: SafeInt
    running: SafeInt
    returnReserved: SafeInt


class WorkerLaunchClaimedCapsule(WorkerLaunchPlan):
    """Observe one launch reservation, never assert process start or stopping."""

    kind: Literal["worker_launch_claimed"]
    intentHash: Digest
    supervisorId: Uuid
    coordinatorGeneration: PositiveInt
    createdAt: str = Field(min_length=20, max_length=40)
    initialJobState: Literal["starting"] = "starting"
    initialSessionState: Literal["active"] = "active"
    executionState: Literal["unknown"] = "unknown"
    initialJobSha256: Digest
    initialSessionSha256: Digest
    afterTaskRevision: PositiveInt
    afterTaskSha256: Digest
    beforeCapacity: WorkerCapacity
    afterCapacity: WorkerCapacity
    controls: LaunchControlObservation | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def valid_claim(self) -> Self:
        """Require one atomic pending-to-running transfer and the actual original clock."""
        before, after = self.beforeCapacity, self.afterCapacity
        if (
            self.afterTaskRevision != self.beforeTaskRevision + 1
            or not _utc_instant(self.acceptedAt)
            <= _utc_instant(self.createdAt)
            < _utc_instant(self.completeBy)
            or after.pending != before.pending - 1
            or after.running != before.running + 1
            or after.returnReserved != before.returnReserved + 1
        ):
            raise ValueError("journal_invalid_worker_launch_claim")
        if (self.controls is None) != (self.recovery is None):
            raise ValueError("journal_invalid_launch_controls")
        if self.controls is not None and self.recovery is not None:
            controls = self.controls
            expected = copy.deepcopy(self.recovery.beforeTask)
            expected["record"].update(
                progress="running",
                waitReasons=[],
                updatedAt=self.createdAt,
                revision=self.afterTaskRevision,
            )
            expected["record"]["executionObservation"].update(
                state="unknown", observedAt=self.createdAt
            )
            job, session = controls.job, controls.session
            terms = expected["record"]["acceptedTerms"]
            context = {
                "kind": "task",
                "taskRef": self.taskRef.model_dump(),
                **{
                    key: terms.get(key)
                    for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
                },
            }
            expected_session = {
                "sessionId": self.sessionId,
                "agentId": self.providerAgentId,
                "jobId": self.jobId,
                "generation": 1,
                "context": context,
                "role": "capability",
                "scopes": ["job:input:read", "job:result:write", "job:action:request"],
                "issuedAt": self.createdAt,
                "expiresAt": self.completeBy,
                "state": "active",
            }
            if (
                controls.afterTask != expected
                or controls.afterCapacityRevision != controls.beforeCapacityRevision + 1
                or hashlib.sha256(canonical(job)).hexdigest() != self.initialJobSha256
                or hashlib.sha256(canonical(session)).hexdigest() != self.initialSessionSha256
                or session != expected_session
                or any(
                    job.get(key) != value
                    for key, value in {
                        "jobId": self.jobId,
                        "agentId": self.providerAgentId,
                        "attemptId": self.attemptId,
                        "generation": 1,
                        "context": context,
                        "role": "capability",
                        "state": "starting",
                        "createdAt": self.createdAt,
                        "updatedAt": self.createdAt,
                        "completeBy": self.completeBy,
                        "contractRef": terms.get("capabilityRef"),
                    }.items()
                )
                or hashlib.sha256(canonical(job["inputRefs"])).hexdigest()
                != self.inputReferencesSha256
                or len(canonical(self)) > 65536
            ):
                raise ValueError("journal_invalid_launch_controls")
        return self

    def plan(self) -> WorkerLaunchPlan:
        """Project only the independently reserved first-launch facts."""
        return WorkerLaunchPlan.model_validate(
            self.model_dump(include=set(WorkerLaunchPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the intent; the signed terminal retains exact source observations."""
        return self.plan().transition_binding()


def worker_launch_transaction_id(authority: AuthorityRef, plan: WorkerLaunchPlan) -> str:
    """Reserve only one first launch for an addressed provider task."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                ["mycelial-worker-launch-v1", authority.model_dump(), plan.taskRef.model_dump(), 1]
            ).decode("utf-8"),
        )
    )


def worker_launch_entities(plan: WorkerLaunchPlan) -> list[EntityRef]:
    """Keep aggregate capacity, task and stable job identity explicit."""
    return [
        EntityRef(family="work_capacity", id=plan.providerAgentId),
        EntityRef(family="work_tasks", id=plan.taskRef.taskId),
        EntityRef(family="worker_jobs", id=plan.jobId),
    ]


class WorkerSessionReplacementPlan(JournalModel):
    """Pin exact active channel before-state and one replacement on the original job."""

    providerAgentId: Uuid
    taskRef: ObservationTaskRef
    jobId: Uuid
    attemptId: Uuid
    resultId: Uuid
    supervisorId: Uuid
    coordinatorGeneration: PositiveInt
    initialLaunchRecordHash: Digest
    previousRecordHash: Digest
    beforeGeneration: PositiveInt
    afterGeneration: PositiveInt
    previousSessionId: Uuid
    nextSessionId: Uuid
    beforeJobSha256: Digest
    beforeSessionSha256: Digest
    beforeJobState: Literal["starting", "running"]
    jobCreatedAt: str = Field(min_length=20, max_length=40)
    previousIssuedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    inheritedLimitsSha256: Digest
    capacityUnchanged: Literal[True] = True

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Advance once, fence the previous identity and keep its original authority end."""
        if (
            self.providerAgentId != self.taskRef.agentId
            or self.afterGeneration != self.beforeGeneration + 1
            or self.nextSessionId == self.previousSessionId
            or not _utc_instant(self.jobCreatedAt)
            <= _utc_instant(self.previousIssuedAt)
            < _utc_instant(self.expiresAt)
        ):
            raise ValueError("journal_invalid_worker_session_plan")
        return self

    def transition_binding(self) -> str:
        """Bind original job, exact CAS and reserved next public identity, without credentials."""
        return hashlib.sha256(canonical(self)).hexdigest()

    def stable_binding(self) -> str:
        """Recover the first next session ID across an ambiguous reservation reply."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"nextSessionId"}))).hexdigest()


class WorkerSessionReplacedCapsule(WorkerSessionReplacementPlan):
    """Observe an atomic old-channel fence and replacement, never process relaunch."""

    kind: Literal["worker_session_replaced"]
    intentHash: Digest
    replacedAt: str = Field(min_length=20, max_length=40)
    afterJobSha256: Digest
    afterSessionSha256: Digest

    @model_validator(mode="after")
    def valid_replacement(self) -> Self:
        """Keep the observed replacement within the original finite job/session lifetime."""
        if (
            not _utc_instant(self.previousIssuedAt)
            <= _utc_instant(self.replacedAt)
            < _utc_instant(self.expiresAt)
        ):
            raise ValueError("journal_invalid_worker_session_clock")
        return self

    def plan(self) -> WorkerSessionReplacementPlan:
        """Project the exact independent reservation without observed after-fields."""
        return WorkerSessionReplacementPlan.model_validate(
            self.model_dump(include=set(WorkerSessionReplacementPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the original before-state while terminal signature seals actual observations."""
        return self.plan().transition_binding()


def worker_session_transaction_id(
    authority: AuthorityRef, plan: WorkerSessionReplacementPlan
) -> str:
    """Keep one next-generation replacement identity per original job/source generation."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-worker-session-replacement-v1",
                    authority.model_dump(),
                    plan.jobId,
                    plan.beforeGeneration,
                ]
            ).decode("utf-8"),
        )
    )


def validate_worker_session_parent(
    plan: WorkerSessionReplacementPlan,
    initial: WorkerLaunchClaimedCapsule,
    previous: WorkerSessionReplacedCapsule | None,
    initial_hash: str,
    previous_hash: str,
) -> None:
    """Reject substituted jobs, generation gaps, forks or refreshed original clocks."""
    if (
        plan.initialLaunchRecordHash != initial_hash
        or plan.previousRecordHash != previous_hash
        or plan.providerAgentId != initial.providerAgentId
        or plan.taskRef != initial.taskRef
        or plan.jobId != initial.jobId
        or plan.attemptId != initial.attemptId
        or plan.resultId != initial.resultId
        or plan.supervisorId != initial.supervisorId
        or plan.coordinatorGeneration != initial.coordinatorGeneration
        or plan.jobCreatedAt != initial.createdAt
        or plan.expiresAt != initial.completeBy
        or plan.beforeGeneration != (previous.afterGeneration if previous is not None else 1)
        or plan.previousSessionId
        != (previous.nextSessionId if previous is not None else initial.sessionId)
        or plan.previousIssuedAt
        != (previous.replacedAt if previous is not None else initial.createdAt)
        or plan.beforeSessionSha256
        != (previous.afterSessionSha256 if previous is not None else initial.initialSessionSha256)
    ):
        raise ValueError("journal_worker_session_parent_mismatch")


class TaskAcceptancePlan(JournalModel):
    """Pin one server task and source acceptance CAS without retaining private terms."""

    providerAgentId: Uuid
    requesterAgentId: Uuid
    requesterPrincipalId: Uuid
    requestId: Uuid
    taskRef: ObservationTaskRef
    rootGoalAgentId: Uuid
    rootGoalId: Uuid
    allocationId: Uuid
    operationId: Uuid
    parentTaskRef: ObservationTaskRef | None
    requestSha256: Digest
    claimedAllocationSha256: Digest
    acceptedTermsSha256: Digest
    capabilitySha256: Digest
    beforeDecisionRevision: PositiveInt
    beforeDecisionSha256: Digest
    policyActivationId: Uuid
    policyRevision: PositiveInt
    inheritedLimitsSha256: Digest
    receivedAt: str = Field(min_length=20, max_length=40)
    acceptEndsAt: str = Field(min_length=20, max_length=40)
    completeBy: str = Field(min_length=20, max_length=40)
    authorization: Literal["policy_allow"] = "policy_allow"
    pendingReservationHeld: Literal[True] = True
    inputMode: Literal["inline", "deferred"]
    inputRequired: bool

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the provider/task identity and original finite acceptance window exact."""
        if self.taskRef.agentId != self.providerAgentId or not (
            _utc_instant(self.receivedAt)
            < _utc_instant(self.acceptEndsAt)
            <= _utc_instant(self.completeBy)
        ):
            raise ValueError("journal_invalid_task_acceptance_plan")
        return self

    def transition_binding(self) -> str:
        """Bind the complete first task identity and authority/source plan."""
        return hashlib.sha256(canonical(self)).hexdigest()

    def stable_binding(self) -> str:
        """Recover the first task ID across source exit, never mint a replacement task."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"taskRef"}))).hexdigest()


class TaskAcceptedCapsule(TaskAcceptancePlan):
    """Retain the actual atomic provider acceptance and initial non-executing task."""

    kind: Literal["task_accepted"]
    intentHash: Digest
    acceptedAt: str = Field(min_length=20, max_length=40)
    afterDecisionRevision: PositiveInt
    afterDecisionSha256: Digest
    initialTaskSha256: Digest
    initialTaskRevision: Literal[1] = 1
    initialExecutionState: Literal["not_started"] = "not_started"
    coordinatorGeneration: PositiveInt

    @model_validator(mode="after")
    def valid_acceptance(self) -> Self:
        """Keep observed acceptance within its original window and increment exactly once."""
        if self.afterDecisionRevision != self.beforeDecisionRevision + 1 or not (
            _utc_instant(self.receivedAt)
            <= _utc_instant(self.acceptedAt)
            < _utc_instant(self.acceptEndsAt)
        ):
            raise ValueError("journal_invalid_task_acceptance")
        return self

    def plan(self) -> TaskAcceptancePlan:
        """Project the exact reserved plan without source observation fields."""
        return TaskAcceptancePlan.model_validate(
            self.model_dump(include=set(TaskAcceptancePlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the reservation; the signed terminal retains actual acceptance observations."""
        return self.plan().transition_binding()


class ApprovedTaskAcceptancePlan(JournalModel):
    """Freeze exact approval/task before-facts without changing signed policy-allow bytes.

    The shared business fields deliberately remain independent of the existing
    signed plan. Adding approval defaults to that old model would rewrite history.
    """

    providerAgentId: Uuid
    requesterAgentId: Uuid
    requesterPrincipalId: Uuid
    requestId: Uuid
    taskRef: ObservationTaskRef
    rootGoalAgentId: Uuid
    rootGoalId: Uuid
    allocationId: Uuid
    operationId: Uuid
    parentTaskRef: ObservationTaskRef | None
    requestSha256: Digest
    claimedAllocationSha256: Digest
    acceptedTermsSha256: Digest
    capabilitySha256: Digest
    beforeDecisionRevision: PositiveInt
    beforeDecisionSha256: Digest
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    inheritedLimitsSha256: Digest
    receivedAt: str = Field(min_length=20, max_length=40)
    acceptEndsAt: str = Field(min_length=20, max_length=40)
    completeBy: str = Field(min_length=20, max_length=40)
    authorization: Literal["owner_approval"] = "owner_approval"
    pendingReservationHeld: Literal[True] = True
    inputMode: Literal["inline", "deferred"]
    inputRequired: bool
    approval: ApprovalConsumptionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep task identity and both original authority windows unchanged."""
        if (
            self.taskRef.agentId != self.providerAgentId
            or not (
                _utc_instant(self.receivedAt)
                < _utc_instant(self.acceptEndsAt)
                <= _utc_instant(self.completeBy)
            )
            or _utc_instant(self.approval.expiresAt) > _utc_instant(self.acceptEndsAt)
        ):
            raise ValueError("journal_invalid_approved_task_plan")
        return self

    def transition_binding(self) -> str:
        """Bind every first task and granted approval before-fact."""
        return hashlib.sha256(canonical(self)).hexdigest()

    def stable_binding(self) -> str:
        """Recover the first task ID without replacing its exact original grant."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"taskRef"}))).hexdigest()


class ApprovedTaskAcceptedCapsule(ApprovedTaskAcceptancePlan):
    """Retain one atomic approval consumption/task acceptance, never another grant."""

    kind: Literal["approved_task_accepted"]
    intentHash: Digest
    acceptedAt: str = Field(min_length=20, max_length=40)
    afterDecisionRevision: PositiveInt
    afterDecisionSha256: Digest
    initialTaskSha256: Digest
    initialTaskRevision: Literal[1] = 1
    initialExecutionState: Literal["not_started"] = "not_started"
    coordinatorGeneration: PositiveInt
    approval: ApprovalConsumption

    @model_validator(mode="after")
    def valid_acceptance(self) -> Self:
        """Validate actual source clocks without inventing their intra-transaction order."""
        accepted = _utc_instant(self.acceptedAt)
        if (
            self.afterDecisionRevision != self.beforeDecisionRevision + 1
            or not _utc_instant(self.receivedAt) <= accepted < _utc_instant(self.acceptEndsAt)
            or not _utc_instant(self.approval.grantedAt)
            <= accepted
            < _utc_instant(self.approval.expiresAt)
        ):
            raise ValueError("journal_invalid_approved_task_acceptance")
        return self

    def plan(self) -> ApprovedTaskAcceptancePlan:
        """Join the complete first task/grant plan without observed consumption fields."""
        value = self.model_dump(include=set(ApprovedTaskAcceptancePlan.model_fields))
        value["approval"] = self.approval.model_dump(
            include=set(ApprovalConsumptionPlan.model_fields)
        )
        return ApprovedTaskAcceptancePlan.model_validate(value)

    def transition_binding(self) -> str:
        """Join the exact reservation while the signed terminal retains both observations."""
        return self.plan().transition_binding()


TaskAcceptancePlans = TaskAcceptancePlan | ApprovedTaskAcceptancePlan
TaskAcceptedCapsules = TaskAcceptedCapsule | ApprovedTaskAcceptedCapsule


def task_acceptance_entities(plan: TaskAcceptancePlans) -> list[EntityRef]:
    """Keep combined consumption/task identities explicit in both custody and replay."""
    task = EntityRef(family="work_tasks", id=plan.taskRef.taskId)
    if isinstance(plan, ApprovedTaskAcceptancePlan):
        return [EntityRef(family="approvals", id=plan.approval.approvalId), task]
    return [task]


def task_acceptance_scopes(plan: TaskAcceptancePlans) -> list[Literal["action", "child"]]:
    """Require both registered action and child authority for combined acceptance."""
    return ["action", "child"] if isinstance(plan, ApprovedTaskAcceptancePlan) else ["child"]


def task_acceptance_transaction_id(authority: AuthorityRef, plan: TaskAcceptancePlans) -> str:
    """Retain one acceptance identity per original addressed requester/request."""
    return accepted_request_transaction_id(authority, plan.requesterAgentId, plan.requestId)


def accepted_request_transaction_id(authority: AuthorityRef, requester: str, request: str) -> str:
    """Name the acceptance of one request when its plan is not here any more."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                ["mycelial-task-acceptance-v1", authority.model_dump(), requester, request]
            ).decode(),
        )
    )


class AllocationTaskState(JournalModel):
    """Retain only closed live-task safety facts and a digest, never task content."""

    revision: PositiveInt
    viewSha256: Digest
    coreSha256: Digest
    lifecycle: Literal["open", "completed", "failed", "cancelled", "expired"]
    cancellationState: Literal["none", "requested", "confirmed", "unconfirmed"]
    executionState: Literal["not_started", "running", "completed", "failed", "stopped", "unknown"]
    childrenStopState: Literal["none", "confirmed", "unconfirmed"]
    externalEffectState: Literal["none", "unknown", "confirmed_applied"]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Preserve the TaskView contract's terminal stopping invariants."""
        if self.lifecycle == "cancelled" and (
            self.cancellationState != "confirmed"
            or self.childrenStopState not in {"none", "confirmed"}
            or self.executionState not in {"not_started", "stopped"}
        ):
            raise ValueError("journal_invalid_cancelled_task")
        if self.lifecycle == "completed" and self.executionState != "completed":
            raise ValueError("journal_invalid_completed_task")
        return self

    def continuation_open(self) -> bool:
        """Close continuation on known stop intent independently of physical stopping."""
        return self.lifecycle == "open" and self.cancellationState == "none"

    def require_successor(self, current: AllocationTaskState) -> None:
        """Reject task rollback/conflicts while allowing dynamic child/effect observations."""
        if current.revision < self.revision or (
            current.revision == self.revision
            and (
                current.coreSha256 != self.coreSha256
                or (current.lifecycle, current.cancellationState, current.executionState)
                != (self.lifecycle, self.cancellationState, self.executionState)
            )
        ):
            raise ValueError("journal_task_revision_conflict")

    def settled(self) -> bool:
        """Use the owning framework rule; stopping never implies effect settlement."""
        from mycelial.services.delegation import task_settled

        return task_settled(
            {
                "lifecycle": self.lifecycle,
                "cancellation": {
                    "state": self.cancellationState,
                    "childrenStopState": self.childrenStopState,
                },
                "executionObservation": {"state": self.executionState},
                "externalEffectState": self.externalEffectState,
            }
        )


class AllocationTaskReconciledCapsule(JournalModel):
    """Close continuation/held capacity monotonically from a live accepted task."""

    kind: Literal["allocation_task_reconciled"]
    intentHash: Digest
    goalId: Uuid
    allocationId: Uuid
    bindingSha256: Digest
    taskRef: ObservationTaskRef
    previousTransactionId: TransactionId
    previousRecordHash: Digest
    beforeAllocationRevision: PositiveInt
    afterAllocationRevision: PositiveInt
    beforeRecordSha256: Digest
    afterRecordSha256: Digest
    beforeReservationHeld: bool
    beforeContinuationOpen: bool
    reservationHeld: bool
    continuationOpen: bool
    minimumRequestsUsed: PositiveInt
    unitsCharged: Annotated[int, Field(ge=1, le=1)]
    taskState: AllocationTaskState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Allow only proven monotonic closure, never a refund or reopening."""
        if (
            self.afterAllocationRevision != self.beforeAllocationRevision + 1
            or self.reservationHeld != (self.beforeReservationHeld and not self.taskState.settled())
            or self.continuationOpen
            != (self.beforeContinuationOpen and self.taskState.continuation_open())
            or (self.reservationHeld, self.continuationOpen)
            == (self.beforeReservationHeld, self.beforeContinuationOpen)
        ):
            raise ValueError("journal_invalid_allocation_task_transition")
        return self

    def transition_binding(self) -> str:
        """Bind the complete first proof and source transition, excluding its receipt link."""
        return hashlib.sha256(canonical(self.model_dump(exclude={"intentHash"}))).hexdigest()

    def stable_binding(self) -> str:
        """Pin one source CAS and closure target across newer equivalent live observations."""
        return hashlib.sha256(
            canonical(self.model_dump(exclude={"intentHash", "taskState"}))
        ).hexdigest()


def allocation_task_transaction_id(
    authority: AuthorityRef, capsule: AllocationTaskReconciledCapsule
) -> str:
    """Keep task reconciliation distinct by source revision and monotonic closure target."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-allocation-task-v1",
                    authority.model_dump(),
                    capsule.allocationId,
                    capsule.beforeAllocationRevision,
                    capsule.reservationHeld,
                    capsule.continuationOpen,
                ]
            ).decode(),
        )
    )


def validate_allocation_task_parent(
    capsule: AllocationTaskReconciledCapsule,
    parent: AllocationObservedCapsule | AllocationTaskReconciledCapsule,
    limits: AllocationLimitsState | None = None,
) -> None:
    """Join unchanged task/accounting identity and the exact prior source state."""
    if isinstance(parent, AllocationObservedCapsule):
        if not isinstance(parent.acceptanceObservation, ProviderAcceptedObservation):
            raise ValueError("journal_task_parent_not_accepted")
        task = parent.acceptanceObservation.taskRef
    else:
        task = parent.taskRef
        parent.taskState.require_successor(capsule.taskState)
    revision, record_hash = parent.afterAllocationRevision, parent.afterRecordSha256
    if limits is not None:
        if (
            not isinstance(parent, AllocationObservedCapsule)
            or limits.phase != "accepted"
            or limits.allocationId != parent.allocationId
            or limits.anchorRecordHash != capsule.previousRecordHash
        ):
            raise ValueError("journal_allocation_task_parent_mismatch")
        revision, record_hash = limits.revision, limits.recordSha256
    if (
        capsule.goalId != parent.goalId
        or capsule.allocationId != parent.allocationId
        or capsule.bindingSha256 != parent.bindingSha256
        or capsule.taskRef != task
        or capsule.minimumRequestsUsed != parent.minimumRequestsUsed
        or capsule.beforeAllocationRevision != revision
        or capsule.beforeRecordSha256 != record_hash
        or capsule.beforeReservationHeld != parent.reservationHeld
        or capsule.beforeContinuationOpen != parent.continuationOpen
    ):
        raise ValueError("journal_allocation_task_parent_mismatch")


class AllocationObservationIntentRequest(JournalModel):
    """Reserve the exact first provider decision before its SQL mutation."""

    transactionId: TransactionId
    observation: AllocationObservedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an unlinked full decision proposal."""
        if self.observation.intentHash != "0" * 64:
            raise ValueError("journal_invalid_allocation_observation")
        return self


class ContentConsentCapsule(JournalModel):
    """Bind an owner consent revision without retaining private content or explanations.

    An observed denial records a local restriction after unavailable custody.
    It never claims independently prior intent and cannot grant consent.
    """

    kind: Literal["content_consent_changed"]
    intentHash: Digest
    contentId: Uuid
    contentSha256: Digest
    metadataSha256: Digest
    beforeRevision: PositiveInt
    afterRevision: PositiveInt
    beforeAllowed: bool
    allowed: bool
    captureMode: Literal["prior_intent", "observed_denial"]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject revision resets and retrospective consent grants."""
        if self.afterRevision != self.beforeRevision + 1 or (
            self.captureMode == "observed_denial" and self.allowed
        ):
            raise ValueError("journal_invalid_content_consent")
        return self

    def transition_binding(self) -> str:
        """Bind the exact owner decision and its capture ordering."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


def consent_transaction_id(authority: AuthorityRef, capsule: ContentConsentCapsule) -> str:
    """Keep one CAS identity across retries and distinguish later denial observations."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    capsule = ContentConsentCapsule.model_validate(capsule.model_dump())
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-content-consent-v1",
                    authority.model_dump(),
                    capsule.contentId,
                    capsule.beforeRevision,
                    capsule.captureMode,
                ]
            ).decode("utf-8"),
        )
    )


class ReceivedSourceRef(JournalModel):
    """Name the task's exact remote artifact without accepting a locator or URL."""

    ownerAgentId: Uuid
    artifactId: Uuid
    sha256: Digest


class ReceivedCollectionInputs(JournalModel):
    """Keep task/source identity stable across transfer attempts and policy decreases."""

    originalOwnerId: Uuid
    contentId: Uuid
    taskId: Uuid
    senderAgentId: Uuid
    sourceRef: ReceivedSourceRef
    contentSha256: Digest
    classificationSha256: Digest
    mediaTypeSha256: Digest
    originRefsSha256: Digest

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the accepted requester and exact task input digest."""
        if self.senderAgentId != self.sourceRef.ownerAgentId or (
            self.contentSha256 != self.sourceRef.sha256
        ):
            raise ValueError("journal_received_source_mismatch")
        return self

    def stable_binding(self) -> str:
        """Exclude transfer identifiers, temporary claims, and newly proposed clocks."""
        return hashlib.sha256(canonical(self)).hexdigest()


class ReceivedCollectionPlan(JournalModel):
    """Pin first local receipt bounds while actual size and final metadata remain unknown."""

    inputs: ReceivedCollectionInputs
    collectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)
    maximumBytes: SafeInt
    taskCompleteBy: str = Field(min_length=20, max_length=40)
    sourceRetentionSha256: Digest
    sourceOriginRefs: list[CollectionOriginRef] = Field(min_length=1, max_length=63)
    sourceIds: list[Uuid] = Field(max_length=63)
    localPolicyRef: CollectionPolicyRef
    localPolicyRevision: PositiveInt
    retentionPolicyRevision: PositiveInt
    taskParent: TaskInputParent | CapturedTaskInputParent

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain the first clock, original authorities, and every observed task ceiling."""
        collected, original, effective, task_end = (
            _utc_instant(value)
            for value in (
                self.collectedAt,
                self.originalDeleteBy,
                self.effectiveDeleteBy,
                self.taskCompleteBy,
            )
        )
        refs = [canonical(value) for value in self.sourceOriginRefs]
        source = self.inputs.sourceRef
        if (
            not _utc_instant(self.taskParent.inputCollectedAt) <= collected < effective
            or effective > original
            or original > task_end
            or original > _utc_instant(self.taskParent.inputDeleteBy)
            or any(original > _utc_instant(value) for value in self.taskParent.provenanceDeleteBy)
            or self.taskParent.taskId != self.inputs.taskId
            or self.sourceIds != sorted(set(self.sourceIds))
            or self.inputs.contentId in self.sourceIds
            or refs != sorted(set(refs))
            or hashlib.sha256(
                rfc8785.dumps([ref.model_dump() for ref in self.sourceOriginRefs])
            ).hexdigest()
            != self.inputs.originRefsSha256
            or not any(
                (ref.authorityAgentId, ref.artifactId, ref.sha256)
                == (source.ownerAgentId, source.artifactId, source.sha256)
                for ref in self.sourceOriginRefs
            )
        ):
            raise ValueError("journal_invalid_received_collection_plan")
        return self

    def transition_binding(self) -> str:
        """Bind the complete first receipt plan without claiming available bytes."""
        return hashlib.sha256(canonical(self)).hexdigest()


def received_collection_transaction_id(authority: AuthorityRef, content: str) -> str:
    """Prevent a source retry or transfer change from creating another first clock."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=content)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-received-collection-v1",
                    authority.model_dump(),
                    content,
                ]
            ).decode(),
        )
    )


class ReceivedCollectionIntent(JournalModel):
    """Retain the first received plan independently before reservation or any copied byte."""

    kind: Literal["received_collection_planned"] = "received_collection_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    collectionPlan: ReceivedCollectionPlan

    @property
    def inputs(self) -> ReceivedCollectionInputs:
        """Expose the common collection target without adding redundant wire fields."""
        return self.collectionPlan.inputs

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the exact first plan and its one local content identity."""
        if (
            self.scopes != ["deletion"]
            or self.entities != [EntityRef(family="registered_content", id=self.inputs.contentId)]
            or self.bindingSha256 != self.collectionPlan.transition_binding()
        ):
            raise ValueError("journal_invalid_received_collection_intent")
        return self


class ReceivedCollectionCompletionCapsule(JournalModel):
    """Observe verified available bytes and actual metadata without replacing first bounds."""

    kind: Literal["received_collection_available"]
    intentHash: Digest
    collectionPlan: ReceivedCollectionPlan
    stagingId: Uuid
    stagingIntentHash: Digest
    sizeBytes: SafeInt
    metadataSha256: Digest
    artifactBindingSha256: Digest
    manifestSha256: Digest
    availableAt: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)

    @property
    def contentId(self) -> str:
        """Name the owning local content entity without duplicating its wire value."""
        return self.collectionPlan.inputs.contentId

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject invented availability, size growth, and first-bound extension."""
        plan = self.collectionPlan
        if (
            not _utc_instant(plan.collectedAt)
            <= _utc_instant(self.availableAt)
            < (_utc_instant(self.effectiveDeleteBy))
            or _utc_instant(self.effectiveDeleteBy) > _utc_instant(plan.effectiveDeleteBy)
            or (self.sizeBytes > plan.maximumBytes)
        ):
            raise ValueError("journal_invalid_received_collection_completion")
        return self

    def transition_binding(self) -> str:
        """Join actual completion to the full independently prior receipt plan."""
        return self.collectionPlan.transition_binding()

    def available_plan(self) -> OriginalCollectionPlan:
        """Expose only committed first facts for local derivation and retention joins."""
        plan, inputs = self.collectionPlan, self.collectionPlan.inputs
        return ReceivedAvailablePlan.model_validate(
            {
                "contentId": inputs.contentId,
                "contentSha256": inputs.contentSha256,
                "classificationSha256": inputs.classificationSha256,
                "contentClass": "input",
                "collectedAt": plan.collectedAt,
                "originalDeleteBy": plan.originalDeleteBy,
                "effectiveDeleteBy": self.effectiveDeleteBy,
                "metadataSha256": self.metadataSha256,
                "policyRef": plan.localPolicyRef.model_dump(),
                "policyRevision": plan.localPolicyRevision,
                "retentionPolicyRevision": plan.retentionPolicyRevision,
                "sourceIds": plan.sourceIds,
            }
        )


class FileStagingPlan(JournalModel):
    """Pin one bounded staging attempt while preserving its original collection identity."""

    contentId: Uuid
    stagingId: Uuid
    collectionIntentHash: Digest
    contentSha256: Digest
    metadataSha256: Digest
    artifactBindingSha256: Digest
    sizeBytes: SafeInt
    collectedAt: str = Field(min_length=20, max_length=40)
    startedAt: str = Field(min_length=20, max_length=40)
    dueBy: str = Field(min_length=20, max_length=40)
    deleteBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject invented retry clocks, expired admission, and unbounded staging."""
        collected, started, due, deletion = (
            _utc_instant(value)
            for value in (self.collectedAt, self.startedAt, self.dueBy, self.deleteBy)
        )
        if not collected <= started < due <= deletion:
            raise ValueError("journal_invalid_file_staging_bound")
        return self

    def transition_binding(self) -> str:
        """Bind the exact attempt and its pre-existing first clock."""
        return hashlib.sha256(canonical(self)).hexdigest()


class ReceivedStagingPlan(FileStagingPlan):
    """Distinguish a bounded received stream whose final length is not known before copy."""

    received: Literal[True]


StagingPlan = ReceivedStagingPlan | FileStagingPlan
STAGING_PLAN = TypeAdapter(StagingPlan)


def file_staging_transaction_id(authority: AuthorityRef, staging: str) -> str:
    """Use one immutable transaction for each generated staging token."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=staging)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-file-staging-v1",
                    authority.model_dump(),
                    staging,
                ]
            ).decode("utf-8"),
        )
    )


class FileStagingIntent(JournalModel):
    """Retain staging bounds before receiving SQL or any service-owned copy."""

    kind: Literal["file_staging_planned"] = "file_staging_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    stagingPlan: StagingPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the exact typed attempt and one registered-content entity."""
        if (
            self.scopes != ["deletion"]
            or self.entities
            != [EntityRef(family="registered_content", id=self.stagingPlan.contentId)]
            or self.bindingSha256 != self.stagingPlan.transition_binding()
        ):
            raise ValueError("journal_invalid_file_staging_intent")
        return self


class FileStagingCompletionCapsule(JournalModel):
    """Observe one completed attempt without claiming physical or remote erasure."""

    kind: Literal["file_staging_finished"]
    intentHash: Digest
    stagingPlan: StagingPlan
    outcome: Literal["available", "failed", "abandoned"]
    outcomeObservedAt: str = Field(min_length=20, max_length=40)
    finishedAt: str = Field(min_length=20, max_length=40)
    effectiveDueBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)
    namespaceRemoved: bool
    releasedBytes: SafeInt

    @property
    def contentId(self) -> str:
        """Expose the exact content entity bound by the staging intent."""
        return self.stagingPlan.contentId

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject extended deadlines and false completion or namespace-removal claims."""
        plan = self.stagingPlan
        finished, due, deletion = (
            _utc_instant(value)
            for value in (self.finishedAt, self.effectiveDueBy, self.effectiveDeleteBy)
        )
        observed = _utc_instant(self.outcomeObservedAt)
        if (
            not _utc_instant(plan.startedAt) <= observed <= finished
            or due > _utc_instant(plan.dueBy)
            or deletion > _utc_instant(plan.deleteBy)
        ):
            raise ValueError("journal_invalid_file_staging_clock")
        if self.outcome == "available":
            if (
                self.namespaceRemoved
                or finished >= min(due, deletion)
                or (
                    self.releasedBytes > plan.sizeBytes
                    if isinstance(plan, ReceivedStagingPlan)
                    else self.releasedBytes != 0
                )
            ):
                raise ValueError("journal_invalid_file_staging_availability")
        elif not self.namespaceRemoved or self.releasedBytes != plan.sizeBytes:
            raise ValueError("journal_invalid_file_staging_removal")
        elif self.outcome == "abandoned" and observed < min(due, deletion):
            raise ValueError("journal_invalid_file_staging_abandonment")
        return self

    def transition_binding(self) -> str:
        """Join the prior plan; the signed terminal also binds actual observations."""
        return self.stagingPlan.transition_binding()


class OriginalRetentionFloor(JournalModel):
    """Bound one covered original-content class without arbitrary configuration JSON."""

    contentClass: Literal["input", "knowledge", "result"]
    maximumSeconds: int = Field(ge=1, le=2147483647)


class OriginalRetentionFloorCapsule(JournalModel):
    """Retain a monotonic policy floor and its exact existing-collection revision boundary."""

    kind: Literal["original_retention_floor"]
    intentHash: Digest
    operationId: Uuid
    requestBindingSha256: Digest
    beforeRetentionRevision: PositiveInt
    afterRetentionRevision: PositiveInt
    coveredThroughRetentionRevision: PositiveInt
    floors: list[OriginalRetentionFloor] = Field(max_length=3)
    family: Literal["original_collection", "original_and_file_collection"]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject revision resets, uncovered future collections and ambiguous class floors."""
        classes = [floor.contentClass for floor in self.floors]
        if (
            self.afterRetentionRevision != self.beforeRetentionRevision + 1
            or self.coveredThroughRetentionRevision != self.beforeRetentionRevision
            or classes != sorted(set(classes))
        ):
            raise ValueError("journal_invalid_retention_floor")
        return self

    def transition_binding(self) -> str:
        """Bind the exact revision-scoped floor, excluding only its intent transport link."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()


def retention_floor_transaction_id(authority: AuthorityRef, operation_id: str) -> str:
    """Keep one authority/operation identity across retries and producer/key changes."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="retention_policy", id=operation_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-original-retention-floor-v1",
                    authority.model_dump(),
                    operation_id,
                    "original_retention_floor",
                ]
            ).decode("utf-8"),
        )
    )


class RetentionFloorIntentRequest(JournalModel):
    """Reserve a closed floor before SQL without changing old generic intent wire bytes."""

    transactionId: TransactionId
    requestBindingSha256: Digest
    capsule: OriginalRetentionFloorCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the exact stable request hash and a not-yet-linked full floor."""
        if self.capsule.intentHash != "0" * 64 or (
            self.requestBindingSha256 != self.capsule.requestBindingSha256
        ):
            raise ValueError("journal_invalid_retention_floor_intent")
        return self


class CheckpointDefinitionRef(JournalModel):
    """Bound a public installed definition reference without retaining its schema."""

    name: str = Field(min_length=1, max_length=128)
    version: str = Field(min_length=1, max_length=64)
    sha256: Digest


class CheckpointArtifactRef(JournalModel):
    """Name a prior action receipt, never its response bytes or external effect."""

    ownerAgentId: Uuid
    artifactId: Uuid


class CheckpointStorage(JournalModel):
    """Observe actual logical storage charges, without asserting complete accounting."""

    controlBytes: SafeInt
    payloadBytes: SafeInt


class WorkerCheckpointPlan(JournalModel):
    """Pin validated saved state, inherited bounds and an active original job CAS."""

    providerAgentId: Uuid
    taskRef: ObservationTaskRef
    operationId: Uuid
    jobId: Uuid
    attemptId: Uuid
    resultId: Uuid
    sessionId: Uuid
    generation: PositiveInt
    supervisorId: Uuid
    coordinatorGeneration: PositiveInt
    initialLaunchRecordHash: Digest
    previousRecordHash: Digest
    beforeJobSha256: Digest
    beforeSessionSha256: Digest
    beforeTaskRevision: PositiveInt
    beforeTaskSha256: Digest
    jobCreatedAt: str = Field(min_length=20, max_length=40)
    sessionIssuedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)
    taskCompleteBy: str = Field(min_length=20, max_length=40)
    checkpointId: Uuid
    handlerRef: CheckpointDefinitionRef
    handlerSha256: Digest
    validatorRef: CheckpointDefinitionRef
    stateSha256: Digest
    stateBytes: PositiveInt
    inputSha256: Digest
    ledgerSha256: Digest
    actionReceiptRefs: list[CheckpointArtifactRef] = Field(max_length=64)
    sourceIds: list[Uuid] = Field(max_length=64)
    createdAt: str = Field(min_length=20, max_length=40)
    deleteBy: str = Field(min_length=20, max_length=40)
    inputDeleteBy: str = Field(min_length=20, max_length=40)
    policyActivationId: Uuid
    policyRevision: PositiveInt
    policySha256: Digest
    retentionPolicyRevision: PositiveInt
    inheritedLimitsSha256: Digest
    validation: Literal["validated"] = "validated"
    initialConsumed: Literal[False] = False
    controlChargeBytes: Literal[32768] = 32768

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep original authority and content ceilings separate; no retry extends either."""
        if (
            self.taskRef.agentId != self.providerAgentId
            or not _utc_instant(self.jobCreatedAt)
            <= _utc_instant(self.sessionIssuedAt)
            <= _utc_instant(self.createdAt)
            < _utc_instant(self.expiresAt)
            <= _utc_instant(self.taskCompleteBy)
            or not _utc_instant(self.createdAt)
            < _utc_instant(self.deleteBy)
            <= _utc_instant(self.inputDeleteBy)
            or (self.validatorRef.name, self.validatorRef.version)
            != ("checkpoint-envelope-v1", "1")
            or self.sourceIds != sorted(set(self.sourceIds))
            or len({(ref.ownerAgentId, ref.artifactId) for ref in self.actionReceiptRefs})
            != len(self.actionReceiptRefs)
        ):
            raise ValueError("journal_invalid_worker_checkpoint_plan")
        return self

    def transition_binding(self) -> str:
        """Bind exact source, identities and first clocks, never state bytes or schemas."""
        return hashlib.sha256(canonical(self)).hexdigest()

    def stable_binding(self) -> str:
        """Recover the first identity/time for the same unchanged state and source CAS."""
        return hashlib.sha256(
            canonical(self.model_dump(exclude={"checkpointId", "createdAt", "deleteBy"}))
        ).hexdigest()


class WorkerCheckpointCreatedCapsule(WorkerCheckpointPlan):
    """Observe atomic checkpoint state retention and its one-time storage charge."""

    kind: Literal["worker_checkpoint_created"]
    intentHash: Digest
    checkpointRecordSha256: Digest
    beforeStorage: CheckpointStorage
    afterStorage: CheckpointStorage
    stateRetained: Literal[True] = True

    @model_validator(mode="after")
    def valid_creation(self) -> Self:
        """Charge exactly the new state and immutable control/relay, with no refund."""
        if (
            self.afterStorage.controlBytes
            != self.beforeStorage.controlBytes + self.controlChargeBytes
            or self.afterStorage.payloadBytes != self.beforeStorage.payloadBytes + self.stateBytes
        ):
            raise ValueError("journal_invalid_worker_checkpoint_creation")
        return self

    def plan(self) -> WorkerCheckpointPlan:
        """Project the exact independently reserved checkpoint creation facts."""
        return WorkerCheckpointPlan.model_validate(
            self.model_dump(include=set(WorkerCheckpointPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Keep the intent join while the terminal signature seals storage observations."""
        return self.plan().transition_binding()


class WorkerCheckpointStateRemovedCapsule(JournalModel):
    """Observe mandatory local removal of saved checkpoint state after its creation.

    Binds the exact independently committed creation record. It attests only the
    source's logical SQL removal proof, never remote/physical erasure, stopping
    or permission to continue, and it never recreates the creation observation.

    ``consumptionRecordHash`` (ticket 47 K4) names the committed K1
    ``job_continued`` terminal when a continuation consumed the checkpoint
    before its state was removed. It is omitted, and so absent from the
    canonical record and binding, for an unconsumed checkpoint, which keeps
    every ticket 31 removal record unchanged. Readers require it exactly when
    a committed continuation of the checkpoint precedes the removal.
    """

    kind: Literal["worker_checkpoint_state_removed"]
    intentHash: Digest
    providerAgentId: Uuid
    checkpointId: Uuid
    jobId: Uuid
    creationRecordHash: Digest
    stateSha256: Digest
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    deleteBy: str = Field(min_length=20, max_length=40)
    removedAt: str = Field(min_length=20, max_length=40)
    payloadBytesReclaimed: PositiveInt
    consumptionRecordHash: Digest | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject removal before its bound, or a bound later than the original."""
        effective = _utc_instant(self.deleteBy)
        if not effective <= _utc_instant(self.removedAt) or effective > _utc_instant(
            self.originalDeleteBy
        ):
            raise ValueError("journal_invalid_worker_checkpoint_removal")
        return self

    def transition_binding(self) -> str:
        """Bind the exact observed proof and the original committed creation."""
        return hashlib.sha256(rfc8785.dumps(self.model_dump(exclude={"intentHash"}))).hexdigest()

    def matches_creation(self, creation: WorkerCheckpointCreatedCapsule) -> bool:
        """Join to the original creation facts: identity, state digest, bytes and bound."""
        return (
            self.providerAgentId,
            self.checkpointId,
            self.jobId,
            self.stateSha256,
            self.originalDeleteBy,
            self.payloadBytesReclaimed,
        ) == (
            creation.providerAgentId,
            creation.checkpointId,
            creation.jobId,
            creation.stateSha256,
            creation.deleteBy,
            creation.stateBytes,
        )

    def matches_saved(self, creation: SessionChangeCapsule) -> bool:
        """Join to a continued job's W2 ``checkpoint_saved`` creation (decision 40).

        The same exactness as ``matches_creation``: identity, signing agent,
        state digest, original bound and the reclaimed byte count. A W2 state
        that lacks the removal facts never joins, so its removal stays refused.
        """
        state = creation.after
        return (
            creation.plan.operation == "checkpoint_saved"
            and creation.plan.subjectId == self.checkpointId
            and isinstance(state, CheckpointState)
            and state.providerAgentId is not None
            and state.stateBytes is not None
            and (
                self.providerAgentId,
                self.checkpointId,
                self.jobId,
                self.stateSha256,
                self.originalDeleteBy,
                self.payloadBytesReclaimed,
            )
            == (
                state.providerAgentId,
                state.checkpointId,
                state.jobId,
                state.stateSha256,
                state.deleteBy,
                state.stateBytes,
            )
        )

    def matches_consumption(self, continuation: ContinuationFacts) -> bool:
        """Join to the K1 continuation that consumed this exact committed creation."""
        return (
            continuation.checkpointId,
            continuation.previousJobId,
            continuation.checkpointCreationRecordHash,
            continuation.stateSha256,
        ) == (self.checkpointId, self.jobId, self.creationRecordHash, self.stateSha256)


class WorkerCheckpointQuarantinedCapsule(JournalModel):
    """Observe the local quarantine of one captured checkpoint (ticket 61).

    The source loses the evidence that bounds the saved state, so it refuses the
    checkpoint for good. The record binds the exact committed creation, its state
    digest and its original bound. It is a denial only: it never shortens or
    lengthens a bound, removes state or proves that a worker stopped.
    """

    kind: Literal["worker_checkpoint_quarantined"]
    intentHash: Digest
    providerAgentId: Uuid
    checkpointId: Uuid
    jobId: Uuid
    creationRecordHash: Digest
    stateSha256: Digest
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    reason: Literal["source_evidence_missing"]
    quarantinedAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require explicit absolute UTC clocks."""
        _utc_instant(self.originalDeleteBy)
        _utc_instant(self.quarantinedAt)
        return self

    def transition_binding(self) -> str:
        """Bind every fact known before the SQL; the terminal seals the SQL clock.

        The intent precedes the quarantine row, so its binding cannot name that
        row's clock. An interrupted attempt therefore reuses the same intent.
        """
        return hashlib.sha256(
            rfc8785.dumps(self.model_dump(exclude={"intentHash", "quarantinedAt"}))
        ).hexdigest()

    def matches_creation(self, authority: AuthorityRef, creation: object) -> bool:
        """Join to the one ticket 31 or W2 creation, signed for this record's agent."""
        if authority != AuthorityRef(kind="agent", id=self.providerAgentId):
            return False
        facts: WorkerCheckpointCreatedCapsule | CheckpointState
        if isinstance(creation, WorkerCheckpointCreatedCapsule):
            facts = creation
        elif (
            isinstance(creation, SessionChangeCapsule)
            and creation.plan.operation == "checkpoint_saved"
            and creation.plan.subjectId == self.checkpointId
            and isinstance(creation.after, CheckpointState)
        ):
            facts = creation.after
        else:
            return False
        return (
            self.providerAgentId,
            self.checkpointId,
            self.jobId,
            self.stateSha256,
            self.originalDeleteBy,
        ) == (
            facts.providerAgentId,
            facts.checkpointId,
            facts.jobId,
            facts.stateSha256,
            facts.deleteBy,
        )


def checkpoint_creation_id(data: object) -> str | None:
    """Name the checkpoint a committed record creates, or ``None`` for any other record.

    Decision 40: a checkpoint is created either by ticket 31's
    ``worker_checkpoint_created`` (first job) or by a ticket 47 W2
    ``checkpoint_saved`` session change (continued job). Removal joins count
    both, so a checkpoint with two creations is always a conflict.
    """
    if isinstance(data, WorkerCheckpointCreatedCapsule):
        return data.checkpointId
    if isinstance(data, SessionChangeCapsule) and data.plan.operation == "checkpoint_saved":
        return data.plan.subjectId
    return None


def worker_checkpoint_removal_transaction_id(authority: AuthorityRef, checkpoint_id: str) -> str:
    """Allow exactly one state-removal observation per original checkpoint."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                ["mycelial-worker-checkpoint-removal-v1", authority.model_dump(), checkpoint_id]
            ).decode(),
        )
    )


def worker_checkpoint_quarantine_transaction_id(authority: AuthorityRef, checkpoint_id: str) -> str:
    """Allow exactly one quarantine observation per original checkpoint."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                ["mycelial-worker-checkpoint-quarantine-v1", authority.model_dump(), checkpoint_id]
            ).decode(),
        )
    )


def worker_checkpoint_transaction_id(authority: AuthorityRef, plan: WorkerCheckpointPlan) -> str:
    """Keep identical saved state in one channel generation on its first retention clock."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-worker-checkpoint-v1",
                    authority.model_dump(),
                    plan.jobId,
                    plan.generation,
                    plan.stateSha256,
                    plan.inputSha256,
                    plan.validatorRef.sha256,
                    plan.ledgerSha256,
                ]
            ).decode(),
        )
    )


def worker_checkpoint_entities(plan: WorkerCheckpointPlan) -> list[EntityRef]:
    """Bind new retained checkpoint and its storage charge to the original job."""
    return [
        EntityRef(family="storage_usage", id=plan.providerAgentId),
        EntityRef(family="worker_jobs", id=plan.jobId),
        EntityRef(family="worker_checkpoints", id=plan.checkpointId),
    ]


def validate_worker_checkpoint_parent(
    plan: WorkerCheckpointPlan,
    initial: WorkerLaunchClaimedCapsule,
    previous: WorkerSessionReplacedCapsule | None,
    initial_hash: str,
    head_hash: str,
) -> None:
    """Join the original job and the last committed active channel at intent time."""
    if (
        (
            plan.providerAgentId,
            plan.taskRef,
            plan.jobId,
            plan.attemptId,
            plan.resultId,
            plan.supervisorId,
            plan.coordinatorGeneration,
            plan.jobCreatedAt,
            plan.expiresAt,
            plan.taskCompleteBy,
            plan.handlerSha256,
        )
        != (
            initial.providerAgentId,
            initial.taskRef,
            initial.jobId,
            initial.attemptId,
            initial.resultId,
            initial.supervisorId,
            initial.coordinatorGeneration,
            initial.createdAt,
            initial.completeBy,
            initial.taskCompleteBy,
            initial.handlerSha256,
        )
        or plan.initialLaunchRecordHash != initial_hash
        or plan.previousRecordHash != head_hash
        or plan.generation != (previous.afterGeneration if previous else 1)
        or plan.sessionId != (previous.nextSessionId if previous else initial.sessionId)
        or plan.sessionIssuedAt != (previous.replacedAt if previous else initial.createdAt)
        or plan.beforeSessionSha256
        != (previous.afterSessionSha256 if previous else initial.initialSessionSha256)
    ):
        raise ValueError("journal_invalid_worker_checkpoint_parent")


class WorkerStopPlan(JournalModel):
    """Pin the supervisor's actual stopped invocation before releasing its reservation."""

    providerAgentId: Uuid
    taskRef: ObservationTaskRef
    jobId: Uuid
    attemptId: Uuid
    resultId: Uuid
    sessionId: Uuid
    generation: PositiveInt
    supervisorId: Uuid
    coordinatorGeneration: PositiveInt
    initialLaunchRecordHash: Digest
    previousRecordHash: Digest
    beforeJobSha256: Digest
    beforeSessionSha256: Digest
    beforeTaskRevision: PositiveInt
    beforeTaskSha256: Digest
    jobCreatedAt: str = Field(min_length=20, max_length=40)
    sessionIssuedAt: str = Field(min_length=20, max_length=40)
    expiresAt: str = Field(min_length=20, max_length=40)
    observedAt: str = Field(min_length=20, max_length=40)
    stopEvidenceId: Uuid
    workerInstanceId: str = Field(min_length=1, max_length=256)
    executionState: Literal["completed", "failed", "stopped", "not_started"]
    schemaState: Literal["absent", "passed", "failed", "pending"]
    outputSha256: Digest | None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Preserve original deadlines; late stopping never extends authority."""
        if (
            self.taskRef.agentId != self.providerAgentId
            or not _utc_instant(self.jobCreatedAt)
            <= _utc_instant(self.sessionIssuedAt)
            < _utc_instant(self.expiresAt)
            or _utc_instant(self.observedAt) < _utc_instant(self.sessionIssuedAt)
            or (self.outputSha256 is not None) != (self.executionState == "completed")
            or (self.executionState != "completed" and self.schemaState != "absent")
        ):
            raise ValueError("journal_invalid_worker_stop_plan")
        return self

    def transition_binding(self) -> str:
        """Bind safe stop facts and exact source CAS, never output bytes or credentials."""
        return hashlib.sha256(canonical(self)).hexdigest()


class WorkerStoppedCapsule(WorkerStopPlan):
    """Observe one atomic stop, channel revocation, task outcome and capacity release."""

    kind: Literal["worker_stopped"]
    intentHash: Digest
    stopEvidenceSha256: Digest
    stopRecordedAt: str = Field(min_length=20, max_length=40)
    afterJobSha256: Digest
    afterSessionSha256: Digest
    afterTaskRevision: PositiveInt
    afterTaskSha256: Digest
    beforeCapacity: WorkerCapacity
    afterCapacity: WorkerCapacity

    @model_validator(mode="after")
    def valid_stop(self) -> Self:
        """Release exactly one running/return reservation, with no pending refund."""
        before, after = self.beforeCapacity, self.afterCapacity
        if (
            self.afterTaskRevision <= self.beforeTaskRevision
            or _utc_instant(self.stopRecordedAt) < _utc_instant(self.observedAt)
            or after.pending != before.pending
            or after.running != before.running - 1
            or after.returnReserved != before.returnReserved - 1
        ):
            raise ValueError("journal_invalid_worker_stop")
        return self

    def plan(self) -> WorkerStopPlan:
        """Project the exact independently retained proposal."""
        return WorkerStopPlan.model_validate(
            self.model_dump(include=set(WorkerStopPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the reserved stop; terminal signatures retain actual after-state hashes."""
        return self.plan().transition_binding()


class WorkerReturnPlan(WorkerStopPlan):
    """Keep a stopped job's original accepted request and pending-place binding."""

    requesterAgentId: Uuid
    requestId: Uuid
    taskCompleteBy: str = Field(min_length=20, max_length=40)
    acceptedDecisionSha256: Digest
    beforeRequestReservationHeld: Literal[False] = False
    executionState: Literal["stopped"]
    schemaState: Literal["absent"]
    outputSha256: None

    @model_validator(mode="after")
    def valid_return_plan(self) -> Self:
        """Forbid extending the original task while describing observed stopping."""
        if _utc_instant(self.expiresAt) > _utc_instant(self.taskCompleteBy):
            raise ValueError("journal_invalid_worker_return_plan")
        return self


class WorkerReturnedCapsule(WorkerReturnPlan):
    """Transfer one genuine stopped invocation back to its reserved pending place."""

    kind: Literal["worker_returned"]
    intentHash: Digest
    stopEvidenceSha256: Digest
    stopRecordedAt: str = Field(min_length=20, max_length=40)
    afterJobSha256: Digest
    afterSessionSha256: Digest
    afterTaskRevision: PositiveInt
    afterTaskSha256: Digest
    beforeCapacity: WorkerCapacity
    afterCapacity: WorkerCapacity
    returnPending: bool

    @model_validator(mode="after")
    def valid_return(self) -> Self:
        """Retain the pending hold for open work; never repeat or refund a request."""
        before, after = self.beforeCapacity, self.afterCapacity
        if (
            self.afterTaskRevision <= self.beforeTaskRevision
            or _utc_instant(self.stopRecordedAt) < _utc_instant(self.observedAt)
            or after.pending != before.pending + int(self.returnPending)
            or after.running != before.running - 1
            or after.returnReserved != before.returnReserved - 1
        ):
            raise ValueError("journal_invalid_worker_return")
        return self

    def plan(self) -> WorkerReturnPlan:
        """Project only the independently retained stop/request facts."""
        return WorkerReturnPlan.model_validate(
            self.model_dump(include=set(WorkerReturnPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the exact return plan; the terminal signs actual source observations."""
        return self.plan().transition_binding()


class WorkerReconcileStopPlan(WorkerStopPlan):
    """Bind trusted stopping to an already lost job and its original revoked channel."""

    requesterAgentId: Uuid
    requestId: Uuid
    taskCompleteBy: str = Field(min_length=20, max_length=40)
    acceptedDecisionSha256: Digest
    beforeRequestReservationHeld: Literal[False] = False
    beforeJobState: Literal["lost"]
    beforeSessionState: Literal["revoked"]
    beforeSessionRevokedAt: str = Field(min_length=20, max_length=40)
    activeSessionSha256: Digest
    reconcilingSupervisorId: Uuid
    reconcilingCoordinatorGeneration: PositiveInt
    recoveryDecisionId: Uuid
    executionState: Literal["stopped", "not_started"]
    schemaState: Literal["absent"]
    outputSha256: None
    # Ticket 47 I4: the signed terminal hash of the published ``job_interrupted``
    # session change that revoked this channel, when one exists. Omitted (and
    # so absent from the canonical binding) for a ticket 31 interruption that
    # predates session capture, which keeps every earlier binding unchanged.
    interruptRecordHash: Digest | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def valid_reconcile_plan(self) -> Self:
        """Preserve the first revocation and original clocks without inferring stopping."""
        if _utc_instant(self.expiresAt) > _utc_instant(self.taskCompleteBy) or not _utc_instant(
            self.sessionIssuedAt
        ) <= _utc_instant(self.beforeSessionRevokedAt) <= _utc_instant(self.observedAt):
            raise ValueError("journal_invalid_worker_reconciliation_plan")
        return self

    def stable_binding(self) -> str:
        """Match unchanged source/stop facts while recovering the first observer's IDs.

        The retained observer and its clock remain historical facts. A current
        caller must separately hold its own live coordinator fence before SQL.
        """
        value = self.model_dump(
            mode="json",
            exclude={
                "observedAt",
                "stopEvidenceId",
                "recoveryDecisionId",
                "reconcilingSupervisorId",
                "reconcilingCoordinatorGeneration",
            },
        )
        return hashlib.sha256(canonical(value)).hexdigest()


class WorkerStopReconciledCapsule(WorkerReconcileStopPlan):
    """Observe original lost-job stopping, capacity transfer and conservative decision."""

    kind: Literal["worker_stop_reconciled"]
    intentHash: Digest
    stopEvidenceSha256: Digest
    stopRecordedAt: str = Field(min_length=20, max_length=40)
    afterJobSha256: Digest
    afterSessionSha256: Digest
    afterTaskRevision: PositiveInt
    afterTaskSha256: Digest
    beforeCapacity: WorkerCapacity
    afterCapacity: WorkerCapacity
    returnPending: bool
    recoveryDecisionSha256: Digest

    @model_validator(mode="after")
    def valid_reconciliation(self) -> Self:
        """Release one observed stopped hold, preserving any still-open pending place."""
        before, after = self.beforeCapacity, self.afterCapacity
        if (
            self.afterTaskRevision <= self.beforeTaskRevision
            or _utc_instant(self.stopRecordedAt) < _utc_instant(self.observedAt)
            or after.pending != before.pending + int(self.returnPending)
            or after.running != before.running - 1
            or after.returnReserved != before.returnReserved - 1
        ):
            raise ValueError("journal_invalid_worker_reconciliation")
        return self

    def plan(self) -> WorkerReconcileStopPlan:
        """Project the independently reserved original-job reconciliation facts."""
        return WorkerReconcileStopPlan.model_validate(
            self.model_dump(include=set(WorkerReconcileStopPlan.model_fields))
        )

    def transition_binding(self) -> str:
        """Join the reserved reconciliation while signing the actual after-state."""
        return self.plan().transition_binding()


WorkerStoppedCapsules = WorkerStoppedCapsule | WorkerReturnedCapsule | WorkerStopReconciledCapsule
WorkerPendingReturnPlans = WorkerReturnPlan | WorkerReconcileStopPlan


def worker_stop_transaction_id(authority: AuthorityRef, job_id: str) -> str:
    """Retain at most one final outcome for one stable job, across producer restarts."""
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(["mycelial-worker-stop-v1", authority.model_dump(), job_id]).decode(
                "utf-8"
            ),
        )
    )


def worker_stop_entities(plan: WorkerStopPlan) -> list[EntityRef]:
    """Bind release of aggregate capacity to the exact task and original job."""
    return [
        EntityRef(family="work_capacity", id=plan.providerAgentId),
        EntityRef(family="work_tasks", id=plan.taskRef.taskId),
        EntityRef(family="worker_jobs", id=plan.jobId),
    ]


def validate_worker_stop_parent(
    plan: WorkerStopPlan,
    initial: WorkerLaunchClaimedCapsule,
    previous: WorkerSessionReplacedCapsule | None,
    initial_hash: str,
    head_hash: str,
) -> None:
    """Require the original launch and the latest committed channel generation."""
    if (
        (
            plan.providerAgentId,
            plan.taskRef,
            plan.jobId,
            plan.attemptId,
            plan.resultId,
            plan.supervisorId,
            plan.coordinatorGeneration,
            plan.jobCreatedAt,
            plan.expiresAt,
        )
        != (
            initial.providerAgentId,
            initial.taskRef,
            initial.jobId,
            initial.attemptId,
            initial.resultId,
            initial.supervisorId,
            initial.coordinatorGeneration,
            initial.createdAt,
            initial.completeBy,
        )
        or (
            isinstance(plan, WorkerPendingReturnPlans)
            and plan.taskCompleteBy != initial.taskCompleteBy
        )
        or plan.initialLaunchRecordHash != initial_hash
        or plan.previousRecordHash != head_hash
        or plan.generation != (previous.afterGeneration if previous else 1)
        or plan.sessionId != (previous.nextSessionId if previous else initial.sessionId)
        or plan.sessionIssuedAt != (previous.replacedAt if previous else initial.createdAt)
        or (
            plan.activeSessionSha256
            if isinstance(plan, WorkerReconcileStopPlan)
            else plan.beforeSessionSha256
        )
        != (previous.afterSessionSha256 if previous else initial.initialSessionSha256)
    ):
        raise ValueError("journal_invalid_worker_stop_parent")


def accounting_change_entity(plan: AccountingChangePlan) -> EntityRef:
    """Select the scope entity from the typed owning operation."""
    return EntityRef(family=plan.family, id=plan.subjectId)


def accounting_change_binding(plan: AccountingChangePlan) -> str:
    """Bind the full closed plan before any accounting mutation."""
    return hashlib.sha256(canonical(plan)).hexdigest()


def accounting_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Keep exact retries within the registered authority and producer epoch."""
    value = canonical(
        {
            "authority": authority.model_dump(),
            "stream": stream,
            "epoch": epoch,
            "service": service,
            "key": key,
            "change": change,
        }
    ).decode("utf-8")
    return str(uuid5(NAMESPACE_URL, "mycelial:accounting-change:v1:" + value))


class AccountingChangeIntent(JournalModel):
    """Retain independently authenticated source accounting intent."""

    kind: Literal["accounting_change_planned"] = "accounting_change_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    plan: AccountingChangePlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Enforce exact binding and restrict the scope to its named owner."""
        if self.bindingSha256 != accounting_change_binding(self.plan) or self.entities != [
            accounting_change_entity(self.plan)
        ]:
            raise ValueError("journal_invalid_accounting_intent")
        return self


class AccountingChangeCapsule(JournalModel):
    """Retain the exact typed before and after states committed by the owner."""

    kind: Literal["accounting_changed"] = "accounting_changed"
    intentHash: Digest
    plan: AccountingChangePlan
    after: AccountingState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep source facts in the accounting family reserved by the intent."""
        self.plan.validate_completion(self.after)
        return self

    def transition_binding(self) -> str:
        """Return the binding shared with the retained intent."""
        return accounting_change_binding(self.plan)


def child_change_entities(plan: ChildChangePlan) -> list[EntityRef]:
    """Name the owning child row and, for an approved claim only, its approval."""
    entities = [EntityRef(family=plan.family, id=plan.subjectId)]
    if plan.approvalId is not None:
        entities.append(EntityRef(family="approvals", id=plan.approvalId))
    return entities


def child_change_binding(plan: ChildChangePlan) -> str:
    """Bind the full closed child plan before any owning mutation."""
    return hashlib.sha256(canonical(plan)).hexdigest()


def child_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Keep exact child retries within the registered authority and producer epoch."""
    value = canonical(
        {
            "authority": authority.model_dump(),
            "stream": stream,
            "epoch": epoch,
            "service": service,
            "key": key,
            "change": change,
        }
    ).decode("utf-8")
    return str(uuid5(NAMESPACE_URL, "mycelial:child-change:v1:" + value))


class ChildChangeIntent(JournalModel):
    """Retain independently authenticated child-task intent before owning SQL.

    Child records are producer evidence only. They never grant coverage of the
    ``child`` scope and restored work remains quarantined (tickets 49 and 50).
    """

    kind: Literal["child_change_planned"] = "child_change_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["action", "child"]] = Field(min_length=1, max_length=2)
    entities: list[EntityRef] = Field(min_length=1, max_length=2)
    plan: ChildChangePlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Enforce exact binding and restrict scopes and entities to the named owner."""
        if (
            self.bindingSha256 != child_change_binding(self.plan)
            or self.entities != child_change_entities(self.plan)
            or self.scopes != self.plan.scopes
        ):
            raise ValueError("journal_invalid_child_intent")
        return self


class ChildChangeCapsule(JournalModel):
    """Retain the exact typed before and after child states committed by the owner."""

    kind: Literal["child_changed"] = "child_changed"
    intentHash: Digest
    plan: ChildChangePlan
    after: ChildState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the result in the closed state family reserved by the intent."""
        self.plan.validate_completion(self.after)
        if len(canonical(self)) > CHILD_CAPSULE_BYTES:
            raise ValueError("journal_child_capsule_too_large")
        return self

    def transition_binding(self) -> str:
        """Return the binding shared with the retained intent."""
        return child_change_binding(self.plan)


def session_change_entities(plan: SessionChangePlan) -> list[EntityRef]:
    """Name only the owning job, checkpoint or decision-job row."""
    return [EntityRef(family=plan.family, id=plan.subjectId)]


def session_change_binding(plan: SessionChangePlan) -> str:
    """Bind the full closed session plan, including its job root, before owning SQL."""
    return hashlib.sha256(canonical(plan)).hexdigest()


def session_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Keep exact session retries within the registered authority and producer epoch."""
    value = canonical(
        {
            "authority": authority.model_dump(),
            "stream": stream,
            "epoch": epoch,
            "service": service,
            "key": key,
            "change": change,
        }
    ).decode("utf-8")
    return str(uuid5(NAMESPACE_URL, "mycelial:session-change:v1:" + value))


class SessionChangeIntent(JournalModel):
    """Retain independently authenticated session intent before owning SQL (ticket 47).

    Session records are producer evidence only. They never grant coverage of
    the ``session`` scope; restored work stays quarantined (tickets 49 and 50).
    """

    kind: Literal["session_change_planned"] = "session_change_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[SessionScope] = Field(min_length=1, max_length=3)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    plan: SessionChangePlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Enforce exact binding and restrict scopes and entities to the named owner."""
        if (
            self.bindingSha256 != session_change_binding(self.plan)
            or self.entities != session_change_entities(self.plan)
            or self.scopes != self.plan.scopes
        ):
            raise ValueError("journal_invalid_session_intent")
        return self


class SessionChangeCapsule(JournalModel):
    """Retain the exact typed before and after session states committed by the owner."""

    kind: Literal["session_changed"] = "session_changed"
    intentHash: Digest
    plan: SessionChangePlan
    after: SessionState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the result in the closed state family reserved by the intent."""
        self.plan.validate_completion(self.after)
        if len(canonical(self)) > SESSION_CAPSULE_BYTES:
            raise ValueError("journal_session_capsule_too_large")
        return self

    def transition_binding(self) -> str:
        """Return the binding shared with the retained intent."""
        return session_change_binding(self.plan)


def delivery_change_entities(plan: DeliveryChangePlan) -> list[EntityRef]:
    """Name only the owning inbox receipt or outbox intent (its v4 journal subject)."""
    return [EntityRef(family=plan.family, id=plan.subjectId)]


def delivery_change_binding(plan: DeliveryChangePlan) -> str:
    """Bind the full closed delivery plan, including its parent link, before owning SQL."""
    return hashlib.sha256(canonical(plan)).hexdigest()


def delivery_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Keep exact delivery retries within the registered authority and producer epoch."""
    value = canonical(
        {
            "authority": authority.model_dump(),
            "stream": stream,
            "epoch": epoch,
            "service": service,
            "key": key,
            "change": change,
        }
    ).decode("utf-8")
    return str(uuid5(NAMESPACE_URL, "mycelial:delivery-change:v1:" + value))


class DeliveryChangeIntent(JournalModel):
    """Retain independently authenticated delivery intent before owning SQL (ticket 48).

    Delivery records are producer evidence only. They never grant coverage of
    the ``delivery`` scope; restored work stays quarantined (tickets 49 and 50).
    The restore projection keeps their receipts and holds, and it sends and
    processes nothing.
    """

    kind: Literal["delivery_change_planned"] = "delivery_change_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[DeliveryScope] = Field(min_length=1, max_length=2)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    plan: DeliveryChangePlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Enforce exact binding and restrict scopes and entities to the named row."""
        if (
            self.bindingSha256 != delivery_change_binding(self.plan)
            or self.entities != delivery_change_entities(self.plan)
            or self.scopes != self.plan.scopes
        ):
            raise ValueError("journal_invalid_delivery_intent")
        return self


class DeliveryChangeCapsule(JournalModel):
    """Retain the exact typed before and after delivery states committed by the owner."""

    kind: Literal["delivery_changed"] = "delivery_changed"
    intentHash: Digest
    plan: DeliveryChangePlan
    after: DeliveryState

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the result in the closed state family reserved by the intent."""
        self.plan.validate_completion(self.after)
        if len(canonical(self)) > DELIVERY_CAPSULE_BYTES:
            raise ValueError("journal_delivery_capsule_too_large")
        return self

    def transition_binding(self) -> str:
        """Return the binding shared with the retained intent."""
        return delivery_change_binding(self.plan)


ActionChangePlan = Annotated[
    ApprovalChangePlan
    | BrokerActionChangePlan
    | DisclosureActionChangePlan
    | RequesterActionChangePlan
    | ConfigurationApprovalClaimPlan,
    Field(discriminator="family"),
]


def action_change_binding(plan: ActionChangePlan) -> str:
    """Bind the original action facts before the owning SQL transition."""
    return hashlib.sha256(canonical(plan)).hexdigest()


def action_change_entity(plan: ActionChangePlan) -> EntityRef:
    """Select the entity from its closed action family."""
    return EntityRef(family=plan.family, id=plan.subjectId)


def action_change_transaction_id(
    authority: AuthorityRef, stream: str, epoch: int, service: str, key: str, change: str
) -> str:
    """Use one custody transaction for an action change in this producer epoch."""
    facts = canonical(
        {
            "authority": authority.model_dump(),
            "stream": stream,
            "epoch": epoch,
            "service": service,
            "key": key,
            "change": change,
        }
    )
    return str(uuid5(NAMESPACE_URL, "mycelial:action-change:v1:" + facts.decode("utf-8")))


class ActionChangeIntent(JournalModel):
    """Retain typed action evidence independently before source SQL."""

    kind: Literal["action_change_planned"] = "action_change_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["action"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    plan: ActionChangePlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the original plan to the exact authorizing entity."""
        if self.entities != [action_change_entity(self.plan)] or (
            self.bindingSha256 != action_change_binding(self.plan)
        ):
            raise ValueError("journal_invalid_action_change_intent")
        return self


class ActionChangeCapsule(JournalModel):
    """Commit exactly one owning result and its optional atomic approval use."""

    kind: Literal["action_changed"] = "action_changed"
    intentHash: Digest
    plan: ActionChangePlan
    afterSha256: Digest
    approval: ApprovalConsumption | None = None
    quotaChangeId: TransactionId | None = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Match the observed approval consumption to its original grant."""
        before = self.plan.approval
        after = self.approval
        if (before is None) != (after is None) or (
            before is not None
            and after is not None
            and before.model_dump() != after.model_dump(exclude={"consumedAt", "afterRecordSha256"})
        ):
            raise ValueError("journal_invalid_action_change_approval")
        return self

    def transition_binding(self) -> str:
        """Keep the binding of the independently retained intent."""
        return action_change_binding(self.plan)


TransitionCapsule = (
    FenceCapsule
    | IdentityRevokedCapsule
    | MembershipChangedCapsule
    | MembershipObservedCapsule
    | PolicyActivationChangedCapsule
    | ActionClaimedCapsule
    | ApprovedActionClaimedCapsule
    | ActionObservedCapsule
    | DeletionObligationCapsule
    | DeletionRemovalCapsule
    | ContentConsentCapsule
    | FileStagingCompletionCapsule
    | ReceivedCollectionCompletionCapsule
    | FirstRetentionBoundCapsule
    | RecordLocalRemovedCapsule
    | RecoverableAllocationIssuedCapsule
    | AllocationIssuedCapsule
    | AllocationClaimClosedCapsule
    | RecoverableAllocationClaimedCapsule
    | AllocationClaimedCapsule
    | AllocationObservedCapsule
    | AllocationTaskReconciledCapsule
    | WorkerSessionReplacedCapsule
    | WorkerCheckpointCreatedCapsule
    | WorkerCheckpointStateRemovedCapsule
    | WorkerCheckpointQuarantinedCapsule
    | WorkerStoppedCapsule
    | WorkerReturnedCapsule
    | WorkerStopReconciledCapsule
    | WorkerLaunchClaimedCapsule
    | TaskAcceptedCapsule
    | ApprovedTaskAcceptedCapsule
    | OriginalRetentionFloorCapsule
    | AccountingChangeCapsule
    | ChildChangeCapsule
    | SessionChangeCapsule
    | DeliveryChangeCapsule
    | ActionChangeCapsule
)
CAPSULE_SCOPES = {
    "accounting_changed": ("accounting", "storage_usage"),
    # The family is the plan's own; ticket 45's action capsule owns approval use.
    "child_changed": ("child", "work_attempts"),
    # The family and scope set are the plan's own (ticket 47).
    "session_changed": ("session", "worker_jobs"),
    # The family and scope set are the plan's own (ticket 48).
    "delivery_changed": ("delivery", "inbox"),
    "first_retention_bound": ("deletion", "retention_records"),
    "record_local_removed": ("deletion", "retention_records"),
    "worker_checkpoint_created": ("session", "worker_checkpoints"),
    "worker_checkpoint_state_removed": ("deletion", "worker_checkpoints"),
    "worker_checkpoint_quarantined": ("deletion", "worker_checkpoints"),
    "worker_stop_reconciled": ("session", "worker_jobs"),
    "worker_returned": ("session", "worker_jobs"),
    "worker_stopped": ("session", "worker_jobs"),
    "worker_session_replaced": ("session", "worker_jobs"),
    "worker_launch_claimed": ("session", "worker_jobs"),
    "task_accepted": ("child", "work_tasks"),
    "approved_task_accepted": ("child", "work_tasks"),
    "coordinator_fenced": ("fencing", "coordinator"),
    "identity_revoked": ("revocation", "identity_revocations"),
    "membership_changed": ("revocation", "memberships"),
    "membership_observed": ("revocation", "membership_observations"),
    "policy_activation_changed": ("revocation", "policy_activations"),
    "action_claimed": ("action", "broker_actions"),
    "approved_action_claimed": ("action", "broker_actions"),
    "action_observed": ("action", "broker_actions"),
    "action_changed": ("action", "broker_actions"),
    "content_expiry_obligated": ("deletion", "registered_content"),
    "content_local_removed": ("deletion", "registered_content"),
    "content_consent_changed": ("deletion", "registered_content"),
    "file_staging_finished": ("deletion", "registered_content"),
    "received_collection_available": ("deletion", "registered_content"),
    "allocation_issued": ("accounting", "request_allocations"),
    "allocation_claim_closed": ("accounting", "request_allocations"),
    "allocation_claimed": ("accounting", "request_allocations"),
    "allocation_observed": ("accounting", "request_allocations"),
    "allocation_task_reconciled": ("accounting", "request_allocations"),
    "file_collection_available": ("deletion", "registered_content"),
    "original_retention_floor": ("deletion", "retention_policy"),
}


class CollectionPolicyRef(JournalModel):
    """Retain a bounded policy identity without retaining its executable body."""

    name: str = Field(min_length=1, max_length=256)
    version: str = Field(min_length=1, max_length=256)
    sha256: Digest


class OriginalCollectionInputs(JournalModel):
    """Pin retry-stable owner input independently of a newly proposed clock."""

    originalOwnerId: Uuid
    contentId: Uuid
    contentSha256: Digest
    classificationSha256: Digest
    contentClass: Literal["input", "result", "knowledge"]
    allowMinimalControl: bool
    requiredDeleteBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an explicit absolute UTC deadline."""
        _utc_instant(self.requiredDeleteBy)
        return self

    def stable_binding(self) -> str:
        """Hash stable inputs; classificationSha256 covers raw UTF-8 label bytes."""
        return hashlib.sha256(canonical(self)).hexdigest()


class OriginalCollectionPlan(JournalModel):
    """Pin the first original collection clock and metadata without retaining content."""

    contentId: Uuid
    contentSha256: Digest
    classificationSha256: Digest
    contentClass: Literal["input", "result", "knowledge"]
    collectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)
    metadataSha256: Digest
    policyRef: CollectionPolicyRef
    policyRevision: PositiveInt
    retentionPolicyRevision: PositiveInt
    sourceIds: list[Uuid] = Field(max_length=0)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject derived lineage or a proposed nonpositive/extended first lifetime."""
        if (
            not _utc_instant(self.collectedAt)
            < _utc_instant(self.effectiveDeleteBy)
            <= (_utc_instant(self.originalDeleteBy))
        ):
            raise ValueError("journal_invalid_collection_clock")
        return self

    def obligation(self, intent_hash: str = "0" * 64) -> DeletionObligationCapsule:
        """Build the exact full transition whose receipt binds the pinned plan."""
        return DeletionObligationCapsule(
            kind="content_expiry_obligated",
            intentHash=intent_hash,
            contentId=self.contentId,
            contentSha256=self.contentSha256,
            metadataSha256=self.metadataSha256,
            contentClass=self.contentClass,
            collectedAt=self.collectedAt,
            originalDeleteBy=self.originalDeleteBy,
            effectiveDeleteBy=self.effectiveDeleteBy,
            sourceIds=self.sourceIds,
        )


def collection_transaction_id(authority: AuthorityRef, content_id: str) -> str:
    """Derive one authority/content/phase identity, never a new identity for a retry."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=content_id)
    binding = rfc8785.dumps(
        [
            "mycelial-original-collection-v1",
            authority.model_dump(),
            content_id,
            "original_collection",
        ]
    )
    return str(uuid5(NAMESPACE_URL, binding.decode("utf-8")))


def collection_capsule(
    inputs: OriginalCollectionInputs, plan: OriginalCollectionPlan, intent_hash: str = "0" * 64
) -> DeletionObligationCapsule:
    """Validate stable identity before building the full pinned transition."""
    if any(
        getattr(inputs, key) != getattr(plan, key)
        for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
    ) or _utc_instant(plan.originalDeleteBy) > _utc_instant(inputs.requiredDeleteBy):
        raise ValueError("journal_collection_inputs_mismatch")
    return plan.obligation(intent_hash)


class ReceivedAvailablePlan(OriginalCollectionPlan):
    """Expose verified receipt facts while keeping task-observed local ancestry explicit."""

    sourceIds: list[Uuid] = Field(max_length=63)


class FileCollectionInputs(OriginalCollectionInputs):
    """Pin original file inputs without retaining media, context or content values."""

    sizeBytes: SafeInt
    mediaTypeSha256: Digest
    contextSha256: Digest


class FileCollectionPlan(OriginalCollectionPlan):
    """Pin staging metadata before SQL reservation or any service-owned file copy."""

    sizeBytes: SafeInt
    mediaTypeSha256: Digest
    contextSha256: Digest
    manifestSha256: Digest
    artifactBindingSha256: Digest


def file_collection_transaction_id(authority: AuthorityRef, content_id: str) -> str:
    """Keep one file collection identity independent of retry clocks and storage tokens."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=content_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-file-collection-v1",
                    authority.model_dump(),
                    content_id,
                    "file_collection",
                ]
            ).decode("utf-8"),
        )
    )


def file_collection_binding(inputs: FileCollectionInputs, plan: FileCollectionPlan) -> str:
    """Bind every first-plan field and stable caller input, not a premature completion."""
    collection_capsule(inputs, plan)
    if (
        any(
            getattr(inputs, key) != getattr(plan, key)
            for key in ("sizeBytes", "mediaTypeSha256", "contextSha256")
        )
        or plan.sourceIds
    ):
        raise ValueError("journal_file_inputs_mismatch")
    return hashlib.sha256(
        canonical({"inputs": inputs.model_dump(), "collectionPlan": plan.model_dump()})
    ).hexdigest()


class FileCollectionPlanRequest(JournalModel):
    """Propose staging once while excluding generated clocks from retry identity."""

    transactionId: TransactionId
    inputs: FileCollectionInputs
    proposal: FileCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require all immutable facts and retention bounds to match the proposed plan."""
        file_collection_binding(self.inputs, self.proposal)
        return self


class FileCollectionPlanIntent(JournalModel):
    """Retain the complete first file plan before staging or byte-copy side effects."""

    kind: Literal["file_collection_planned"] = "file_collection_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    inputs: FileCollectionInputs
    collectionPlan: FileCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind stable inputs and the entire first copy plan under its exact target."""
        if (
            self.bindingSha256 != file_collection_binding(self.inputs, self.collectionPlan)
            or self.requestBindingSha256 != self.inputs.stable_binding()
            or self.entities != [EntityRef(family="registered_content", id=self.inputs.contentId)]
        ):
            raise ValueError("journal_invalid_file_plan")
        return self


class FileCollectionCompletionCapsule(JournalModel):
    """Attest verified fsync/publish and committed availability, never just staging.

    The registered source signs the full completion facts. Its explicit plan
    binding joins this later result to the earlier complete copy plan; it is not
    a claim that a future available manifest was already known at reservation.
    """

    kind: Literal["file_collection_available"]
    intentHash: Digest
    planBindingSha256: Digest
    contentId: Uuid
    contentSha256: Digest
    sizeBytes: SafeInt
    metadataSha256: Digest
    artifactBindingSha256: Digest
    manifestSha256: Digest
    availableAt: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require an explicit UTC completion clock."""
        _utc_instant(self.availableAt)
        return self

    def transition_binding(self) -> str:
        """Link to the full first plan; record signatures bind these completion facts."""
        return self.planBindingSha256


def validate_file_completion(
    inputs: FileCollectionInputs,
    plan: FileCollectionPlan,
    completion: FileCollectionCompletionCapsule,
    intent_hash: str,
) -> None:
    """Join actual availability evidence to every immutable planned file identity."""
    if (
        completion.intentHash != intent_hash
        or completion.planBindingSha256 != file_collection_binding(inputs, plan)
        or any(
            getattr(completion, key) != getattr(plan, key)
            for key in (
                "contentId",
                "contentSha256",
                "sizeBytes",
                "metadataSha256",
                "artifactBindingSha256",
            )
        )
        or not _utc_instant(plan.collectedAt)
        <= _utc_instant(completion.availableAt)
        < _utc_instant(plan.effectiveDeleteBy)
    ):
        raise ValueError("journal_file_completion_mismatch")


class DerivedCollectionInputs(OriginalCollectionInputs):
    """Bind ordered unique parent identities without retaining their content."""

    sourceIds: list[Uuid] = Field(min_length=1, max_length=63)

    @model_validator(mode="after")
    def valid_sources(self) -> Self:
        """Preserve source order and reject duplicate or self ancestry."""
        if len(set(self.sourceIds)) != len(self.sourceIds) or self.contentId in self.sourceIds:
            raise ValueError("journal_invalid_derived_sources")
        return self


class DerivedSourceBinding(JournalModel):
    """Pin parent identity, first clocks and a monotonic current retention ceiling."""

    contentId: Uuid
    contentSha256: Digest
    metadataSha256: Digest
    collectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    effectiveDeleteBy: str = Field(min_length=20, max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject extended first bounds while allowing known expired current metadata."""
        if not _utc_instant(self.collectedAt) < _utc_instant(self.originalDeleteBy) or (
            _utc_instant(self.effectiveDeleteBy) > _utc_instant(self.originalDeleteBy)
        ):
            raise ValueError("journal_invalid_derived_parent")
        return self


class DerivedCollectionPlan(OriginalCollectionPlan):
    """Retain first derived metadata and exact bounded ancestry outside source storage."""

    sourceIds: list[Uuid] = Field(min_length=1, max_length=63)
    sourceBindings: list[DerivedSourceBinding] = Field(min_length=1, max_length=63)

    @model_validator(mode="after")
    def valid_sources(self) -> Self:
        """Bound the child lifetime by every parent's first and current lifetime."""
        identifiers = [value.contentId for value in self.sourceBindings]
        if self.sourceIds != sorted(set(identifiers)) or len(identifiers) != len(set(identifiers)):
            raise ValueError("journal_invalid_derived_sources")
        if self.contentId in identifiers or any(
            _utc_instant(self.collectedAt) < _utc_instant(parent.collectedAt)
            or _utc_instant(self.originalDeleteBy) > _utc_instant(parent.effectiveDeleteBy)
            for parent in self.sourceBindings
        ):
            raise ValueError("journal_invalid_derived_bound")
        return self


class CollectionOriginRef(JournalModel):
    """Retain a closed origin identity and digest without treating it as permission."""

    authorityAgentId: Uuid
    artifactId: Uuid
    sha256: Digest
    originalOwnerId: Uuid


class TransitiveDerivedCollectionPlan(DerivedCollectionPlan):
    """Separate direct sources from complete local ancestry and inherited origin references."""

    directSourceIds: list[Uuid] = Field(min_length=1, max_length=63)
    originRefs: list[CollectionOriginRef] = Field(min_length=1, max_length=63)

    @model_validator(mode="after")
    def valid_transitive(self) -> Self:
        """Reject ambiguous direct sources and duplicate or unbounded inherited origins."""
        refs = [canonical(value) for value in self.originRefs]
        if (
            len(set(self.directSourceIds)) != len(self.directSourceIds)
            or not set(self.directSourceIds) <= set(self.sourceIds)
            or refs != sorted(set(refs))
        ):
            raise ValueError("journal_invalid_transitive_sources")
        return self


DerivedPlan = TransitiveDerivedCollectionPlan | DerivedCollectionPlan
DERIVED_PLAN = TypeAdapter(DerivedPlan)


def derived_collection_transaction_id(authority: AuthorityRef, content_id: str) -> str:
    """Pin the target and derived phase without a new identity after source rollback."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=content_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-derived-collection-v1",
                    authority.model_dump(),
                    content_id,
                    "derived_collection",
                ]
            ).decode("utf-8"),
        )
    )


def derived_collection_capsule(
    inputs: DerivedCollectionInputs, plan: DerivedPlan, intent_hash: str = "0" * 64
) -> DeletionObligationCapsule:
    """Join exact stable child facts with its pinned ordered-parent first plan."""
    if (
        any(
            getattr(inputs, key) != getattr(plan, key)
            for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
        )
        or _utc_instant(plan.originalDeleteBy) > _utc_instant(inputs.requiredDeleteBy)
        or (
            (
                plan.directSourceIds
                if isinstance(plan, TransitiveDerivedCollectionPlan)
                else [source.contentId for source in plan.sourceBindings]
            )
            != inputs.sourceIds
        )
    ):
        raise ValueError("journal_derived_inputs_mismatch")
    return plan.obligation(intent_hash)


def validate_derived_parent(
    binding: DerivedSourceBinding,
    parent: OriginalCollectionPlan,
    floors: tuple[OriginalRetentionFloorCapsule, ...] = (),
) -> None:
    """Authenticate parent first facts and every captured monotonic original floor."""
    if any(
        getattr(binding, key) != getattr(parent, key)
        for key in (
            "contentId",
            "contentSha256",
            "metadataSha256",
            "collectedAt",
            "originalDeleteBy",
        )
    ):
        raise ValueError("journal_derived_parent_mismatch")
    collected = _utc_instant(parent.collectedAt)
    deadline = _utc_instant(parent.effectiveDeleteBy)
    # Historical inline-only floors retain their original wire meaning.
    applicable_floors = tuple(
        floor
        for floor in floors
        if not isinstance(parent, (DerivedCollectionPlan, TaskDerivationPlan))
        and (
            not isinstance(parent, FileCollectionPlan)
            or floor.family == "original_and_file_collection"
        )
    )
    for capsule in applicable_floors:
        if parent.retentionPolicyRevision <= capsule.coveredThroughRetentionRevision:
            for floor in capsule.floors:
                if floor.contentClass == parent.contentClass and (
                    floor.maximumSeconds < (deadline - collected).total_seconds()
                ):
                    deadline = collected + timedelta(seconds=floor.maximumSeconds)
    if _utc_instant(binding.effectiveDeleteBy) > deadline:
        raise ValueError("journal_derived_parent_extended")


class CollectionPlanRequest(JournalModel):
    """Propose a first plan without making its clock part of retry identity."""

    transactionId: TransactionId
    inputs: OriginalCollectionInputs
    proposal: OriginalCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require stable content identity; temporal admission belongs after first-plan lookup."""
        if any(
            getattr(self.inputs, key) != getattr(self.proposal, key)
            for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
        ):
            raise ValueError("journal_collection_inputs_mismatch")
        return self


class CollectionPlanIntent(JournalModel):
    """Retain the first plan inside its signed durable intent, never a sidecar."""

    kind: Literal["original_collection_planned"] = "original_collection_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    inputs: OriginalCollectionInputs
    collectionPlan: OriginalCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind stable input and full first-plan hashes without modifying generic intents."""
        capsule = collection_capsule(self.inputs, self.collectionPlan)
        if self.entities != [EntityRef(family="registered_content", id=self.inputs.contentId)] or (
            self.requestBindingSha256 != self.inputs.stable_binding()
            or self.bindingSha256 != capsule.transition_binding()
        ):
            raise ValueError("journal_invalid_collection_plan")
        return self


class DerivedCollectionPlanRequest(JournalModel):
    """Propose a first plan without making its clock part of retry identity."""

    transactionId: TransactionId
    inputs: DerivedCollectionInputs
    proposal: DerivedPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require stable content identity; temporal admission belongs after first-plan lookup."""
        if any(
            getattr(self.inputs, key) != getattr(self.proposal, key)
            for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
        ):
            raise ValueError("journal_collection_inputs_mismatch")
        derived_collection_capsule(self.inputs, self.proposal)
        return self


class DerivedCollectionPlanIntent(JournalModel):
    """Retain the first plan inside its signed durable intent, never a sidecar."""

    kind: Literal["derived_collection_planned"] = "derived_collection_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    inputs: DerivedCollectionInputs
    collectionPlan: DerivedPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind stable input and full first-plan hashes without modifying generic intents."""
        capsule = derived_collection_capsule(self.inputs, self.collectionPlan)
        if self.entities != [EntityRef(family="registered_content", id=self.inputs.contentId)] or (
            self.requestBindingSha256 != self.inputs.stable_binding()
            or self.bindingSha256 != capsule.transition_binding()
        ):
            raise ValueError("journal_invalid_collection_plan")
        return self


class TaskInputFacts(JournalModel):
    """Pin accepted-task input clocks and a private-provenance digest."""

    taskId: Uuid
    inputCollectedAt: str = Field(min_length=20, max_length=40)
    inputDeleteBy: str = Field(min_length=20, max_length=40)
    provenanceSha256: Digest
    provenanceDeleteBy: list[Annotated[str, Field(min_length=20, max_length=40)]] = Field(
        min_length=1, max_length=2
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require explicit UTC clocks and a positive observed input lifetime."""
        for value in self.provenanceDeleteBy:
            _utc_instant(value)
        if not _utc_instant(self.inputCollectedAt) < _utc_instant(self.inputDeleteBy):
            raise ValueError("journal_invalid_task_parent")
        return self


class TaskInputParent(TaskInputFacts):
    """Keep historical observed parents explicitly uncaptured, including omitted false flags."""

    parentCaptured: Literal[False] = False


class CapturedTaskInputParent(TaskInputFacts):
    """Join the actual input part to exact independently committed first-bound records."""

    parentCaptured: Literal[True]
    firstBoundRef: RetentionRecordRef
    firstIntentHash: Digest
    firstCommitHash: Digest

    @model_validator(mode="before")
    @classmethod
    def explicit_capture(cls, value: Any) -> Any:
        """Require explicit boolean true; missing flags and integers grant no capture."""
        if not isinstance(value, dict) or value.get("parentCaptured") is not True:
            raise ValueError("journal_invalid_task_parent")
        return value

    @model_validator(mode="after")
    def valid_capture(self) -> Self:
        """Require a fixed task-input key; missing true flags cannot upgrade historical parents."""
        if self.firstBoundRef.recordKind != "task_input" or (
            self.firstBoundRef.recordKeySha256
            != hashlib.sha256(rfc8785.dumps(f"{self.taskId}/input")).hexdigest()
        ):
            raise ValueError("journal_invalid_task_parent")
        return self


class TaskDerivationInputs(OriginalCollectionInputs):
    """Bind the task and ordered unique explicit parents without retaining content."""

    taskId: Uuid
    sourceIds: list[Uuid] = Field(max_length=63)

    @model_validator(mode="after")
    def valid_sources(self) -> Self:
        """Preserve explicit source order and reject duplicate or self ancestry."""
        if len(set(self.sourceIds)) != len(self.sourceIds) or self.contentId in self.sourceIds:
            raise ValueError("journal_invalid_task_derivation_sources")
        return self


class TaskDerivationPlan(OriginalCollectionPlan):
    """Retain first task-derived metadata, captured explicit parents and the observed task."""

    sourceIds: list[Uuid] = Field(max_length=63)
    sourceBindings: list[DerivedSourceBinding] = Field(max_length=63)
    taskParent: TaskInputParent | CapturedTaskInputParent

    @model_validator(mode="after")
    def valid_task_derivation(self) -> Self:
        """Bound the child lifetime by every explicit parent and every observed task bound."""
        identifiers = [value.contentId for value in self.sourceBindings]
        if self.sourceIds != sorted(set(identifiers)) or len(identifiers) != len(set(identifiers)):
            raise ValueError("journal_invalid_task_derivation_sources")
        collected = _utc_instant(self.collectedAt)
        original = _utc_instant(self.originalDeleteBy)
        task = self.taskParent
        if (
            self.contentId in identifiers
            or any(
                collected < _utc_instant(parent.collectedAt)
                or original > _utc_instant(parent.effectiveDeleteBy)
                for parent in self.sourceBindings
            )
            or collected < _utc_instant(task.inputCollectedAt)
            or original > _utc_instant(task.inputDeleteBy)
            or any(original > _utc_instant(value) for value in task.provenanceDeleteBy)
        ):
            raise ValueError("journal_invalid_task_derivation_bound")
        return self


def task_derivation_transaction_id(authority: AuthorityRef, content_id: str) -> str:
    """Pin the target and task-derivation phase without a new identity after source rollback."""
    authority = AuthorityRef.model_validate(authority.model_dump())
    EntityRef(family="registered_content", id=content_id)
    return str(
        uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-task-derivation-v1",
                    authority.model_dump(),
                    content_id,
                    "task_derivation",
                ]
            ).decode("utf-8"),
        )
    )


def task_derivation_capsule(
    inputs: TaskDerivationInputs, plan: TaskDerivationPlan, intent_hash: str = "0" * 64
) -> DeletionObligationCapsule:
    """Join exact stable child facts with its pinned task and ordered explicit parents."""
    if (
        any(
            getattr(inputs, key) != getattr(plan, key)
            for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
        )
        or _utc_instant(plan.originalDeleteBy) > _utc_instant(inputs.requiredDeleteBy)
        or [source.contentId for source in plan.sourceBindings] != inputs.sourceIds
        or plan.taskParent.taskId != inputs.taskId
    ):
        raise ValueError("journal_task_derivation_inputs_mismatch")
    return plan.obligation(intent_hash)


class TaskDerivationPlanIntent(JournalModel):
    """Retain the first task-derivation plan inside its signed durable intent."""

    kind: Literal["task_derivation_planned"] = "task_derivation_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    inputs: TaskDerivationInputs
    collectionPlan: TaskDerivationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind stable input and full first-plan hashes without modifying generic intents."""
        capsule = task_derivation_capsule(self.inputs, self.collectionPlan)
        if self.entities != [EntityRef(family="registered_content", id=self.inputs.contentId)] or (
            self.requestBindingSha256 != self.inputs.stable_binding()
            or self.bindingSha256 != capsule.transition_binding()
        ):
            raise ValueError("journal_invalid_collection_plan")
        return self


class AllocationPlanRequest(JournalModel):
    """Propose an issuance without making a fresh UUID/time a new retry identity."""

    transactionId: TransactionId
    inputs: AllocationIssueInputs
    proposal: AllocationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Keep the proposed acceptance deadline bound to the exact request."""
        allocation_capsule(self.inputs, self.proposal)
        return self


class AllocationPlanIntent(JournalModel):
    """Pin the first allocation inside independently durable signed custody."""

    kind: Literal["allocation_planned"] = "allocation_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=2, max_length=2)
    inputs: AllocationIssueInputs
    allocationPlan: AllocationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind both entities and both stable/full hashes without generic input maps."""
        capsule = allocation_capsule(self.inputs, self.allocationPlan)
        if (
            self.entities
            != [
                EntityRef(family="goals", id=self.inputs.goalId),
                EntityRef(family="request_allocations", id=self.allocationPlan.allocationId),
            ]
            or self.requestBindingSha256 != self.inputs.stable_binding()
            or (self.bindingSha256 != capsule.transition_binding())
        ):
            raise ValueError("journal_invalid_allocation_plan")
        return self


class OriginalRetentionFloorIntent(JournalModel):
    """Keep the complete first floor in its signed intent before covered SQL mutation."""

    kind: Literal["original_retention_floor_planned"] = "original_retention_floor_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["deletion"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    floor: OriginalRetentionFloorCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject linked proposals, changed request identity and arbitrary entity families."""
        if (
            self.floor.intentHash != "0" * 64
            or self.requestBindingSha256 != self.floor.requestBindingSha256
            or self.bindingSha256 != self.floor.transition_binding()
            or self.entities[0].family != "retention_policy"
        ):
            raise ValueError("journal_invalid_retention_floor_intent")
        return self


class AllocationClaimCloseIntent(JournalModel):
    """Pin a complete closure under accounting authority without generic plan maps."""

    kind: Literal["allocation_claim_close_planned"] = "allocation_claim_close_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=2, max_length=2)
    closure: AllocationClaimClosedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require full unlinked facts, their exact binding and both fixed entities."""
        if (
            self.closure.intentHash != "0" * 64
            or (self.bindingSha256 != self.closure.transition_binding())
            or self.entities
            != [
                EntityRef(family="goals", id=self.closure.goalId),
                EntityRef(family="request_allocations", id=self.closure.allocationId),
            ]
        ):
            raise ValueError("journal_invalid_allocation_close_intent")
        return self


class AllocationClaimIntent(JournalModel):
    """Keep the complete first claim signed before the covered SQL mutation."""

    kind: Literal["allocation_claim_planned"] = "allocation_claim_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=2, max_length=2)
    claim: AllocationClaimPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind stable business facts separately from the complete first plan."""
        if (
            self.claim.intentHash != "0" * 64
            or self.bindingSha256 != self.claim.transition_binding()
            or self.requestBindingSha256 != self.claim.stable_binding()
            or self.entities
            != [
                EntityRef(family="goals", id=self.claim.goalId),
                EntityRef(family="request_allocations", id=self.claim.allocationId),
            ]
        ):
            raise ValueError("journal_invalid_allocation_claim_intent")
        return self


CAPSULE_TYPES = (
    AccountingChangeCapsule,
    ChildChangeCapsule,
    SessionChangeCapsule,
    DeliveryChangeCapsule,
    ActionChangeCapsule,
    FenceCapsule,
    IdentityRevokedCapsule,
    MembershipChangedCapsule,
    MembershipObservedCapsule,
    PolicyActivationChangedCapsule,
    ActionClaimedCapsule,
    ApprovedActionClaimedCapsule,
    ActionObservedCapsule,
    DeletionObligationCapsule,
    DeletionRemovalCapsule,
    ContentConsentCapsule,
    FileStagingCompletionCapsule,
    ReceivedCollectionCompletionCapsule,
    FirstRetentionBoundCapsule,
    RecordLocalRemovedCapsule,
    AllocationIssuedCapsule,
    AllocationClaimClosedCapsule,
    AllocationClaimedCapsule,
    AllocationObservedCapsule,
    AllocationTaskReconciledCapsule,
    WorkerSessionReplacedCapsule,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointStateRemovedCapsule,
    WorkerCheckpointQuarantinedCapsule,
    WorkerStoppedCapsule,
    WorkerReturnedCapsule,
    WorkerStopReconciledCapsule,
    WorkerLaunchClaimedCapsule,
    TaskAcceptedCapsule,
    ApprovedTaskAcceptedCapsule,
    OriginalRetentionFloorCapsule,
    FileCollectionCompletionCapsule,
)


class AllocationObservationIntent(JournalModel):
    """Keep the complete provider observation independently durable before source SQL."""

    kind: Literal["allocation_observation_planned"] = "allocation_observation_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=2, max_length=2)
    observation: AllocationObservedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require exact typed decision binding and both accounting entities."""
        if (
            self.observation.intentHash != "0" * 64
            or self.bindingSha256 != self.observation.transition_binding()
            or self.entities
            != [
                EntityRef(family="goals", id=self.observation.goalId),
                EntityRef(family="request_allocations", id=self.observation.allocationId),
            ]
        ):
            raise ValueError("journal_invalid_allocation_observation_intent")
        return self


class AllocationTaskIntent(JournalModel):
    """Pin a typed task safety transition without changing historical intent bytes."""

    kind: Literal["allocation_task_planned"] = "allocation_task_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["accounting"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=2, max_length=2)
    reconciliation: AllocationTaskReconciledCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the complete proposal, stable CAS and both accounting entities."""
        value = self.reconciliation
        if (
            value.intentHash != "0" * 64
            or self.bindingSha256 != value.transition_binding()
            or self.requestBindingSha256 != value.stable_binding()
            or self.entities
            != [
                EntityRef(family="goals", id=value.goalId),
                EntityRef(family="request_allocations", id=value.allocationId),
            ]
        ):
            raise ValueError("journal_invalid_allocation_task_intent")
        return self


class WorkerCheckpointIntent(JournalModel):
    """Reserve validated checkpoint metadata before payload/control retention."""

    kind: Literal["worker_checkpoint_planned"] = "worker_checkpoint_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["accounting", "deletion", "session"]] = Field(min_length=3, max_length=3)
    entities: list[EntityRef] = Field(min_length=3, max_length=3)
    checkpoint: WorkerCheckpointPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the exact plan, immutable retry binding and ordered scopes/entities."""
        if (
            self.bindingSha256 != self.checkpoint.transition_binding()
            or self.requestBindingSha256 != self.checkpoint.stable_binding()
            or self.scopes != ["accounting", "deletion", "session"]
            or self.entities != worker_checkpoint_entities(self.checkpoint)
        ):
            raise ValueError("journal_invalid_worker_checkpoint_intent")
        return self


class WorkerStopIntent(JournalModel):
    """Retain a closed supervisor stop plan before its task/capacity mutation."""

    kind: Literal["worker_stop_planned"] = "worker_stop_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting", "child", "session"]] = Field(min_length=3, max_length=3)
    entities: list[EntityRef] = Field(min_length=3, max_length=3)
    stopping: WorkerStopPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the exact stop and its three ordered scope/entity bindings."""
        if (
            self.bindingSha256 != self.stopping.transition_binding()
            or self.scopes != ["accounting", "child", "session"]
            or self.entities != worker_stop_entities(self.stopping)
        ):
            raise ValueError("journal_invalid_worker_stop_intent")
        return self


class WorkerReturnIntent(JournalModel):
    """Retain a closed supervisor stop plan before its task/capacity mutation."""

    kind: Literal["worker_return_planned"] = "worker_return_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting", "child", "session"]] = Field(min_length=3, max_length=3)
    entities: list[EntityRef] = Field(min_length=3, max_length=3)
    stopping: WorkerReturnPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the exact stop and its three ordered scope/entity bindings."""
        if (
            self.bindingSha256 != self.stopping.transition_binding()
            or self.scopes != ["accounting", "child", "session"]
            or self.entities != worker_stop_entities(self.stopping)
        ):
            raise ValueError("journal_invalid_worker_return_intent")
        return self


class WorkerReconcileStopIntent(JournalModel):
    """Retain the exact trusted lost-job stop before releasing any reservation."""

    kind: Literal["worker_reconcile_stop_planned"] = "worker_reconcile_stop_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    scopes: list[Literal["accounting", "child", "session"]] = Field(min_length=3, max_length=3)
    entities: list[EntityRef] = Field(min_length=3, max_length=3)
    stopping: WorkerReconcileStopPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require exact original-job plan and ordered scope/entity bindings."""
        if (
            self.bindingSha256 != self.stopping.transition_binding()
            or self.scopes != ["accounting", "child", "session"]
            or self.entities != worker_stop_entities(self.stopping)
        ):
            raise ValueError("journal_invalid_worker_reconciliation_intent")
        return self


WorkerStopIntents = WorkerStopIntent | WorkerReturnIntent | WorkerReconcileStopIntent


class WorkerSessionReplacementIntent(JournalModel):
    """Retain the first provider replacement plan before its owning SQL transaction."""

    kind: Literal["worker_session_replacement_planned"] = "worker_session_replacement_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["session"]] = Field(min_length=1, max_length=1)
    entities: list[EntityRef] = Field(min_length=1, max_length=1)
    replacement: WorkerSessionReplacementPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind both stable request facts and the exact first task identity."""
        if (
            self.bindingSha256 != self.replacement.transition_binding()
            or self.requestBindingSha256 != self.replacement.stable_binding()
            or self.scopes != ["session"]
            or self.entities != [EntityRef(family="worker_jobs", id=self.replacement.jobId)]
        ):
            raise ValueError("journal_invalid_worker_session_replacement_intent")
        return self


class WorkerLaunchIntent(JournalModel):
    """Retain the first provider launch plan before its owning SQL transaction."""

    kind: Literal["worker_launch_planned"] = "worker_launch_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["accounting", "session"]] = Field(min_length=2, max_length=2)
    entities: list[EntityRef] = Field(min_length=3, max_length=3)
    launch: WorkerLaunchPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind both stable request facts and the exact first task identity."""
        if (
            self.bindingSha256 != self.launch.transition_binding()
            or self.requestBindingSha256 != self.launch.stable_binding()
            or self.scopes != ["accounting", "session"]
            or self.entities != worker_launch_entities(self.launch)
        ):
            raise ValueError("journal_invalid_worker_launch_intent")
        return self


class TaskAcceptanceIntent(JournalModel):
    """Retain the first provider acceptance plan before its owning SQL transaction."""

    kind: Literal["task_acceptance_planned"] = "task_acceptance_planned"
    transactionId: TransactionId
    bindingSha256: Digest
    requestBindingSha256: Digest
    scopes: list[Literal["action", "child"]] = Field(min_length=1, max_length=2)
    entities: list[EntityRef] = Field(min_length=1, max_length=2)
    acceptance: TaskAcceptancePlans

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind both stable request facts and the exact first task identity."""
        if (
            self.bindingSha256 != self.acceptance.transition_binding()
            or self.requestBindingSha256 != self.acceptance.stable_binding()
            or self.scopes != task_acceptance_scopes(self.acceptance)
            or self.entities != task_acceptance_entities(self.acceptance)
        ):
            raise ValueError("journal_invalid_task_acceptance_intent")
        return self


class JournalRecord(JournalModel):
    """Chain a custody append to its verified producer and exact transaction."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    sequence: PositiveInt
    previousHash: Digest
    keyId: KeyId
    transactionId: TransactionId | None
    producerServiceId: Uuid | None
    producerKeyId: KeyId | None
    phase: Literal["epoch_open", "intent", "commit", "epoch_seal", "coverage_lost"]
    scopes: list[Scope] = Field(max_length=8)
    entities: list[EntityRef] = Field(max_length=64)
    bindingSha256: Digest
    firstEpoch: PositiveInt | None = Field(default=None, exclude_if=lambda value: value is None)
    data: (
        EpochOpenData
        | EpochSealData
        | CoverageLostData
        | IntentRequest
        | AccountingChangeIntent
        | ChildChangeIntent
        | SessionChangeIntent
        | DeliveryChangeIntent
        | ActionChangeIntent
        | TransitionCapsule
        | CollectionPlanIntent
        | DerivedCollectionPlanIntent
        | TaskDerivationPlanIntent
        | ReceivedCollectionIntent
        | FirstRetentionBoundIntent
        | RecordRemovalIntent
        | FileStagingIntent
        | FileCollectionPlanIntent
        | FileCollectionCompletionCapsule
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
    )

    @property
    def identity_epoch(self) -> int:
        """Return the epoch that stable transaction IDs use in a linked history."""
        return self.epoch if self.firstEpoch is None else self.firstEpoch

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject inconsistent phase, data, producer and transaction identities."""
        if self.scopes != sorted(set(self.scopes)):
            raise ValueError("journal_scopes_not_canonical")
        if self.firstEpoch is not None and self.firstEpoch >= self.epoch:
            raise ValueError("journal_invalid_epoch_link")
        if self.phase in {"epoch_open", "epoch_seal", "coverage_lost"}:
            if (
                not isinstance(self.data, CustodyData)
                or self.data.kind != self.phase
                or self.transactionId is not None
                or self.producerServiceId is not None
                or self.producerKeyId is not None
                or self.scopes
                or self.entities
            ):
                raise ValueError("journal_invalid_epoch_open")
            if isinstance(self.data, EpochOpenData) and (
                (self.data.link is None) != (self.firstEpoch is None)
            ):
                raise ValueError("journal_invalid_epoch_link")
        elif (
            self.transactionId is None
            or self.producerServiceId is None
            or self.producerKeyId is None
        ):
            raise ValueError("journal_missing_producer")
        elif self.phase == "intent" and (
            not isinstance(
                self.data,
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
            or self.data.transactionId != self.transactionId
            or self.data.bindingSha256 != self.bindingSha256
            or self.data.scopes != self.scopes
            or self.data.entities != self.entities
        ):
            raise ValueError("journal_invalid_intent")
        elif self.phase == "intent" and isinstance(self.data, AccountingChangeIntent):
            self._require_accounting_owner(self.data.plan)
        elif self.phase == "intent" and isinstance(self.data, ChildChangeIntent):
            self._require_child_owner(self.data.plan)
        elif self.phase == "intent" and isinstance(self.data, SessionChangeIntent):
            self._require_session_owner(self.data.plan)
        elif self.phase == "intent" and isinstance(self.data, DeliveryChangeIntent):
            self._require_delivery_owner(self.data.plan)
        elif self.phase == "intent" and isinstance(self.data, ActionChangeIntent):
            self._require_action_change_owner(self.data.plan)
        elif self.phase == "intent" and isinstance(self.data, CollectionPlanIntent):
            if self.transactionId != collection_transaction_id(
                self.authorityRef, self.data.inputs.contentId
            ):
                raise ValueError("journal_invalid_collection_transaction")
        elif self.phase == "intent" and isinstance(self.data, DerivedCollectionPlanIntent):
            if self.transactionId != derived_collection_transaction_id(
                self.authorityRef, self.data.inputs.contentId
            ):
                raise ValueError("journal_invalid_derived_transaction")
        elif self.phase == "intent" and isinstance(self.data, TaskDerivationPlanIntent):
            if self.transactionId != task_derivation_transaction_id(
                self.authorityRef, self.data.inputs.contentId
            ):
                raise ValueError("journal_invalid_task_derivation_transaction")
        elif self.phase == "intent" and isinstance(self.data, RecordRemovalIntent):
            if self.transactionId != record_removal_transaction_id(
                self.authorityRef, self.data.removalPlan.firstBoundPlan.recordRef
            ):
                raise ValueError("journal_invalid_record_removal")
        elif self.phase == "intent" and isinstance(self.data, FirstRetentionBoundIntent):
            if self.transactionId != first_retention_transaction_id(
                self.authorityRef, self.data.boundPlan.recordRef
            ):
                raise ValueError("journal_invalid_first_retention_transaction")
        elif self.phase == "intent" and isinstance(self.data, ReceivedCollectionIntent):
            if (
                self.transactionId
                != received_collection_transaction_id(self.authorityRef, self.data.inputs.contentId)
                or self.authorityRef.kind != "agent"
            ):
                raise ValueError("journal_invalid_received_transaction")
        elif self.phase == "intent" and isinstance(self.data, FileStagingIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.transactionId
                != file_staging_transaction_id(self.authorityRef, self.data.stagingPlan.stagingId)
            ):
                raise ValueError("journal_invalid_file_staging_transaction")
        elif self.phase == "intent" and isinstance(self.data, FileCollectionPlanIntent):
            if self.transactionId != file_collection_transaction_id(
                self.authorityRef, self.data.inputs.contentId
            ):
                raise ValueError("journal_invalid_file_transaction")
        elif self.phase == "intent" and isinstance(self.data, AllocationPlanIntent):
            inputs = self.data.inputs
            plan = self.data.allocationPlan
            if self.transactionId != allocation_transaction_id(
                self.authorityRef, inputs.goalId, inputs.requesterAgentId, inputs.requestId
            ) or (
                isinstance(plan, RecoverableAllocationIssuePlan)
                and (
                    self.authorityRef.kind != "agent"
                    or plan.replayFacts.binding["rootGoalRef"]["agentId"] != self.authorityRef.id
                )
            ):
                raise ValueError("journal_invalid_allocation_transaction")
        elif self.phase == "intent" and isinstance(self.data, OriginalRetentionFloorIntent):
            if self.transactionId != retention_floor_transaction_id(
                self.authorityRef, self.data.floor.operationId
            ) or self.entities != [EntityRef(family="retention_policy", id=self.authorityRef.id)]:
                raise ValueError("journal_invalid_retention_floor_transaction")
        elif self.phase == "intent" and isinstance(self.data, AllocationClaimCloseIntent):
            if self.transactionId != allocation_close_transaction_id(
                self.authorityRef, self.data.closure.allocationId
            ):
                raise ValueError("journal_invalid_allocation_close_transaction")
        elif self.phase == "intent" and isinstance(self.data, AllocationClaimIntent):
            if self.transactionId != allocation_claim_transaction_id(
                self.authorityRef, self.data.claim.allocationId
            ):
                raise ValueError("journal_invalid_allocation_claim_transaction")
        elif self.phase == "intent" and isinstance(self.data, AllocationObservationIntent):
            if self.transactionId != allocation_observation_transaction_id(
                self.authorityRef, self.data.observation.allocationId
            ):
                raise ValueError("journal_invalid_allocation_observation_transaction")
        elif self.phase == "intent" and isinstance(self.data, AllocationTaskIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.transactionId
                != allocation_task_transaction_id(self.authorityRef, self.data.reconciliation)
            ):
                raise ValueError("journal_invalid_allocation_task_transaction")
        elif self.phase == "intent" and isinstance(self.data, WorkerCheckpointIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.checkpoint.providerAgentId
                or self.transactionId
                != worker_checkpoint_transaction_id(self.authorityRef, self.data.checkpoint)
            ):
                raise ValueError("journal_invalid_worker_checkpoint_intent")
        elif self.phase == "intent" and isinstance(self.data, WorkerStopIntents):
            if (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.stopping.providerAgentId
                or self.transactionId
                != worker_stop_transaction_id(self.authorityRef, self.data.stopping.jobId)
            ):
                raise ValueError("journal_invalid_worker_stop_transaction")
        elif self.phase == "intent" and isinstance(self.data, WorkerSessionReplacementIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.replacement.providerAgentId
                or self.transactionId
                != worker_session_transaction_id(self.authorityRef, self.data.replacement)
            ):
                raise ValueError("journal_invalid_worker_session_transaction")
        elif self.phase == "intent" and isinstance(self.data, WorkerLaunchIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.launch.providerAgentId
                or self.transactionId
                != worker_launch_transaction_id(self.authorityRef, self.data.launch)
            ):
                raise ValueError("journal_invalid_worker_launch_transaction")
        elif self.phase == "intent" and isinstance(self.data, TaskAcceptanceIntent):
            if (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.acceptance.providerAgentId
                or self.transactionId
                != task_acceptance_transaction_id(self.authorityRef, self.data.acceptance)
            ):
                raise ValueError("journal_invalid_task_acceptance_transaction")
        elif self.phase == "commit":
            if not isinstance(self.data, CAPSULE_TYPES):
                raise ValueError("journal_invalid_commit")
            scope, family = CAPSULE_SCOPES[self.data.kind]
            if isinstance(self.data, AccountingChangeCapsule):
                self._require_accounting_owner(self.data.plan)
                family = self.data.plan.family
            if isinstance(self.data, ChildChangeCapsule):
                self._require_child_owner(self.data.plan)
                family = self.data.plan.family
            if isinstance(self.data, SessionChangeCapsule):
                self._require_session_owner(self.data.plan)
                family = self.data.plan.family
            if isinstance(self.data, DeliveryChangeCapsule):
                self._require_delivery_owner(self.data.plan)
                family = self.data.plan.family
            if isinstance(self.data, ActionChangeCapsule):
                self._require_action_change_owner(self.data.plan)
                family = self.data.plan.family
            if isinstance(self.data, WorkerCheckpointCreatedCapsule) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities != worker_checkpoint_entities(self.data.plan())
                or self.transactionId
                != worker_checkpoint_transaction_id(self.authorityRef, self.data.plan())
            ):
                raise ValueError("journal_invalid_worker_checkpoint_transaction")
            if isinstance(self.data, WorkerCheckpointStateRemovedCapsule) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities
                != [EntityRef(family="worker_checkpoints", id=self.data.checkpointId)]
                or self.transactionId
                != worker_checkpoint_removal_transaction_id(
                    self.authorityRef, self.data.checkpointId
                )
            ):
                raise ValueError("journal_invalid_worker_checkpoint_removal_transaction")
            if isinstance(self.data, WorkerCheckpointQuarantinedCapsule) and (
                self.authorityRef != AuthorityRef(kind="agent", id=self.data.providerAgentId)
                or self.entities
                != [EntityRef(family="worker_checkpoints", id=self.data.checkpointId)]
                or self.transactionId
                != worker_checkpoint_quarantine_transaction_id(
                    self.authorityRef, self.data.checkpointId
                )
            ):
                raise ValueError("journal_invalid_worker_checkpoint_quarantine_transaction")
            if isinstance(self.data, WorkerStoppedCapsules) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities != worker_stop_entities(self.data.plan())
                or self.transactionId
                != worker_stop_transaction_id(self.authorityRef, self.data.jobId)
            ):
                raise ValueError("journal_invalid_worker_stop_transaction")
            if isinstance(self.data, WorkerSessionReplacedCapsule) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities != [EntityRef(family="worker_jobs", id=self.data.jobId)]
                or self.transactionId
                != worker_session_transaction_id(self.authorityRef, self.data.plan())
            ):
                raise ValueError("journal_invalid_worker_session_transaction")
            if isinstance(self.data, WorkerLaunchClaimedCapsule) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities != worker_launch_entities(self.data.plan())
                or self.transactionId
                != worker_launch_transaction_id(self.authorityRef, self.data.plan())
            ):
                raise ValueError("journal_invalid_worker_launch_transaction")
            if isinstance(self.data, TaskAcceptedCapsules) and (
                self.authorityRef.kind != "agent"
                or self.authorityRef.id != self.data.providerAgentId
                or self.entities != task_acceptance_entities(self.data.plan())
                or self.transactionId
                != task_acceptance_transaction_id(self.authorityRef, self.data.plan())
            ):
                raise ValueError("journal_invalid_task_acceptance_transaction")
            if isinstance(self.data, MembershipChangedCapsule):
                if (
                    self.authorityRef.kind != "network"
                    or self.entities != [EntityRef(family="memberships", id=self.data.agentId)]
                    or self.producerServiceId is None
                    or self.producerKeyId is None
                    or self.transactionId
                    != membership_change_transaction_id(
                        self.authorityRef,
                        self.streamId,
                        self.identity_epoch,
                        self.producerServiceId,
                        self.producerKeyId,
                        self.data.actorPrincipalId,
                        self.data.commandId,
                    )
                ):
                    raise ValueError("journal_invalid_membership_transaction")
            if isinstance(self.data, AuthorityChangeCapsule) and (
                self.authorityRef.kind != "agent"
                or (
                    isinstance(self.data, PolicyActivationChangedCapsule)
                    and self.authorityRef.id != self.data.agentId
                )
                or self.entities != [authority_change_entity(self.data)]
                or self.producerServiceId is None
                or self.producerKeyId is None
                or self.transactionId
                != authority_change_transaction_id(
                    self.authorityRef,
                    self.streamId,
                    self.identity_epoch,
                    self.producerServiceId,
                    self.producerKeyId,
                    self.data.changeId,
                )
            ):
                raise ValueError("journal_invalid_authority_change_transaction")
            if isinstance(
                self.data,
                (ActionClaimedCapsule, ApprovedActionClaimedCapsule, ActionObservedCapsule),
            ) and self.entities != [EntityRef(family="broker_actions", id=self.data.actionId)]:
                raise ValueError("journal_action_entity_mismatch")
            if isinstance(
                self.data,
                (
                    DeletionObligationCapsule,
                    DeletionRemovalCapsule,
                    ContentConsentCapsule,
                    FileStagingCompletionCapsule,
                    ReceivedCollectionCompletionCapsule,
                    FileCollectionCompletionCapsule,
                ),
            ) and (len(self.entities) != 1 or self.entities[0].id != self.data.contentId):
                raise ValueError("journal_deletion_entity_mismatch")
            if isinstance(self.data, RecordLocalRemovedCapsule) and (
                self.entities
                != [
                    EntityRef(
                        family="retention_records",
                        id=self.data.removalPlan.firstBoundPlan.recordRef.recordId,
                    )
                ]
                or self.transactionId
                != record_removal_transaction_id(
                    self.authorityRef, self.data.removalPlan.firstBoundPlan.recordRef
                )
            ):
                raise ValueError("journal_invalid_record_removal")
            if isinstance(self.data, FirstRetentionBoundCapsule) and (
                self.entities
                != [
                    EntityRef(family="retention_records", id=self.data.boundPlan.recordRef.recordId)
                ]
                or self.transactionId
                != first_retention_transaction_id(self.authorityRef, self.data.boundPlan.recordRef)
            ):
                raise ValueError("journal_invalid_first_retention_transaction")
            if isinstance(self.data, ReceivedCollectionCompletionCapsule) and (
                self.authorityRef.kind != "agent"
                or self.transactionId
                != received_collection_transaction_id(self.authorityRef, self.data.contentId)
            ):
                raise ValueError("journal_invalid_received_transaction")
            if isinstance(self.data, ContentConsentCapsule) and (
                self.authorityRef.kind != "agent"
                or self.transactionId != consent_transaction_id(self.authorityRef, self.data)
            ):
                raise ValueError("journal_consent_transaction_mismatch")
            if isinstance(self.data, FileStagingCompletionCapsule) and (
                self.authorityRef.kind != "agent"
                or self.transactionId
                != file_staging_transaction_id(self.authorityRef, self.data.stagingPlan.stagingId)
            ):
                raise ValueError("journal_file_staging_transaction_mismatch")
            if isinstance(
                self.data,
                (
                    AllocationIssuedCapsule,
                    AllocationClaimClosedCapsule,
                    AllocationClaimedCapsule,
                    AllocationObservedCapsule,
                    AllocationTaskReconciledCapsule,
                ),
            ) and self.entities != [
                EntityRef(family="goals", id=self.data.goalId),
                EntityRef(family="request_allocations", id=self.data.allocationId),
            ]:
                raise ValueError("journal_allocation_entity_mismatch")
            if isinstance(self.data, OriginalRetentionFloorCapsule) and self.entities != [
                EntityRef(family="retention_policy", id=self.authorityRef.id)
            ]:
                raise ValueError("journal_retention_floor_entity_mismatch")
            if (
                self.scopes
                != (
                    ["accounting", "session"]
                    if isinstance(self.data, WorkerLaunchClaimedCapsule)
                    else task_acceptance_scopes(self.data.plan())
                    if isinstance(self.data, TaskAcceptedCapsules)
                    else ["accounting", "deletion", "session"]
                    if isinstance(self.data, WorkerCheckpointCreatedCapsule)
                    else ["accounting", "child", "session"]
                    if isinstance(self.data, WorkerStoppedCapsules)
                    else self.data.plan.scopes
                    if isinstance(
                        self.data, (ChildChangeCapsule, SessionChangeCapsule, DeliveryChangeCapsule)
                    )
                    else [scope]
                )
                or not self.entities
                or (
                    not isinstance(
                        self.data,
                        (
                            AllocationIssuedCapsule,
                            AllocationClaimClosedCapsule,
                            AllocationClaimedCapsule,
                            AllocationObservedCapsule,
                            AllocationTaskReconciledCapsule,
                            ApprovedTaskAcceptedCapsule,
                            WorkerLaunchClaimedCapsule,
                            WorkerCheckpointCreatedCapsule,
                            WorkerStoppedCapsule,
                            WorkerReturnedCapsule,
                            WorkerStopReconciledCapsule,
                            ChildChangeCapsule,
                            SessionChangeCapsule,
                            DeliveryChangeCapsule,
                        ),
                    )
                    and any(entity.family != family for entity in self.entities)
                )
            ):
                raise ValueError("journal_scope_family_mismatch")
        if self.scopes == ["action"] and not isinstance(
            self.data, (ActionChangeIntent, ActionChangeCapsule)
        ):
            if (
                self.producerServiceId is None
                or self.producerKeyId is None
                or len(self.entities) != 1
            ):
                raise ValueError("journal_invalid_action_transaction")
            arguments = (
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                self.entities[0].id,
            )
            claim_transaction = action_claim_transaction_id(*arguments)
            observation_transaction = action_observation_transaction_id(*arguments)
            # Generic intents bind the capsule digest, while the terminal's
            # closed type also pins its phase-specific transaction namespace.
            if isinstance(self.data, ActionObservedCapsule):
                permitted = {observation_transaction}
            elif self.phase == "commit":
                permitted = {claim_transaction}
            else:
                permitted = {claim_transaction, observation_transaction}
            if self.transactionId not in permitted:
                raise ValueError("journal_invalid_action_transaction")
        if len(canonical(self)) > MAX_CAPSULE:
            raise ValueError("journal_record_too_large")
        return self

    def _require_child_owner(self, plan: ChildChangePlan) -> None:
        """Pin child records to the agent producer, exact entities and stable transaction."""
        if (
            self.authorityRef.kind != "agent"
            or self.entities != child_change_entities(plan)
            or self.scopes != plan.scopes
            or self.producerServiceId is None
            or self.producerKeyId is None
            or self.transactionId
            != child_change_transaction_id(
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                plan.changeId,
            )
        ):
            raise ValueError("journal_invalid_child_transaction")

    def _require_session_owner(self, plan: SessionChangePlan) -> None:
        """Pin session records to the agent producer, exact entity and stable transaction."""
        if (
            self.authorityRef.kind != "agent"
            or self.entities != session_change_entities(plan)
            or self.scopes != plan.scopes
            or self.producerServiceId is None
            or self.producerKeyId is None
            or self.transactionId
            != session_change_transaction_id(
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                plan.changeId,
            )
        ):
            raise ValueError("journal_invalid_session_transaction")

    def _require_delivery_owner(self, plan: DeliveryChangePlan) -> None:
        """Pin delivery records to the agent producer, exact entity and stable transaction."""
        if (
            self.authorityRef.kind != "agent"
            or self.entities != delivery_change_entities(plan)
            or self.scopes != plan.scopes
            or self.producerServiceId is None
            or self.producerKeyId is None
            or self.transactionId
            != delivery_change_transaction_id(
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                plan.changeId,
            )
        ):
            raise ValueError("journal_invalid_delivery_transaction")

    def _require_action_change_owner(self, plan: ActionChangePlan) -> None:
        if (
            self.authorityRef.kind != "agent"
            or self.producerServiceId is None
            or self.producerKeyId is None
            or self.entities != [action_change_entity(plan)]
            or self.transactionId
            != action_change_transaction_id(
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                plan.changeId,
            )
        ):
            raise ValueError("journal_invalid_action_change_transaction")

    def _require_accounting_owner(self, plan: AccountingChangePlan) -> None:
        if (
            self.authorityRef.kind not in {"agent", "network"}
            or (
                plan.family in {"goals", "work_capacity", "request_allocations"}
                and self.authorityRef.kind != "agent"
            )
            or (
                plan.family in {"work_capacity", "storage_usage"}
                and plan.subjectId != self.authorityRef.id
            )
            or self.entities != [accounting_change_entity(plan)]
            or self.scopes != ["accounting"]
            or self.producerServiceId is None
            or self.producerKeyId is None
            or self.transactionId
            != accounting_change_transaction_id(
                self.authorityRef,
                self.streamId,
                self.identity_epoch,
                self.producerServiceId,
                self.producerKeyId,
                plan.changeId,
            )
        ):
            raise ValueError("journal_invalid_accounting_transaction")


def validate_received_completion(
    completion: ReceivedCollectionCompletionCapsule,
    intent: SignedRecord,
    staging: SignedRecord,
    staging_terminal: SignedRecord,
) -> None:
    """Join actual received availability to its prior plan and completed bounded staging."""
    planned, stage, terminal = intent.record.data, staging.record.data, staging_terminal.record.data
    if not isinstance(planned, ReceivedCollectionIntent) or (
        completion.collectionPlan != planned.collectionPlan
        or completion.intentHash != intent.recordHash
        or not isinstance(stage, FileStagingIntent)
        or not isinstance(stage.stagingPlan, ReceivedStagingPlan)
        or not isinstance(terminal, FileStagingCompletionCapsule)
        or staging.recordHash != completion.stagingIntentHash
        or stage.stagingPlan.stagingId != completion.stagingId
        or terminal.stagingPlan != stage.stagingPlan
        or terminal.outcome != "available"
        or terminal.intentHash != staging.recordHash
        or terminal.stagingPlan.sizeBytes - terminal.releasedBytes != completion.sizeBytes
        or terminal.effectiveDeleteBy != completion.effectiveDeleteBy
        or stage.stagingPlan.metadataSha256 != completion.metadataSha256
        or (intent.record.producerServiceId, intent.record.producerKeyId)
        != (staging.record.producerServiceId, staging.record.producerKeyId)
        or (intent.record.producerServiceId, intent.record.producerKeyId)
        != (staging_terminal.record.producerServiceId, staging_terminal.record.producerKeyId)
    ):
        raise ValueError("journal_received_completion_mismatch")
    validate_file_staging_parent(stage.stagingPlan, intent)


def validate_received_parent_record(
    binding: DerivedSourceBinding,
    parent: JournalRecord,
    completion: ReceivedCollectionCompletionCapsule,
    child: JournalRecord,
) -> None:
    """Use actual committed receipt hashes while retaining the observed task quarantine."""
    data, derived = parent.data, child.data
    if (
        not isinstance(data, ReceivedCollectionIntent)
        or not isinstance(derived, DerivedCollectionPlanIntent)
        or not isinstance(derived.collectionPlan, TransitiveDerivedCollectionPlan)
        or (
            completion.collectionPlan != data.collectionPlan
            or parent.producerServiceId != child.producerServiceId
            or parent.producerKeyId != child.producerKeyId
            or data.inputs.originalOwnerId != derived.inputs.originalOwnerId
            or data.inputs.classificationSha256 != derived.inputs.classificationSha256
            or not set(data.collectionPlan.sourceIds) <= set(derived.collectionPlan.sourceIds)
        )
    ):
        raise ValueError("journal_received_parent_mismatch")
    validate_derived_parent(binding, completion.available_plan())


def validate_file_staging_parent(plan: StagingPlan, parent: SignedRecord) -> None:
    """Join an attempt to the exact independent first-file plan without renewing its clock."""
    data = parent.record.data
    if isinstance(plan, ReceivedStagingPlan):
        if not isinstance(data, ReceivedCollectionIntent) or parent.record.phase != "intent":
            raise ValueError("journal_received_staging_parent_missing")
        received = data.collectionPlan
        if (
            plan.collectionIntentHash != parent.recordHash
            or plan.contentId != received.inputs.contentId
            or plan.contentSha256 != received.inputs.contentSha256
            or plan.collectedAt != received.collectedAt
            or plan.sizeBytes > received.maximumBytes
            or _utc_instant(plan.deleteBy) > _utc_instant(received.effectiveDeleteBy)
            or plan.artifactBindingSha256 != "0" * 64
        ):
            raise ValueError("journal_received_staging_parent_mismatch")
        return
    if not isinstance(data, FileCollectionPlanIntent) or parent.record.phase != "intent":
        raise ValueError("journal_file_staging_parent_missing")
    first = data.collectionPlan
    if (
        parent.recordHash != plan.collectionIntentHash
        or plan.contentId != first.contentId
        or plan.contentSha256 != first.contentSha256
        or plan.metadataSha256 != first.metadataSha256
        or plan.artifactBindingSha256 != first.artifactBindingSha256
        or plan.sizeBytes != first.sizeBytes
        or plan.collectedAt != first.collectedAt
        or _utc_instant(plan.deleteBy) > _utc_instant(first.effectiveDeleteBy)
    ):
        raise ValueError("journal_file_staging_parent_mismatch")


def validate_derived_parent_record(
    binding: DerivedSourceBinding,
    parent: JournalRecord,
    child: JournalRecord,
    floors: tuple[OriginalRetentionFloorCapsule, ...] = (),
) -> None:
    """Join authenticated parent/child provenance and their permitted retention bounds.

    Callers authenticate both records and establish earlier committed parent
    custody, applicable floors and absence of prior removal. This pure check
    neither traverses a ledger nor asserts source completeness or permission.
    """
    original, derived = parent.data, child.data
    if (
        not isinstance(
            original,
            (
                CollectionPlanIntent,
                FileCollectionPlanIntent,
                DerivedCollectionPlanIntent,
                TaskDerivationPlanIntent,
            ),
        )
        or not isinstance(derived, (DerivedCollectionPlanIntent, TaskDerivationPlanIntent))
        or parent.producerServiceId != child.producerServiceId
        or parent.producerKeyId != child.producerKeyId
        or original.inputs.originalOwnerId != derived.inputs.originalOwnerId
        or original.inputs.classificationSha256 != derived.inputs.classificationSha256
    ):
        raise ValueError("journal_derived_parent_provenance_mismatch")
    parent_plan, child_plan = original.collectionPlan, derived.collectionPlan
    if isinstance(original, (DerivedCollectionPlanIntent, TaskDerivationPlanIntent)) and not (
        isinstance(child_plan, TransitiveDerivedCollectionPlan)
    ):
        raise ValueError("journal_derived_ancestry_missing")
    if parent_plan.sourceIds and (
        not isinstance(child_plan, TransitiveDerivedCollectionPlan)
        or not set(parent_plan.sourceIds) <= set(child_plan.sourceIds)
    ):
        raise ValueError("journal_derived_ancestry_missing")
    validate_derived_parent(binding, parent_plan, floors)


def validate_transitive_ancestry(
    planned: DerivedCollectionPlanIntent | TaskDerivationPlanIntent,
    authority: AuthorityRef,
    parents: list[JournalRecord],
) -> None:
    """Require the exact flat local ancestry and all independently known inherited origins."""
    plan = planned.collectionPlan
    if not isinstance(plan, TransitiveDerivedCollectionPlan):
        return
    indexed = {
        parent.data.inputs.contentId: parent.data
        for parent in parents
        if isinstance(
            parent.data,
            (
                CollectionPlanIntent,
                FileCollectionPlanIntent,
                DerivedCollectionPlanIntent,
                TaskDerivationPlanIntent,
                ReceivedCollectionIntent,
            ),
        )
    }
    expected = set(plan.directSourceIds)
    for source in plan.directSourceIds:
        if source not in indexed:
            raise ValueError("journal_derived_ancestry_missing")
        expected.update(indexed[source].collectionPlan.sourceIds)
    observed_task = any(
        isinstance(parent, (TaskDerivationPlanIntent, ReceivedCollectionIntent))
        for parent in indexed.values()
    )
    if not expected <= set(plan.sourceIds) or (
        not observed_task and expected != set(plan.sourceIds)
    ):
        raise ValueError("journal_derived_ancestry_mismatch")
    origins = {canonical(value) for value in plan.originRefs}
    for binding in plan.sourceBindings:
        parent = indexed.get(binding.contentId)
        if parent is None:
            raise ValueError("journal_derived_ancestry_missing")
        local = CollectionOriginRef(
            authorityAgentId=authority.id,
            artifactId=binding.contentId,
            sha256=binding.contentSha256,
            originalOwnerId=parent.inputs.originalOwnerId,
        )
        if canonical(local) not in origins:
            raise ValueError("journal_derived_origin_missing")
        if isinstance(parent, ReceivedCollectionIntent) and any(
            canonical(origin) not in origins for origin in parent.collectionPlan.sourceOriginRefs
        ):
            raise ValueError("journal_derived_origin_missing")
        if isinstance(parent.collectionPlan, TransitiveDerivedCollectionPlan) and any(
            canonical(origin) not in origins for origin in parent.collectionPlan.originRefs
        ):
            raise ValueError("journal_derived_origin_missing")


def validate_allocation_observation_records(
    observation: AllocationObservedCapsule,
    issue: JournalRecord,
    claim: JournalRecord | None,
    child: JournalRecord,
    limits: AllocationLimitsState | None = None,
) -> None:
    """Validate already authenticated original source pins and complete parent facts."""
    if (
        not isinstance(issue.data, AllocationIssuedCapsule)
        or issue.producerServiceId != child.producerServiceId
        or issue.producerKeyId != child.producerKeyId
    ):
        raise ValueError("journal_allocation_observation_provenance_mismatch")
    claim_data = None
    if claim is not None:
        if (
            not isinstance(claim.data, AllocationClaimedCapsule)
            or claim.producerServiceId != child.producerServiceId
            or claim.producerKeyId != child.producerKeyId
            or (limits is not None and limits.anchorRecordHash != digest(RECORD_DOMAIN, claim))
        ):
            raise ValueError("journal_allocation_observation_provenance_mismatch")
        claim_data = claim.data
    validate_allocation_observation_parents(observation, issue.data, claim_data, limits)


class SignedRecord(JournalModel):
    """Retain the signed record and its domain-separated canonical chain hash."""

    record: JournalRecord
    signature: str
    recordHash: Digest


def validate_allocation_parent(
    allocation: AllocationPlanIntent, child: JournalRecord, observed: SignedRecord
) -> None:
    """Bind a descendant intent to the earlier accepted parent in the same journal."""
    plan = allocation.allocationPlan
    terminal, capsule = observed.record, observed.record.data
    if (
        not isinstance(plan, RecoverableAllocationIssuePlan)
        or plan.replayFacts.parent is None
        or not isinstance(capsule, AllocationObservedCapsule)
        or terminal.phase != "commit"
        or terminal.sequence >= child.sequence
        or terminal.authorityRef != child.authorityRef
        or terminal.streamId != child.streamId
        or terminal.epoch > child.epoch
        or terminal.producerServiceId != child.producerServiceId
        or terminal.producerKeyId != child.producerKeyId
        or capsule.allocationId != plan.replayFacts.parent.allocationId
        or capsule.goalId != allocation.inputs.goalId
        or observed.recordHash != plan.replayFacts.parent.observationRecordHash
        or capsule.acceptanceObservation.state != "accepted"
        or not capsule.continuationOpen
        or capsule.acceptanceObservation.taskRef.model_dump()
        != plan.replayFacts.binding["parentTaskRef"]
    ):
        raise ValueError("journal_allocation_parent_mismatch")


class AppendReceipt(JournalModel):
    """Authenticate durable custody; a receipt grants no business permission."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    transactionId: TransactionId
    phase: Literal["intent", "commit"]
    sequence: PositiveInt
    recordHash: Digest
    bindingSha256: Digest
    completionSha256: Digest | None = Field(default=None, exclude_if=lambda value: value is None)
    keyId: KeyId
    signature: str = ""


class TransactionState(JournalModel):
    """Keep unresolved custody explicit across caller and server restarts."""

    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    accountingPlan: AccountingChangePlan | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    childPlan: ChildChangePlan | None = Field(default=None, exclude_if=lambda value: value is None)
    sessionPlan: SessionChangePlan | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    deliveryPlan: DeliveryChangePlan | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    actionPlan: ActionChangePlan | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require exact matching terminal evidence for committed transactions."""
        if self.intentReceipt.phase != "intent" or (
            (self.state == "pending") != (self.terminalReceipt is None)
        ):
            raise ValueError("journal_invalid_transaction_state")
        if self.accountingPlan is not None and (
            accounting_change_binding(self.accountingPlan) != self.intentReceipt.bindingSha256
        ):
            raise ValueError("journal_invalid_accounting_intent")
        if self.childPlan is not None and (
            self.accountingPlan is not None
            or self.actionPlan is not None
            or child_change_binding(self.childPlan) != self.intentReceipt.bindingSha256
        ):
            raise ValueError("journal_invalid_child_intent")
        if self.sessionPlan is not None and (
            self.accountingPlan is not None
            or self.actionPlan is not None
            or self.childPlan is not None
            or session_change_binding(self.sessionPlan) != self.intentReceipt.bindingSha256
        ):
            raise ValueError("journal_invalid_session_intent")
        if self.deliveryPlan is not None and (
            self.accountingPlan is not None
            or self.actionPlan is not None
            or self.childPlan is not None
            or self.sessionPlan is not None
            or delivery_change_binding(self.deliveryPlan) != self.intentReceipt.bindingSha256
        ):
            raise ValueError("journal_invalid_delivery_intent")
        if self.actionPlan is not None and (
            self.accountingPlan is not None
            or action_change_binding(self.actionPlan) != self.intentReceipt.bindingSha256
        ):
            raise ValueError("journal_invalid_action_change_intent")
        terminal = self.terminalReceipt
        if terminal is not None and (
            terminal.phase != "commit"
            or terminal.transactionId != self.intentReceipt.transactionId
            or terminal.bindingSha256 != self.intentReceipt.bindingSha256
            or terminal.authorityRef != self.intentReceipt.authorityRef
            or terminal.streamId != self.intentReceipt.streamId
            or terminal.epoch < self.intentReceipt.epoch
            or terminal.sequence <= self.intentReceipt.sequence
        ):
            raise ValueError("journal_invalid_terminal_receipt")
        return self


class ReservedWorkerCheckpoint(JournalModel):
    """Return the first immutable checkpoint identity and original retention clocks."""

    kind: Literal["worker_checkpoint_reserved"] = "worker_checkpoint_reserved"
    intentReceipt: AppendReceipt
    checkpoint: WorkerCheckpointPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Authenticate exact authority, original plan and deterministic transaction."""
        plan, receipt = self.checkpoint, self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.authorityRef.kind != "agent"
            or receipt.authorityRef.id != plan.providerAgentId
            or receipt.transactionId != worker_checkpoint_transaction_id(receipt.authorityRef, plan)
            or receipt.bindingSha256 != plan.transition_binding()
        ):
            raise ValueError("journal_invalid_worker_checkpoint_receipt")
        return self


class ReservedWorkerReconciledStop(JournalModel):
    """Return the first immutable trusted stop plan after a lost reservation reply."""

    kind: Literal["worker_reconciled_stop_reserved"] = "worker_reconciled_stop_reserved"
    intentReceipt: AppendReceipt
    reconciliation: WorkerReconcileStopPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the authentic receipt to the exact original plan and stable job."""
        value, receipt = self.reconciliation, self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.authorityRef.kind != "agent"
            or receipt.authorityRef.id != value.providerAgentId
            or receipt.transactionId
            != worker_stop_transaction_id(receipt.authorityRef, value.jobId)
            or receipt.bindingSha256 != value.transition_binding()
        ):
            raise ValueError("journal_invalid_worker_reconciliation_receipt")
        return self


class ReservedWorkerSessionReplacement(JournalModel):
    """Return the first immutable replacement plan and its authentic reservation."""

    kind: Literal["worker_session_replacement_reserved"] = "worker_session_replacement_reserved"
    intentReceipt: AppendReceipt
    replacement: WorkerSessionReplacementPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind exact provider identity, first task and deterministic transaction."""
        value, receipt = self.replacement, self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.authorityRef.kind != "agent"
            or receipt.authorityRef.id != value.providerAgentId
            or receipt.transactionId != worker_session_transaction_id(receipt.authorityRef, value)
            or receipt.bindingSha256 != value.transition_binding()
        ):
            raise ValueError("journal_invalid_worker_session_replacement_receipt")
        return self


class WorkerSessionReplacementTransactionState(JournalModel):
    """Expose the exact provider plan/outcome without making it execution authority."""

    kind: Literal["worker_session_replacement_transaction"] = (
        "worker_session_replacement_transaction"
    )
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    replacement: WorkerSessionReplacementPlan
    capsule: WorkerSessionReplacedCapsule | None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Authenticate receipt shapes and join committed observations to the first plan."""
        ReservedWorkerSessionReplacement(
            intentReceipt=self.intentReceipt, replacement=self.replacement
        )
        TransactionState(
            state=self.state, intentReceipt=self.intentReceipt, terminalReceipt=self.terminalReceipt
        )
        if (self.state == "committed") != (self.capsule is not None) or (
            self.capsule is not None
            and (
                self.capsule.plan() != self.replacement
                or self.capsule.intentHash != self.intentReceipt.recordHash
            )
        ):
            raise ValueError("journal_invalid_worker_session_replacement_state")
        return self


class ReservedWorkerLaunch(JournalModel):
    """Return the first immutable launch plan and its authentic reservation."""

    kind: Literal["worker_launch_reserved"] = "worker_launch_reserved"
    intentReceipt: AppendReceipt
    launch: WorkerLaunchPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind exact provider identity, first task and deterministic transaction."""
        value, receipt = self.launch, self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.authorityRef.kind != "agent"
            or receipt.authorityRef.id != value.providerAgentId
            or receipt.transactionId != worker_launch_transaction_id(receipt.authorityRef, value)
            or receipt.bindingSha256 != value.transition_binding()
        ):
            raise ValueError("journal_invalid_worker_launch_receipt")
        return self


class WorkerLaunchTransactionState(JournalModel):
    """Expose the exact provider plan/outcome without making it execution authority."""

    kind: Literal["worker_launch_transaction"] = "worker_launch_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    launch: WorkerLaunchPlan
    capsule: WorkerLaunchClaimedCapsule | None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Authenticate receipt shapes and join committed observations to the first plan."""
        ReservedWorkerLaunch(intentReceipt=self.intentReceipt, launch=self.launch)
        TransactionState(
            state=self.state, intentReceipt=self.intentReceipt, terminalReceipt=self.terminalReceipt
        )
        if (self.state == "committed") != (self.capsule is not None) or (
            self.capsule is not None
            and (
                self.capsule.plan() != self.launch
                or self.capsule.intentHash != self.intentReceipt.recordHash
            )
        ):
            raise ValueError("journal_invalid_worker_launch_state")
        return self


class ReservedTaskAcceptance(JournalModel):
    """Return the first immutable acceptance plan and its authentic reservation."""

    kind: Literal["task_acceptance_reserved"] = "task_acceptance_reserved"
    intentReceipt: AppendReceipt
    acceptance: TaskAcceptancePlans

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind exact provider identity, first task and deterministic transaction."""
        value, receipt = self.acceptance, self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.authorityRef.kind != "agent"
            or receipt.authorityRef.id != value.providerAgentId
            or receipt.transactionId != task_acceptance_transaction_id(receipt.authorityRef, value)
            or receipt.bindingSha256 != value.transition_binding()
        ):
            raise ValueError("journal_invalid_task_acceptance_receipt")
        return self


class TaskAcceptanceTransactionState(JournalModel):
    """Expose the exact provider plan/outcome without making it execution authority."""

    kind: Literal["task_acceptance_transaction"] = "task_acceptance_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    acceptance: TaskAcceptancePlans
    capsule: TaskAcceptedCapsules | None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Authenticate receipt shapes and join committed observations to the first plan."""
        ReservedTaskAcceptance(intentReceipt=self.intentReceipt, acceptance=self.acceptance)
        TransactionState(
            state=self.state, intentReceipt=self.intentReceipt, terminalReceipt=self.terminalReceipt
        )
        if (self.state == "committed") != (self.capsule is not None) or (
            self.capsule is not None
            and (
                self.capsule.plan() != self.acceptance
                or self.capsule.intentHash != self.intentReceipt.recordHash
            )
        ):
            raise ValueError("journal_invalid_task_acceptance_state")
        return self


class ReservedAllocationTask(JournalModel):
    """Return the first complete task safety transition and its independent receipt."""

    kind: Literal["allocation_task_reserved"] = "allocation_task_reserved"
    intentReceipt: AppendReceipt
    reconciliation: AllocationTaskReconciledCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Bind the exact source CAS, target, transaction and full first proof."""
        receipt, value = self.intentReceipt, self.reconciliation
        if (
            value.intentHash != "0" * 64
            or receipt.phase != "intent"
            or receipt.bindingSha256 != value.transition_binding()
            or receipt.transactionId != allocation_task_transaction_id(receipt.authorityRef, value)
        ):
            raise ValueError("journal_invalid_allocation_task_receipt")
        return self


class AllocationTaskTransactionState(JournalModel):
    """Expose exact task reconciliation state without changing older wire results."""

    kind: Literal["allocation_task_transaction"] = "allocation_task_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    reconciliation: AllocationTaskReconciledCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require matching authenticated receipt shapes and the exact first plan."""
        TransactionState(
            state=self.state, intentReceipt=self.intentReceipt, terminalReceipt=self.terminalReceipt
        )
        ReservedAllocationTask(intentReceipt=self.intentReceipt, reconciliation=self.reconciliation)
        return self


class ReservedCollectionPlan(JournalModel):
    """Return the first plan and independently durable receipt, never a fresh clock."""

    kind: Literal["original_collection_reserved"] = "original_collection_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    collectionPlan: OriginalCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the receipt to bind the exact returned first transition."""
        if (
            self.intentReceipt.phase != "intent"
            or self.intentReceipt.bindingSha256
            != (self.collectionPlan.obligation().transition_binding())
            or self.intentReceipt.transactionId
            != collection_transaction_id(
                self.intentReceipt.authorityRef, self.collectionPlan.contentId
            )
        ):
            raise ValueError("journal_invalid_collection_receipt")
        return self


class CollectionTransactionState(JournalModel):
    """Expose collection state without changing historical generic state serialization."""

    kind: Literal["original_collection_transaction"] = "original_collection_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    collectionPlan: OriginalCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain exact generic lifecycle checks and the full first-plan binding."""
        TransactionState.model_validate(
            self.model_dump(exclude={"kind", "requestBindingSha256", "collectionPlan"})
        )
        ReservedCollectionPlan(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            collectionPlan=self.collectionPlan,
        )
        return self


class ReservedDerivedCollectionPlan(JournalModel):
    """Return the first plan and independently durable receipt, never a fresh clock."""

    kind: Literal["derived_collection_reserved"] = "derived_collection_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    collectionPlan: DerivedPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the receipt to bind the exact returned first transition."""
        if (
            self.intentReceipt.phase != "intent"
            or self.intentReceipt.bindingSha256
            != (self.collectionPlan.obligation().transition_binding())
            or self.intentReceipt.transactionId
            != derived_collection_transaction_id(
                self.intentReceipt.authorityRef, self.collectionPlan.contentId
            )
        ):
            raise ValueError("journal_invalid_collection_receipt")
        return self


class DerivedCollectionTransactionState(JournalModel):
    """Expose collection state without changing historical generic state serialization."""

    kind: Literal["derived_collection_transaction"] = "derived_collection_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    collectionPlan: DerivedPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain exact generic lifecycle checks and the full first-plan binding."""
        TransactionState.model_validate(
            self.model_dump(exclude={"kind", "requestBindingSha256", "collectionPlan"})
        )
        ReservedDerivedCollectionPlan(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            collectionPlan=self.collectionPlan,
        )
        return self


class ReservedTaskDerivationPlan(JournalModel):
    """Return the first task-derivation plan and its durable receipt, never a fresh clock."""

    kind: Literal["task_derivation_reserved"] = "task_derivation_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    collectionPlan: TaskDerivationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require the receipt to bind the exact returned first transition."""
        if (
            self.intentReceipt.phase != "intent"
            or self.intentReceipt.bindingSha256
            != self.collectionPlan.obligation().transition_binding()
            or self.intentReceipt.transactionId
            != task_derivation_transaction_id(
                self.intentReceipt.authorityRef, self.collectionPlan.contentId
            )
        ):
            raise ValueError("journal_invalid_collection_receipt")
        return self


class TaskDerivationTransactionState(JournalModel):
    """Expose task-derivation state without changing historical generic serialization."""

    kind: Literal["task_derivation_transaction"] = "task_derivation_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    collectionPlan: TaskDerivationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain exact generic lifecycle checks and the full first-plan binding."""
        TransactionState.model_validate(
            self.model_dump(exclude={"kind", "requestBindingSha256", "collectionPlan"})
        )
        ReservedTaskDerivationPlan(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            collectionPlan=self.collectionPlan,
        )
        return self


class ReservedFileCollectionPlan(JournalModel):
    """Return the exact first copy plan and inputs required to verify its binding."""

    kind: Literal["file_collection_reserved"] = "file_collection_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    inputs: FileCollectionInputs
    collectionPlan: FileCollectionPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require full first-plan, stable-input and target identity receipt bindings."""
        receipt = self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.bindingSha256 != file_collection_binding(self.inputs, self.collectionPlan)
            or self.requestBindingSha256 != self.inputs.stable_binding()
            or receipt.transactionId
            != file_collection_transaction_id(receipt.authorityRef, self.inputs.contentId)
        ):
            raise ValueError("journal_invalid_file_receipt")
        return self


class FileCollectionTransactionState(JournalModel):
    """Expose pending copy versus completed availability without changing old wire states."""

    kind: Literal["file_collection_transaction"] = "file_collection_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    inputs: FileCollectionInputs
    collectionPlan: FileCollectionPlan
    completion: FileCollectionCompletionCapsule | None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require completed state to contain exact linked post-publication evidence."""
        TransactionState.model_validate(
            self.model_dump(
                exclude={"kind", "requestBindingSha256", "inputs", "collectionPlan", "completion"}
            )
        )
        ReservedFileCollectionPlan(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            inputs=self.inputs,
            collectionPlan=self.collectionPlan,
        )
        if (self.state == "pending") != (self.completion is None):
            raise ValueError("journal_invalid_file_completion_state")
        if self.completion is not None:
            validate_file_completion(
                self.inputs, self.collectionPlan, self.completion, self.intentReceipt.recordHash
            )
        return self


class ReservedAllocationPlan(JournalModel):
    """Return first issuance and its receipt with enough typed facts to verify it."""

    kind: Literal["allocation_reserved"] = "allocation_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    inputs: AllocationIssueInputs
    allocationPlan: AllocationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require exact stable identity and complete pinned transition binding."""
        receipt = self.intentReceipt
        if (
            receipt.phase != "intent"
            or receipt.bindingSha256
            != allocation_capsule(self.inputs, self.allocationPlan).transition_binding()
            or self.requestBindingSha256 != self.inputs.stable_binding()
            or receipt.transactionId
            != allocation_transaction_id(
                receipt.authorityRef,
                self.inputs.goalId,
                self.inputs.requesterAgentId,
                self.inputs.requestId,
            )
        ):
            raise ValueError("journal_invalid_allocation_receipt")
        return self


class AllocationTransactionState(JournalModel):
    """Expose planned accounting state without altering any historical generic state."""

    kind: Literal["allocation_transaction"] = "allocation_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    inputs: AllocationIssueInputs
    allocationPlan: AllocationPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Preserve old lifecycle checks and authenticate the entire pinned accounting delta."""
        TransactionState.model_validate(
            self.model_dump(exclude={"kind", "requestBindingSha256", "inputs", "allocationPlan"})
        )
        ReservedAllocationPlan(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            inputs=self.inputs,
            allocationPlan=self.allocationPlan,
        )
        return self


class ReservedAllocationClaim(JournalModel):
    """Return the independently pinned first claim and its exact receipt."""

    kind: Literal["allocation_claim_reserved"] = "allocation_claim_reserved"
    intentReceipt: AppendReceipt
    requestBindingSha256: Digest
    claim: AllocationClaimPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require both retry identity and full first-plan receipt binding."""
        receipt = self.intentReceipt
        if (
            self.claim.intentHash != "0" * 64
            or receipt.phase != "intent"
            or receipt.bindingSha256 != self.claim.transition_binding()
            or self.requestBindingSha256 != self.claim.stable_binding()
            or receipt.transactionId
            != allocation_claim_transaction_id(receipt.authorityRef, self.claim.allocationId)
        ):
            raise ValueError("journal_invalid_allocation_claim_receipt")
        return self


class AllocationClaimTransactionState(JournalModel):
    """Expose first claim state without changing historical transaction wire shapes."""

    kind: Literal["allocation_claim_transaction"] = "allocation_claim_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    requestBindingSha256: Digest
    claim: AllocationClaimPlan

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Retain lifecycle checks and the full first-plan receipt binding."""
        TransactionState.model_validate(
            self.model_dump(exclude={"kind", "requestBindingSha256", "claim"})
        )
        ReservedAllocationClaim(
            intentReceipt=self.intentReceipt,
            requestBindingSha256=self.requestBindingSha256,
            claim=self.claim,
        )
        return self


class ReservedAllocationObservation(JournalModel):
    """Return the exact first decision and its independent intent receipt."""

    kind: Literal["allocation_observation_reserved"] = "allocation_observation_reserved"
    intentReceipt: AppendReceipt
    observation: AllocationObservedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require full decision binding and stable first-observation transaction identity."""
        receipt = self.intentReceipt
        if (
            self.observation.intentHash != "0" * 64
            or receipt.phase != "intent"
            or receipt.bindingSha256 != self.observation.transition_binding()
            or receipt.transactionId
            != allocation_observation_transaction_id(
                receipt.authorityRef, self.observation.allocationId
            )
        ):
            raise ValueError("journal_invalid_observation_receipt")
        return self


class AllocationObservationTransactionState(JournalModel):
    """Expose exact first decision without extending historical serialized state shapes."""

    kind: Literal["allocation_observation_transaction"] = "allocation_observation_transaction"
    state: Literal["pending", "committed"]
    intentReceipt: AppendReceipt
    terminalReceipt: AppendReceipt | None
    observation: AllocationObservedCapsule

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Preserve lifecycle checks and bind the complete first decision."""
        TransactionState.model_validate(self.model_dump(exclude={"kind", "observation"}))
        ReservedAllocationObservation(
            intentReceipt=self.intentReceipt, observation=self.observation
        )
        return self


class JournalCheckpoint(JournalModel):
    """Attest a challenged mechanical prefix and the scopes that it still covers.

    ``stateRoot`` belongs to the baseline that opened this epoch, also after the
    operator registers a later one. Coverage reaches only this head. A change without
    a record just before the loss of the source cannot be reported, so a restore still
    checks the live state.
    """

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    keyId: KeyId
    checkpointRevision: PositiveInt
    headSequence: SafeInt
    headHash: Digest
    completeThrough: SafeInt
    coverageScopes: list[Scope] = Field(max_length=8)
    baselineHash: Digest | None = None
    stateRoot: Digest | None = None
    unresolvedCount: SafeInt
    previousCheckpointHash: Digest
    challenge: Digest
    issuedAt: str = Field(min_length=20, max_length=40)
    signature: str = ""

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require coherent completeness and explicit UTC issuance."""
        if self.completeThrough > self.headSequence or self.unresolvedCount > self.headSequence:
            raise ValueError("journal_invalid_completeness")
        if self.coverageScopes != sorted(set(self.coverageScopes)) or (
            (self.stateRoot is None) != (not self.coverageScopes)
            or (self.coverageScopes and self.baselineHash is None)
        ):
            raise ValueError("journal_invalid_coverage")
        if datetime.fromisoformat(self.issuedAt).utcoffset() != timedelta(0):
            raise ValueError("journal_timezone_required")
        return self


class RecordPage(JournalModel):
    """Bound a signed chain fragment without asserting capture coverage or completeness.

    The predecessor is authenticated current custody metadata. A resumed suffix
    is not a trusted genesis or baseline; recovery must join its previously
    validated prefix and reconcile the independent fresh checkpoint separately.
    """

    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    afterSequence: SafeInt
    previousHash: Digest
    headSequence: SafeInt
    headHash: Digest
    records: list[SignedRecord] = Field(max_length=64)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject skipped sequences, nonprogress and inconsistent chain endpoints."""
        if self.afterSequence > self.headSequence:
            raise ValueError("journal_invalid_cursor")
        if self.afterSequence == 0 and self.previousHash != "0" * 64:
            raise ValueError("journal_invalid_predecessor")
        sequence, previous = self.afterSequence, self.previousHash
        epoch = 1
        for signed in self.records:
            record = signed.record
            if (
                record.sequence != sequence + 1
                or record.previousHash != previous
                or record.authorityRef != self.authorityRef
                or record.streamId != self.streamId
                or not epoch <= record.epoch <= self.epoch
            ):
                raise ValueError("journal_invalid_record_page")
            sequence, previous, epoch = record.sequence, signed.recordHash, record.epoch
        if (
            sequence > self.headSequence
            or (sequence == self.headSequence and previous != self.headHash)
            or (not self.records and self.afterSequence < self.headSequence)
        ):
            raise ValueError("journal_invalid_page_head")
        return self


class RpcRequest(JournalModel):
    """Select a fixed operation without caller-asserted UIDs or raw payloads."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt = Field(description="Protected client minimum registry revision")
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve", "commit", "transaction", "checkpoint", "records", "open_quota"]
    intent: (
        IntentRequest
        | AccountingChangeIntent
        | ChildChangeIntent
        | SessionChangeIntent
        | DeliveryChangeIntent
        | ActionChangeIntent
        | FileStagingIntent
        | TaskDerivationPlanIntent
        | ReceivedCollectionIntent
        | FirstRetentionBoundIntent
        | RecordRemovalIntent
        | AllocationTaskIntent
        | TaskAcceptanceIntent
        | WorkerLaunchIntent
        | WorkerSessionReplacementIntent
        | WorkerCheckpointIntent
        | WorkerStopIntent
        | WorkerReturnIntent
        | WorkerReconcileStopIntent
        | None
    ) = None
    receipt: AppendReceipt | None = None
    capsule: TransitionCapsule | None = None
    transactionId: TransactionId | None = None
    challenge: Digest | None = None
    afterSequence: SafeInt | None = None
    limit: Annotated[int, Field(ge=1, le=64)] | None = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject unrelated or missing operation fields."""
        selected = {
            name
            for name in (
                "intent",
                "receipt",
                "capsule",
                "transactionId",
                "challenge",
                "afterSequence",
                "limit",
            )
            if getattr(self, name) is not None
        }
        expected = {
            "reserve": {"intent"},
            "commit": {"receipt", "capsule"},
            "transaction": {"transactionId"},
            "checkpoint": {"challenge"},
            "records": {"afterSequence", "limit"},
            "open_quota": set(),
        }
        if selected != expected[self.operation]:
            raise ValueError("journal_invalid_operation_fields")
        return self


class SignedRequest(JournalModel):
    """Bind a request to the independently registered producer/reader key."""

    request: RpcRequest
    signature: str


class ReadBaselineRpcRequest(JournalModel):
    """Keep baseline ranges separate from historical signed request layouts."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["baseline_chunk"]
    baselineHash: Digest
    offset: SafeInt
    limit: int = Field(ge=1, le=262144)


class SignedBaselineReadRequest(JournalModel):
    """Bind the exact range and baseline identity to its registered reader."""

    request: ReadBaselineRpcRequest
    signature: str


class CoverageLostRpcRequest(JournalModel):
    """Report scopes with a change that has no record; this can only reduce a claim."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["coverage_lost"]
    lostScopes: list[Scope] = Field(min_length=1, max_length=8)


class SignedCoverageLostRequest(JournalModel):
    """Bind the reported scopes to their registered producer."""

    request: CoverageLostRpcRequest
    signature: str


class CoverageState(JournalModel):
    """Return the scopes that the present epoch still covers."""

    kind: Literal["coverage_state"] = "coverage_state"
    epoch: PositiveInt
    coverageScopes: list[Scope] = Field(max_length=8)


class ReserveCollectionPlanRpcRequest(JournalModel):
    """Keep collection wire fields distinct from all historical generic request bytes."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_collection_plan"]
    collectionRequest: CollectionPlanRequest


class SignedCollectionPlanRequest(JournalModel):
    """Authenticate only the closed first-collection operation with its producer key."""

    request: ReserveCollectionPlanRpcRequest
    signature: str


class ReserveDerivedCollectionPlanRpcRequest(JournalModel):
    """Keep collection wire fields distinct from all historical generic request bytes."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_derived_collection_plan"]
    collectionRequest: DerivedCollectionPlanRequest


class SignedDerivedCollectionPlanRequest(JournalModel):
    """Authenticate only the closed first-collection operation with its producer key."""

    request: ReserveDerivedCollectionPlanRpcRequest
    signature: str


class ReserveAllocationPlanRpcRequest(JournalModel):
    """Keep accounting wire fields separate from every existing signed request shape."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_allocation_plan"]
    allocationRequest: AllocationPlanRequest


class SignedAllocationPlanRequest(JournalModel):
    """Authenticate the closed accounting reservation under its registered producer."""

    request: ReserveAllocationPlanRpcRequest
    signature: str


class ReserveRetentionFloorRpcRequest(JournalModel):
    """Select only the closed retention-floor operation without changing old request fields."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_retention_floor"]
    floorRequest: RetentionFloorIntentRequest


class SignedRetentionFloorRequest(JournalModel):
    """Authenticate the exact floor proposal using its current registered producer key."""

    request: ReserveRetentionFloorRpcRequest
    signature: str


class ReserveAllocationCloseRpcRequest(JournalModel):
    """Select only closed allocation expiry, preserving historical request fields."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_allocation_close"]
    closeRequest: AllocationClaimCloseIntentRequest


class SignedAllocationCloseRequest(JournalModel):
    """Authenticate the complete closure request under its current producer key."""

    request: ReserveAllocationCloseRpcRequest
    signature: str


class ReserveAllocationClaimRpcRequest(JournalModel):
    """Select only the first-claim operation without extending historical requests."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_allocation_claim"]
    claimRequest: AllocationClaimIntentRequest


class SignedAllocationClaimRequest(JournalModel):
    """Authenticate one closed first-claim proposal under current producer authority."""

    request: ReserveAllocationClaimRpcRequest
    signature: str


class ReserveFileCollectionPlanRpcRequest(JournalModel):
    """Select first file planning without extending historical generic request fields."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_file_collection_plan"]
    collectionRequest: FileCollectionPlanRequest


class SignedFileCollectionPlanRequest(JournalModel):
    """Authenticate the closed first file plan with its current registered source."""

    request: ReserveFileCollectionPlanRpcRequest
    signature: str


class CommitFileCollectionRpcRequest(JournalModel):
    """Commit only typed availability facts after the source fsync and available SQL."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["commit_file_collection"]
    receipt: AppendReceipt
    completion: FileCollectionCompletionCapsule


class SignedFileCollectionCommitRequest(JournalModel):
    """Authenticate post-publication completion separately from old generic commits."""

    request: CommitFileCollectionRpcRequest
    signature: str


class ReserveAllocationObservationRpcRequest(JournalModel):
    """Select only first provider observation without changing old signed request fields."""

    version: Version = 1
    authorityRef: AuthorityRef
    streamId: Uuid
    epoch: PositiveInt
    registryRevision: PositiveInt
    serviceId: Uuid
    keyId: KeyId
    operation: Literal["reserve_allocation_observation"]
    observationRequest: AllocationObservationIntentRequest


class SignedAllocationObservationRequest(JournalModel):
    """Authenticate the exact closed provider observation under current source identity."""

    request: ReserveAllocationObservationRpcRequest
    signature: str


class RpcResponse(JournalModel):
    """Authenticate a finite result/error to its exact canonical request hash."""

    version: Version = 1
    requestHash: Digest
    keyId: KeyId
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
        | AllocationObservationTransactionState
        | AllocationTaskTransactionState
        | WorkerSessionReplacementTransactionState
        | WorkerLaunchTransactionState
        | TaskAcceptanceTransactionState
        | AllocationClaimTransactionState
        | None
    ) = None
    error: ErrorCode | None = None
    signature: str = ""

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Require exactly one typed result or fixed error."""
        if (self.result is None) == (self.error is None):
            raise ValueError("journal_invalid_response")
        return self


def canonical(value: BaseModel | dict[str, Any]) -> bytes:
    """Canonicalize a validated model or explicit internal projection, including nulls."""
    return rfc8785.dumps(value.model_dump(mode="json") if isinstance(value, BaseModel) else value)


def unsigned(value: BaseModel) -> dict[str, Any]:
    """Keep signature bytes outside their own signing payload."""
    return value.model_dump(mode="json", exclude={"signature"})


def digest(domain: bytes, value: BaseModel | dict[str, Any]) -> str:
    """Hash exactly the domain-separated canonical bytes authenticated by signatures."""
    return hashlib.sha256(domain + canonical(value)).hexdigest()


def sign(key: Ed25519PrivateKey, domain: bytes, value: BaseModel | dict[str, Any]) -> str:
    """Sign a journal-specific payload using an independently provisioned key."""
    return base64.b64encode(key.sign(domain + canonical(value))).decode("ascii")


def _public_key(value: str) -> Ed25519PublicKey:
    content = base64.b64decode(value, validate=True)
    if len(content) != 32 or base64.b64encode(content).decode("ascii") != value:
        raise ValueError("journal_invalid_public_key")
    return Ed25519PublicKey.from_public_bytes(content)


def verify(
    public_key: str, domain: bytes, value: BaseModel | dict[str, Any], signature: str
) -> None:
    """Deny wrong-key/domain/encoding signatures without backend exception details."""
    try:
        encoded = base64.b64decode(signature, validate=True)
        if len(encoded) != 64 or base64.b64encode(encoded).decode("ascii") != signature:
            raise ValueError
        _public_key(public_key).verify(encoded, domain + canonical(value))
    except InvalidSignature, ValueError, TypeError:
        raise ServiceFault("journal_identity_mismatch", 403) from None


def protected_json(path: Path, limit: int = MAX_FRAME) -> dict[str, Any]:
    """Read absolute integrity-protected configuration with duplicate-key rejection."""
    if not path.is_absolute():
        raise ServiceFault("journal_invalid_request", 400)
    return decode_body(_read_file(path, limit, private=False, integrity=True))


def read_private_key(path: Path) -> Ed25519PrivateKey:
    """Load only a current-UID-private canonical raw Ed25519 key."""
    try:
        if not path.is_absolute():
            raise ValueError
        content = _read_file(path, 256, private=True)
        raw = base64.b64decode(content, validate=True)
        if len(raw) != 32 or base64.b64encode(raw) != content:
            raise ValueError
        return Ed25519PrivateKey.from_private_bytes(raw)
    except ValueError, TypeError:
        raise ServiceFault("journal_identity_mismatch", 403) from None


def secure_directory(path: Path) -> int:
    """Anchor a private current-UID directory without following its final component."""
    descriptor = -1
    try:
        if not path.is_absolute():
            raise ValueError
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(descriptor)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError
        return descriptor
    except OSError, ValueError:
        if descriptor >= 0:
            os.close(descriptor)
        raise ServiceFault("journal_unavailable") from None


def _receive(sock: socket.socket, count: int, deadline: float) -> bytes:
    result = bytearray()
    while len(result) < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("journal_frame_deadline")
        sock.settimeout(remaining)
        chunk = sock.recv(count - len(result))
        if not chunk:
            raise ServiceFault("journal_unavailable")
        result.extend(chunk)
    return bytes(result)


def recv_frame(sock: socket.socket) -> dict[str, Any]:
    """Bound one whole header/body receive, including pre-authentication fragments.

    An inactivity timeout can be renewed indefinitely by a slow socket-group
    peer. Both frame parts therefore share one monotonic deadline. Restore the
    caller's timeout afterward so a following send does not inherit a nearly
    exhausted receive budget. A caller without a timeout still gets a ceiling.
    """
    original_timeout = sock.gettimeout()
    budget = (
        MAX_FRAME_SECONDS if original_timeout is None else min(original_timeout, MAX_FRAME_SECONDS)
    )
    deadline = time.monotonic() + budget
    try:
        size = struct.unpack("!I", _receive(sock, 4, deadline))[0]
        if not 1 <= size <= MAX_FRAME:
            raise ServiceFault("journal_invalid_request", 400)
        return decode_body(_receive(sock, size, deadline))
    finally:
        sock.settimeout(original_timeout)


def send_frame(sock: socket.socket, value: BaseModel | dict[str, Any]) -> None:
    """Send one bounded canonical frame; each connection carries one operation."""
    content = canonical(value)
    if not 1 <= len(content) <= MAX_FRAME:
        raise ServiceFault("journal_invalid_request", 400)
    sock.sendall(struct.pack("!I", len(content)) + content)


def peer_credentials(sock: socket.socket) -> tuple[int, int, int]:
    """Read the actual Linux peer credentials; unsupported platforms fail closed."""
    option = getattr(socket, "SO_PEERCRED", None)
    if type(option) is not int:
        raise ServiceFault("journal_unavailable")
    pid, uid, gid = struct.unpack(
        "3i", sock.getsockopt(socket.SOL_SOCKET, option, struct.calcsize("3i"))
    )
    return pid, uid, gid


def _profile(path: Path) -> ClientProfile:
    try:
        profile = ClientProfile.model_validate(protected_json(path, 65536))
        if profile.custodianUid == os.getuid():
            raise ServiceFault("journal_identity_mismatch", 403)
        return profile
    except ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def validate_epoch_step(record: JournalRecord, previous: JournalRecord | None) -> None:
    """Permit a new epoch only directly after the signed seal of the one before it."""
    opening = record.data if isinstance(record.data, EpochOpenData) else None
    if previous is None:
        valid = record.phase not in {"epoch_seal", "coverage_lost"} and record.firstEpoch is None
    elif isinstance(previous.data, EpochSealData):
        valid = (
            opening is not None
            and opening.link == previous.data.link
            and opening.registryRevision == previous.data.registryRevision
            and record.epoch == previous.epoch + 1
            and record.firstEpoch == previous.identity_epoch
        )
    else:
        valid = (
            opening is None
            and record.epoch == previous.epoch
            and record.firstEpoch == previous.firstEpoch
        )
    if not valid:
        raise ValueError("journal_invalid_epoch_link")


def covered_by(records: Iterable[JournalRecord]) -> tuple[list[Scope], str | None]:
    """Return the scopes and state root that a signed prefix still covers at its end."""
    covered: set[Scope] = set()
    root = None
    for record in records:
        if isinstance(record.data, EpochOpenData):
            coverage = record.data.link.coverage if record.data.link is not None else None
            covered = set(coverage.scopes) if coverage is not None else set()
            root = coverage.stateRoot if coverage is not None else None
        elif isinstance(record.data, CoverageLostData):
            covered -= set(record.data.scopes)
    return sorted(covered), root if covered else None


def aborted_transactions(
    hashes: Sequence[str], epoch: int, unresolved: Iterable[SignedRecord]
) -> set[str]:
    """Join each aborted hash to an open intent of the closing epoch.

    An intent of an earlier epoch was already carried once. Its gap can be closed
    since then, so the source has no evidence of a rollback any more.
    """
    if not hashes:
        return set()
    wanted = set(hashes)
    found = {
        str(signed.record.transactionId)
        for signed in unresolved
        if signed.recordHash in wanted and signed.record.epoch == epoch
    }
    if len(found) != len(wanted):
        raise ValueError("journal_invalid_aborted_intents")
    return found


def _registered_key(keys: list[KeyRegistration], identifier: str) -> KeyRegistration:
    key = next((value for value in keys if value.keyId == identifier), None)
    if key is None or key.state != "active":
        raise ServiceFault("journal_identity_mismatch", 403)
    return key


def verify_append_receipt(profile: ClientProfile, receipt: AppendReceipt) -> None:
    """Authenticate fresh or retained custody receipts against protected profile keys."""
    if (
        receipt.authorityRef != profile.authorityRef
        or receipt.streamId != profile.streamId
        or not profile.identity_epoch <= receipt.epoch <= profile.epoch
        # A closed epoch cannot hold a record after the operator's accepted floor.
        or (receipt.epoch < profile.epoch and receipt.sequence > profile.minimumHeadSequence)
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    key = _registered_key(profile.recordKeys, receipt.keyId)
    verify(key.publicKey, RECEIPT_DOMAIN, unsigned(receipt), receipt.signature)


def _record_page(profile: ClientProfile, request: RpcRequest, page: RecordPage) -> None:
    """Verify a complete bounded page before exposing even its first record."""
    if (
        request.operation != "records"
        or request.afterSequence is None
        or request.limit is None
        or page.afterSequence != request.afterSequence
        or len(page.records) > request.limit
        or page.authorityRef != profile.authorityRef
        or page.streamId != profile.streamId
        or page.epoch != profile.epoch
        or page.headSequence < profile.minimumHeadSequence
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    if page.afterSequence == profile.minimumHeadSequence and (
        page.previousHash != profile.minimumHeadHash
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    for signed in page.records:
        record = signed.record
        # Historical keys authenticate only records inside this current,
        # active-key authenticated page, never fresh custody responses or use.
        key = next((key for key in profile.recordKeys if key.keyId == record.keyId), None)
        if key is None or signed.recordHash != digest(RECORD_DOMAIN, record):
            raise ServiceFault("journal_identity_mismatch", 403)
        verify(key.publicKey, RECORD_DOMAIN, record, signed.signature)
        if record.sequence == profile.minimumHeadSequence and signed.recordHash != (
            profile.minimumHeadHash
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        if record.epoch < profile.identity_epoch or record.identity_epoch != (
            profile.identity_epoch
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        if isinstance(record.data, CustodyData):
            linked = not isinstance(record.data, EpochOpenData) or record.data.link is not None
            if (record.sequence == 1) == linked or record.bindingSha256 != digest(
                RECORD_DOMAIN, record.data
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
        elif isinstance(record.data, CAPSULE_TYPES):
            if record.data.transition_binding() != record.bindingSha256:
                raise ServiceFault("journal_identity_mismatch", 403)
        if not isinstance(record.data, CustodyData):
            if not record.entities:
                raise ServiceFault("journal_identity_mismatch", 403)
            for entity in record.entities:
                if entity.family == "memberships":
                    if profile.authorityRef.kind != "network":
                        raise ServiceFault("journal_identity_mismatch", 403)
                elif entity.family in {
                    "membership_observations",
                    "work_attempts",
                    "goal_work",
                    "decision_jobs",
                    "inbox",
                    "outbox",
                }:
                    # Agent-owned rows named by their own IDs: membership
                    # observations, the ticket 46 child families, the
                    # ticket 47 decision jobs and the ticket 48 delivery rows.
                    if profile.authorityRef.kind != "agent":
                        raise ServiceFault("journal_identity_mismatch", 403)
                elif (
                    entity.family
                    not in {
                        "registered_content",
                        "goals",
                        "request_allocations",
                        "broker_actions",
                        "work_tasks",
                        "approvals",
                        "configuration_claims",
                        "disclosure_decisions",
                        "disclosure_sends",
                        "work_attempts",
                        "work_capacity",
                        "publication_usage",
                        "worker_jobs",
                        "worker_checkpoints",
                        "retention_records",
                    }
                    and entity.id != profile.authorityRef.id
                ):
                    raise ServiceFault("journal_identity_mismatch", 403)


def verify_checkpoint(
    profile_file: Path, value: dict[str, Any], *, challenge: str
) -> JournalCheckpoint:
    """Verify pinned custody and the caller's fresh, unguessable recovery challenge.

    An archive-selected/repeated old challenge is never current evidence. Empty
    coverage remains empty even when the mechanical prefix happens to be complete.
    """
    try:
        profile = _profile(profile_file)
        checkpoint = JournalCheckpoint.model_validate(value)
        key = _registered_key(profile.checkpointKeys, checkpoint.keyId)
        verify(key.publicKey, CHECKPOINT_DOMAIN, unsigned(checkpoint), checkpoint.signature)
        if checkpoint.challenge != challenge:
            raise ServiceFault("journal_checkpoint_challenge_mismatch", 403)
        if (
            checkpoint.authorityRef != profile.authorityRef
            or checkpoint.streamId != profile.streamId
            or checkpoint.epoch != profile.epoch
            or checkpoint.checkpointRevision < profile.minimumCheckpointRevision
            or checkpoint.headSequence < profile.minimumHeadSequence
            or (
                checkpoint.headSequence == profile.minimumHeadSequence
                and checkpoint.headHash != profile.minimumHeadHash
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return checkpoint
    except ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


class JournalClient:
    """Expose fixed authenticated custody operations without persistent transport."""

    def __init__(self, profile_file: Path, *, deadline: float | None = None) -> None:
        """Load public trust and defer private signing-key reads until a call."""
        _profile(profile_file)
        self.profile_file = profile_file.resolve()
        self._closed = False
        self._deadline = deadline

    def __enter__(self) -> JournalClient:
        """Own a bounded lifetime, never a source DB or archive credential."""
        if self._closed:
            raise ServiceFault("journal_unavailable")
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Prevent reusing a completed client lifetime."""
        self._closed = True

    def _socket_timeout(self) -> float:
        if self._deadline is None:
            return 5
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise ServiceFault("journal_unavailable")
        return min(5, remaining)

    def _rpc(
        self, operation: str, **fields: Any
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
        | AllocationObservationTransactionState
        | AllocationTaskTransactionState
        | WorkerSessionReplacementTransactionState
        | WorkerLaunchTransactionState
        | TaskAcceptanceTransactionState
        | AllocationClaimTransactionState
    ):
        if self._closed:
            raise ServiceFault("journal_unavailable")
        try:
            profile = _profile(self.profile_file)
            value = {
                "version": 1,
                "authorityRef": profile.authorityRef.model_dump(),
                "streamId": profile.streamId,
                "epoch": profile.epoch,
                "registryRevision": profile.registryRevision,
                "serviceId": profile.serviceId,
                "keyId": profile.keyId,
                "operation": operation,
                **fields,
            }
            request: (
                RpcRequest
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
                | ReserveAllocationObservationRpcRequest
            )
            if operation == "baseline_chunk":
                request = ReadBaselineRpcRequest.model_validate(value)
            elif operation == "coverage_lost":
                request = CoverageLostRpcRequest.model_validate(value)
            elif operation == "reserve_collection_plan":
                request = ReserveCollectionPlanRpcRequest.model_validate(value)
            elif operation == "reserve_derived_collection_plan":
                request = ReserveDerivedCollectionPlanRpcRequest.model_validate(value)
            elif operation == "reserve_file_collection_plan":
                request = ReserveFileCollectionPlanRpcRequest.model_validate(value)
            elif operation == "commit_file_collection":
                request = CommitFileCollectionRpcRequest.model_validate(value)
            elif operation == "reserve_allocation_plan":
                request = ReserveAllocationPlanRpcRequest.model_validate(value)
            elif operation == "reserve_retention_floor":
                request = ReserveRetentionFloorRpcRequest.model_validate(value)
            elif operation == "reserve_allocation_close":
                request = ReserveAllocationCloseRpcRequest.model_validate(value)
            elif operation == "reserve_allocation_claim":
                request = ReserveAllocationClaimRpcRequest.model_validate(value)
            elif operation == "reserve_allocation_observation":
                request = ReserveAllocationObservationRpcRequest.model_validate(value)
            else:
                request = RpcRequest.model_validate(value)
            parent = os.stat(Path(profile.socketPath).parent, follow_symlinks=False)
            endpoint = os.stat(profile.socketPath, follow_symlinks=False)
            if (
                not stat.S_ISDIR(parent.st_mode)
                or parent.st_uid != profile.custodianUid
                or stat.S_IMODE(parent.st_mode) & 0o022
                or not stat.S_ISSOCK(endpoint.st_mode)
                or endpoint.st_uid != profile.custodianUid
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
            key = read_private_key(Path(profile.signingKeyFile))
            envelope: (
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
            if isinstance(request, ReadBaselineRpcRequest):
                envelope = SignedBaselineReadRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, CoverageLostRpcRequest):
                envelope = SignedCoverageLostRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveCollectionPlanRpcRequest):
                envelope = SignedCollectionPlanRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveDerivedCollectionPlanRpcRequest):
                envelope = SignedDerivedCollectionPlanRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveFileCollectionPlanRpcRequest):
                envelope = SignedFileCollectionPlanRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, CommitFileCollectionRpcRequest):
                envelope = SignedFileCollectionCommitRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveAllocationPlanRpcRequest):
                envelope = SignedAllocationPlanRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveRetentionFloorRpcRequest):
                envelope = SignedRetentionFloorRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveAllocationCloseRpcRequest):
                envelope = SignedAllocationCloseRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveAllocationClaimRpcRequest):
                envelope = SignedAllocationClaimRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            elif isinstance(request, ReserveAllocationObservationRpcRequest):
                envelope = SignedAllocationObservationRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            else:
                envelope = SignedRequest(
                    request=request, signature=sign(key, REQUEST_DOMAIN, request)
                )
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                connection.settimeout(self._socket_timeout())
                connection.connect(profile.socketPath)
                _, uid, _ = peer_credentials(connection)
                if uid != profile.custodianUid:
                    raise ServiceFault("journal_identity_mismatch", 403)
                connection.settimeout(self._socket_timeout())
                send_frame(connection, envelope)
                connection.settimeout(self._socket_timeout())
                response = RpcResponse.model_validate(recv_frame(connection))
            response_key = _registered_key(profile.recordKeys, response.keyId)
            verify(response_key.publicKey, RESPONSE_DOMAIN, unsigned(response), response.signature)
            if response.requestHash != digest(REQUEST_DOMAIN, request):
                raise ServiceFault("journal_identity_mismatch", 403)
            if response.error is not None:
                status = 409 if response.error == "journal_conflict" else 403
                if response.error in {
                    "journal_unavailable",
                    "journal_capacity_exceeded",
                    "journal_capture_pending",
                }:
                    status = 503
                raise ServiceFault(response.error, status)
            result = response.result
            if isinstance(result, AppendReceipt):
                verify_append_receipt(profile, result)
            elif isinstance(
                result,
                (
                    TransactionState,
                    CollectionTransactionState,
                    DerivedCollectionTransactionState,
                    TaskDerivationTransactionState,
                    FileCollectionTransactionState,
                    AllocationTransactionState,
                    AllocationClaimTransactionState,
                    AllocationObservationTransactionState,
                    AllocationTaskTransactionState,
                    WorkerSessionReplacementTransactionState,
                    WorkerLaunchTransactionState,
                    TaskAcceptanceTransactionState,
                ),
            ):
                verify_append_receipt(profile, result.intentReceipt)
                if result.terminalReceipt is not None:
                    verify_append_receipt(profile, result.terminalReceipt)
            elif isinstance(
                result,
                (
                    ReservedCollectionPlan,
                    ReservedDerivedCollectionPlan,
                    ReservedTaskDerivationPlan,
                    ReservedFileCollectionPlan,
                    ReservedAllocationPlan,
                    ReservedAllocationClaim,
                    ReservedAllocationObservation,
                    ReservedAllocationTask,
                    ReservedWorkerSessionReplacement,
                    ReservedWorkerReconciledStop,
                    ReservedWorkerCheckpoint,
                    ReservedWorkerLaunch,
                    ReservedTaskAcceptance,
                    WorkerSessionReplacementTransactionState,
                    WorkerLaunchTransactionState,
                    TaskAcceptanceTransactionState,
                ),
            ):
                verify_append_receipt(profile, result.intentReceipt)
            elif isinstance(result, JournalCheckpoint):
                if not isinstance(request, RpcRequest):
                    raise ServiceFault("journal_identity_mismatch", 403)
                verify_checkpoint(
                    self.profile_file, result.model_dump(), challenge=request.challenge or ""
                )
            elif isinstance(result, RecordPage):
                if not isinstance(request, RpcRequest):
                    raise ServiceFault("journal_identity_mismatch", 403)
                _record_page(profile, request, result)
            if isinstance(result, BaselineChunk) and (
                not isinstance(request, ReadBaselineRpcRequest)
                or result.baseline.fileSha256 != request.baselineHash
                or result.offset != request.offset
                or len(result.content()) > request.limit
                or result.baseline.manifest.authorityRef != profile.authorityRef
                or result.baseline.manifest.streamId != profile.streamId
                or result.baseline.manifest.epoch
                != profile.epoch - int(profile.firstEpoch is not None)
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
            if result is None:
                raise ServiceFault("journal_unavailable")
            return result
        except OSError:
            raise ServiceFault("journal_unavailable") from None
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def reserve_intent(self, request: IntentRequest) -> AppendReceipt:
        """Obtain independent intent custody before covered source mutation."""
        request = IntentRequest.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or (
                result.transactionId != request.transactionId
                or result.bindingSha256 != request.bindingSha256
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_accounting_change(self, request: AccountingChangeIntent) -> AppendReceipt:
        """Reserve an independently durable, typed source accounting mutation."""
        request = AccountingChangeIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_child_change(self, request: ChildChangeIntent) -> AppendReceipt:
        """Reserve an independently durable, typed child-task source mutation."""
        request = ChildChangeIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_session_change(self, request: SessionChangeIntent) -> AppendReceipt:
        """Reserve an independently durable, typed session source mutation (ticket 47)."""
        request = SessionChangeIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_delivery_change(self, request: DeliveryChangeIntent) -> AppendReceipt:
        """Reserve an independently durable, typed delivery source mutation (ticket 48)."""
        request = DeliveryChangeIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_action_change(self, request: ActionChangeIntent) -> AppendReceipt:
        """Reserve the exact typed action change independently of owning SQL."""
        request = ActionChangeIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_record_removal(self, request: RecordRemovalIntent) -> AppendReceipt:
        """Retain independent removal intent before covered source deletion."""
        request = RecordRemovalIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != record_removal_transaction_id(
            profile.authorityRef, request.removalPlan.firstBoundPlan.recordRef
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or (
                result.transactionId != request.transactionId
                or result.bindingSha256 != request.bindingSha256
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_first_bound(self, request: FirstRetentionBoundIntent) -> AppendReceipt:
        """Reserve one closed first-bound plan before its owning SQL mutation."""
        request = FirstRetentionBoundIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != first_retention_transaction_id(
            profile.authorityRef, request.boundPlan.recordRef
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_received_collection(self, request: ReceivedCollectionIntent) -> AppendReceipt:
        """Reserve one immutable received plan before SQL or private-volume writes."""
        request = ReceivedCollectionIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != received_collection_transaction_id(
            profile.authorityRef, request.inputs.contentId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or (
                result.transactionId != request.transactionId
                or result.bindingSha256 != request.bindingSha256
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_file_staging(self, request: FileStagingIntent) -> AppendReceipt:
        """Pin one exact staging attempt before SQL reservation or private-volume writes."""
        request = FileStagingIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != file_staging_transaction_id(
            profile.authorityRef, request.stagingPlan.stagingId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_worker_checkpoint(
        self, request: WorkerCheckpointIntent
    ) -> ReservedWorkerCheckpoint:
        """Recover the same saved-state identity and first clocks across ambiguous replies."""
        request = WorkerCheckpointIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedWorkerCheckpoint) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.checkpoint.stable_binding() != request.requestBindingSha256
        ):
            raise ServiceFault("journal_invalid_response")
        return result

    def reserve_worker_stop(self, request: WorkerStopIntent) -> AppendReceipt:
        """Retain the exact supervisor stop outside its source SQL transaction."""
        request = WorkerStopIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, AppendReceipt) or (
            result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
            or result.phase != "intent"
        ):
            raise ServiceFault("journal_invalid_response")
        return result

    def reserve_worker_return(self, request: WorkerReturnIntent) -> AppendReceipt:
        """Retain the exact supervisor stop outside its source SQL transaction."""
        request = WorkerReturnIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, AppendReceipt) or (
            result.transactionId != request.transactionId
            or result.bindingSha256 != request.bindingSha256
            or result.phase != "intent"
        ):
            raise ServiceFault("journal_invalid_response")
        return result

    def reserve_worker_reconcile_stop(
        self, request: WorkerReconcileStopIntent
    ) -> ReservedWorkerReconciledStop:
        """Recover the first exact lost-job observation without making replacement IDs."""
        request = WorkerReconcileStopIntent.model_validate(request.model_dump())
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedWorkerReconciledStop) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.reconciliation.stable_binding() != request.stopping.stable_binding()
        ):
            raise ServiceFault("journal_invalid_response")
        return result

    def reserve_worker_session_replacement(
        self, request: WorkerSessionReplacementIntent
    ) -> ReservedWorkerSessionReplacement:
        """Pin or recover one original provider task before accepting work."""
        request = WorkerSessionReplacementIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != worker_session_transaction_id(
            profile.authorityRef, request.replacement
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedWorkerSessionReplacement) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.replacement.stable_binding() != request.requestBindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_worker_launch(self, request: WorkerLaunchIntent) -> ReservedWorkerLaunch:
        """Pin or recover one original provider task before accepting work."""
        request = WorkerLaunchIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != worker_launch_transaction_id(
            profile.authorityRef, request.launch
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedWorkerLaunch) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.launch.stable_binding() != request.requestBindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_task_acceptance(self, request: TaskAcceptanceIntent) -> ReservedTaskAcceptance:
        """Pin or recover one original provider task before accepting work."""
        request = TaskAcceptanceIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != task_acceptance_transaction_id(
            profile.authorityRef, request.acceptance
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedTaskAcceptance) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.acceptance.stable_binding() != request.requestBindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_task_reconciliation(self, request: AllocationTaskIntent) -> ReservedAllocationTask:
        """Recover the exact first source CAS and proof before changing held task authority."""
        request = AllocationTaskIntent.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != allocation_task_transaction_id(
            profile.authorityRef, request.reconciliation
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=request.model_dump())
        if not isinstance(result, ReservedAllocationTask) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.reconciliation.stable_binding() != request.requestBindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_collection_plan(self, request: CollectionPlanRequest) -> ReservedCollectionPlan:
        """Pin or recover the first plan before SQL, excluding proposal time from retry identity."""
        request = CollectionPlanRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != collection_transaction_id(
            profile.authorityRef, request.inputs.contentId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_collection_plan", collectionRequest=request.model_dump())
        if not isinstance(result, ReservedCollectionPlan) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.requestBindingSha256 != request.inputs.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        capsule = collection_capsule(request.inputs, result.collectionPlan)
        if result.intentReceipt.bindingSha256 != capsule.transition_binding():
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_derived_collection_plan(
        self, request: DerivedCollectionPlanRequest
    ) -> ReservedDerivedCollectionPlan:
        """Pin or recover the first plan before SQL, excluding proposal time from retry identity."""
        request = DerivedCollectionPlanRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != derived_collection_transaction_id(
            profile.authorityRef, request.inputs.contentId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc(
            "reserve_derived_collection_plan", collectionRequest=request.model_dump()
        )
        if not isinstance(result, ReservedDerivedCollectionPlan) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.requestBindingSha256 != request.inputs.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        capsule = derived_collection_capsule(request.inputs, result.collectionPlan)
        if result.intentReceipt.bindingSha256 != capsule.transition_binding():
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_task_derivation_plan(
        self, intent: TaskDerivationPlanIntent
    ) -> ReservedTaskDerivationPlan:
        """Pin or recover the first task-derivation plan before any source SQL.

        The source proposes the complete intent; custody accepts it only for an
        exact deterministic transaction and returns any earlier first plan instead.
        """
        intent = TaskDerivationPlanIntent.model_validate(intent.model_dump())
        profile = _profile(self.profile_file)
        if intent.transactionId != task_derivation_transaction_id(
            profile.authorityRef, intent.inputs.contentId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve", intent=intent.model_dump())
        if not isinstance(result, ReservedTaskDerivationPlan) or (
            result.intentReceipt.transactionId != intent.transactionId
            or result.requestBindingSha256 != intent.inputs.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        capsule = task_derivation_capsule(intent.inputs, result.collectionPlan)
        if result.intentReceipt.bindingSha256 != capsule.transition_binding():
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_file_collection_plan(
        self, request: FileCollectionPlanRequest
    ) -> ReservedFileCollectionPlan:
        """Recover the exact first copy plan before staging SQL and byte-copy effects."""
        request = FileCollectionPlanRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != file_collection_transaction_id(
            profile.authorityRef, request.inputs.contentId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_file_collection_plan", collectionRequest=request.model_dump())
        if not isinstance(result, ReservedFileCollectionPlan) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.inputs != request.inputs
            or result.requestBindingSha256 != request.inputs.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def commit_file_collection(
        self, receipt: AppendReceipt, completion: FileCollectionCompletionCapsule
    ) -> AppendReceipt:
        """Retain verified published availability before returning any readable success."""
        receipt = AppendReceipt.model_validate(receipt.model_dump())
        completion = FileCollectionCompletionCapsule.model_validate(completion.model_dump())
        if completion.intentHash != receipt.recordHash or (
            completion.planBindingSha256 != receipt.bindingSha256
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc(
            "commit_file_collection",
            receipt=receipt.model_dump(),
            completion=completion.model_dump(),
        )
        if not isinstance(result, AppendReceipt) or (
            result.phase != "commit"
            or result.transactionId != receipt.transactionId
            or result.bindingSha256 != receipt.bindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_allocation_plan(self, request: AllocationPlanRequest) -> ReservedAllocationPlan:
        """Recover the first issuance identity before an exact source accounting mutation."""
        request = AllocationPlanRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        inputs = request.inputs
        if request.transactionId != allocation_transaction_id(
            profile.authorityRef, inputs.goalId, inputs.requesterAgentId, inputs.requestId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_allocation_plan", allocationRequest=request.model_dump())
        if not isinstance(result, ReservedAllocationPlan) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.inputs != inputs
            or result.requestBindingSha256 != inputs.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_retention_floor(self, request: RetentionFloorIntentRequest) -> AppendReceipt:
        """Retain the exact revision-scoped floor before acknowledging covered SQL changes."""
        request = RetentionFloorIntentRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != retention_floor_transaction_id(
            profile.authorityRef, request.capsule.operationId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_retention_floor", floorRequest=request.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "intent"
            or (
                result.transactionId != request.transactionId
                or result.bindingSha256 != request.capsule.transition_binding()
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_allocation_close(self, request: AllocationClaimCloseIntentRequest) -> AppendReceipt:
        """Retain exact first closure before releasing a definite unclaimed reservation."""
        request = AllocationClaimCloseIntentRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != allocation_close_transaction_id(
            profile.authorityRef, request.capsule.allocationId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_allocation_close", closeRequest=request.model_dump())
        if not isinstance(result, AppendReceipt) or (
            result.phase != "intent"
            or result.transactionId != request.transactionId
            or result.bindingSha256 != request.capsule.transition_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_allocation_claim(
        self, request: AllocationClaimIntentRequest
    ) -> ReservedAllocationClaim:
        """Recover the first claim plan instead of refreshing its time on retry."""
        request = AllocationClaimIntentRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != allocation_claim_transaction_id(
            profile.authorityRef, request.claim.allocationId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc("reserve_allocation_claim", claimRequest=request.model_dump())
        if not isinstance(result, ReservedAllocationClaim) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.requestBindingSha256 != request.claim.stable_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def reserve_allocation_observation(
        self, request: AllocationObservationIntentRequest
    ) -> ReservedAllocationObservation:
        """Retain one exact provider decision before SQL or held-capacity reuse."""
        request = AllocationObservationIntentRequest.model_validate(request.model_dump())
        profile = _profile(self.profile_file)
        if request.transactionId != allocation_observation_transaction_id(
            profile.authorityRef, request.observation.allocationId
        ):
            raise ServiceFault("journal_invalid_request", 400)
        result = self._rpc(
            "reserve_allocation_observation", observationRequest=request.model_dump()
        )
        if not isinstance(result, ReservedAllocationObservation) or (
            result.intentReceipt.transactionId != request.transactionId
            or result.observation != request.observation
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def commit_intent(self, receipt: AppendReceipt, capsule: TransitionCapsule) -> AppendReceipt:
        """Publish typed terminal evidence before dependent success or external effects."""
        receipt = AppendReceipt.model_validate(receipt.model_dump())
        if not isinstance(capsule, CAPSULE_TYPES):
            raise ServiceFault("journal_invalid_request", 400)
        capsule = type(capsule).model_validate(capsule.model_dump())
        result = self._rpc("commit", receipt=receipt.model_dump(), capsule=capsule.model_dump())
        if (
            not isinstance(result, AppendReceipt)
            or result.phase != "commit"
            or (
                result.transactionId != receipt.transactionId
                or result.bindingSha256 != receipt.bindingSha256
                or result.completionSha256 != authority_completion_hash(capsule)
                or result.sequence <= receipt.sequence
            )
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def read_transaction(
        self, transaction_id: str
    ) -> (
        TransactionState
        | CollectionTransactionState
        | DerivedCollectionTransactionState
        | TaskDerivationTransactionState
        | FileCollectionTransactionState
        | AllocationTransactionState
        | AllocationClaimTransactionState
        | AllocationObservationTransactionState
        | AllocationTaskTransactionState
        | WorkerSessionReplacementTransactionState
        | WorkerLaunchTransactionState
        | TaskAcceptanceTransactionState
    ):
        """Recover an existing receipt without repeating a business mutation."""
        result = self._rpc("transaction", transactionId=transaction_id)
        if (
            not isinstance(
                result,
                (
                    TransactionState,
                    CollectionTransactionState,
                    DerivedCollectionTransactionState,
                    TaskDerivationTransactionState,
                    FileCollectionTransactionState,
                    AllocationTransactionState,
                    AllocationClaimTransactionState,
                    AllocationObservationTransactionState,
                    AllocationTaskTransactionState,
                    WorkerSessionReplacementTransactionState,
                    WorkerLaunchTransactionState,
                    TaskAcceptanceTransactionState,
                ),
            )
            or result.intentReceipt.transactionId != transaction_id
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def read_open_quota(self) -> TransactionState:
        """Read this producer's own oldest open quota reservation."""
        result = self._rpc("open_quota")
        if (
            not isinstance(result, TransactionState)
            or result.accountingPlan is None
            or result.accountingPlan.family not in {"storage_usage", "publication_usage"}
            or result.terminalReceipt is not None
            or result.intentReceipt.bindingSha256
            != accounting_change_binding(result.accountingPlan)
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def read_checkpoint(self, challenge: str) -> JournalCheckpoint:
        """Challenge current custody without inferring source capture coverage."""
        result = self._rpc("checkpoint", challenge=challenge)
        if not isinstance(result, JournalCheckpoint):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def report_coverage_lost(self, scopes: Iterable[Scope]) -> CoverageState:
        """End the coverage of these scopes until the next epoch; a repeat changes nothing."""
        lost = sorted(set(scopes))
        result = self._rpc("coverage_lost", lostScopes=lost)
        if not isinstance(result, CoverageState) or set(lost) & set(result.coverageScopes):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def read_baseline_chunk(
        self, baseline_hash: str, *, offset: int = 0, limit: int = 262144
    ) -> BaselineChunk:
        """Read one authenticated bounded range; only a complete hash-joined file is a baseline."""
        result = self._rpc("baseline_chunk", baselineHash=baseline_hash, offset=offset, limit=limit)
        if not isinstance(result, BaselineChunk):
            raise ServiceFault("journal_identity_mismatch", 403)
        return result

    def iter_records(self, *, after_sequence: int = 0, limit: int = 64) -> Iterator[SignedRecord]:
        """Yield one verified page, at most limit records; never automatically drain a tail.

        Resume explicitly from the last consumed sequence. Join the previously
        validated chain and fresh independent checkpoint before using recovery
        evidence; this fragment asserts no baseline, coverage or readiness.
        """
        result = self._rpc("records", afterSequence=after_sequence, limit=limit)
        if not isinstance(result, RecordPage):
            raise ServiceFault("journal_identity_mismatch", 403)
        yield from result.records


def validate_captured_task_parent(
    parent: CapturedTaskInputParent,
    intent: SignedRecord,
    terminal: SignedRecord,
    child: JournalRecord,
) -> None:
    """Join exact immutable first input facts within one authority, stream, and epoch."""
    first, completed = intent.record, terminal.record
    planned, capsule = first.data, completed.data
    expected_id = UUID(
        bytes=hashlib.sha256(
            rfc8785.dumps(["task_input", child.authorityRef.id, f"{parent.taskId}/input"])
        ).digest()[:16],
        version=4,
    )
    if not isinstance(planned, FirstRetentionBoundIntent) or not isinstance(
        capsule, FirstRetentionBoundCapsule
    ):
        raise ValueError("journal_invalid_task_parent")
    if (
        parent.firstBoundRef != planned.boundPlan.recordRef
        or parent.firstBoundRef.recordId != str(expected_id)
        or intent.recordHash != parent.firstIntentHash
        or terminal.recordHash != parent.firstCommitHash
        or capsule.intentHash != intent.recordHash
        or capsule.boundPlan != planned.boundPlan
        or parent.inputCollectedAt != planned.boundPlan.collectedAt
        or parent.inputDeleteBy != capsule.effectiveDeleteBy
        or parent.provenanceSha256 != capsule.metadataSha256
        or first.producerServiceId != child.producerServiceId
        or first.producerKeyId != child.producerKeyId
        or first.authorityRef != child.authorityRef
        or completed.authorityRef != child.authorityRef
        or first.streamId != child.streamId
        or completed.streamId != child.streamId
        or not first.epoch <= completed.epoch <= child.epoch
        or not first.sequence < completed.sequence < child.sequence
        or not isinstance(child.data, (TaskDerivationPlanIntent, ReceivedCollectionIntent))
        or _utc_instant(capsule.boundAt) > _utc_instant(child.data.collectionPlan.collectedAt)
    ):
        raise ValueError("journal_invalid_task_parent")


def validate_record_removal_parent(
    removal: JournalRecord,
    first: SignedRecord,
    terminal: SignedRecord | None = None,
    part: RemovedRecordPart | None = None,
) -> None:
    """Join removal to exact prior first facts under the same authenticated producer."""
    parent = first.record
    if not isinstance(parent.data, FirstRetentionBoundIntent) or (
        parent.authorityRef != removal.authorityRef
        or parent.streamId != removal.streamId
        or parent.epoch > removal.epoch
        or parent.producerServiceId != removal.producerServiceId
        or parent.producerKeyId != removal.producerKeyId
        or parent.sequence >= removal.sequence
    ):
        raise ValueError("journal_invalid_record_removal_parent")
    if part is None:
        if not isinstance(removal.data, RecordRemovalIntent) or (
            removal.data.removalPlan.firstBoundPlan != parent.data.boundPlan
            or removal.data.removalPlan.firstIntentHash != first.recordHash
        ):
            raise ValueError("journal_invalid_record_removal_parent")
    elif (
        terminal is None
        or not isinstance(removal.data, RecordLocalRemovedCapsule)
        or (
            terminal.record.data != part.firstBound
            or terminal.recordHash != part.firstCommitHash
            or part.firstBound.boundPlan != parent.data.boundPlan
            or part.firstBound.intentHash != first.recordHash
            or not parent.sequence < terminal.record.sequence < removal.sequence
            or terminal.record.authorityRef != removal.authorityRef
            or terminal.record.streamId != removal.streamId
            or terminal.record.epoch > removal.epoch
            or terminal.record.producerServiceId != removal.producerServiceId
            or terminal.record.producerKeyId != removal.producerKeyId
        )
    ):
        raise ValueError("journal_invalid_record_removal_parent")
    elif removal.data.removalPlan.firstBoundPlan.recordRef.recordKind == "task_input":
        primary = removal.data.removalPlan.firstBoundPlan.recordRef
        if part.firstBound.boundPlan.recordRef != primary:
            expected = UUID(
                bytes=hashlib.sha256(
                    rfc8785.dumps(
                        ["task_input", removal.authorityRef.id, f"{primary.recordId}/input"]
                    )
                ).digest()[:16],
                version=4,
            )
            if part.firstBound.boundPlan.recordRef.recordId != str(expected):
                raise ValueError("journal_invalid_record_removal_parent")
