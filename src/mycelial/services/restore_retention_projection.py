"""Reduce verified retention evidence without reconstructing or granting payload use.

First collection clocks/digests stay fixed. Existing local deadlines may only
shorten; revision-scoped original floors require the matching committed plan.
Removal rows require an exact independently committed obligation and observed
completion. Neither absent bytes nor that source observation refunds target
quota, proves remote erasure or enables restored authority.
"""

from __future__ import annotations

import time
from bisect import bisect_left
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from mycelial.services.recovery_journal import (
    CAPSULE_TYPES,
    CollectionPlanIntent,
    ContentConsentCapsule,
    DeletionObligationCapsule,
    DeletionRemovalCapsule,
    DerivedCollectionPlanIntent,
    FileCollectionCompletionCapsule,
    FileCollectionPlanIntent,
    FileStagingCompletionCapsule,
    FirstRetentionBoundCapsule,
    OriginalCollectionPlan,
    OriginalRetentionFloorCapsule,
    ReceivedCollectionCompletionCapsule,
    ReceivedCollectionIntent,
    RecordLocalRemovedCapsule,
    TaskDerivationPlanIntent,
)
from mycelial.services.restore_record_retention import RecordRetentionReplay
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

RETENTION_CAPSULE_TYPES = (
    FirstRetentionBoundCapsule,
    RecordLocalRemovedCapsule,
    DeletionObligationCapsule,
    DeletionRemovalCapsule,
    OriginalRetentionFloorCapsule,
    FileCollectionCompletionCapsule,
    ContentConsentCapsule,
    FileStagingCompletionCapsule,
    ReceivedCollectionCompletionCapsule,
)


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _instant(value: Any) -> datetime:
    """Compare authenticated clocks as UTC instants, preserving untouched source spelling."""
    if not isinstance(value, str):
        raise _conflict()
    try:
        instant = datetime.fromisoformat(value)
    except ValueError:
        raise _conflict() from None
    if instant.utcoffset() != timedelta(0):
        raise _conflict()
    return instant


def _same_removal(first: dict[str, Any], second: dict[str, Any]) -> bool:
    return all(
        _instant(first[key]) == _instant(second[key])
        if key in {"delete_by", "removed_at"}
        else first[key] == second[key]
        for key in second
    )


@dataclass(frozen=True)
class _FloorSeries:
    """Index suffix minima for floors covering a collection's original revision."""

    revisions: tuple[int, ...]
    seconds: tuple[int, ...]
    intent_hashes: frozenset[str]

    def minimum_seconds(self, collection_revision: int) -> int | None:
        """Find the strictest floor whose coverage includes this collection."""
        position = bisect_left(self.revisions, collection_revision)
        return self.seconds[position] if position < len(self.revisions) else None


def _floor_index(floors: list[OriginalRetentionFloorCapsule]) -> dict[str, _FloorSeries]:
    """Build once so valid bounded history does not require a floor scan per row."""
    periods: dict[str, dict[int, int]] = {}
    hashes: dict[str, set[str]] = {}
    for floor in floors:
        for rule in floor.floors:
            values = periods.setdefault(rule.contentClass, {})
            revision = floor.coveredThroughRetentionRevision
            values[revision] = min(values.get(revision, rule.maximumSeconds), rule.maximumSeconds)
            hashes.setdefault(rule.contentClass, set()).add(floor.intentHash)
    result = {}
    for content_class, values in periods.items():
        revisions = tuple(sorted(values))
        seconds = [values[revision] for revision in revisions]
        for position in range(len(seconds) - 2, -1, -1):
            seconds[position] = min(seconds[position], seconds[position + 1])
        result[content_class] = _FloorSeries(
            revisions, tuple(seconds), frozenset(hashes[content_class])
        )
    return result


class RetentionReplay:
    """Prepare bounded lineage-aware reductions before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join full-prefix plans/proofs and prepare post-baseline restrictive changes."""
        deadline = time.monotonic() + 300

        def guard() -> None:
            """Bound preparation before opening any target SQL transaction."""
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        self._bounds: dict[str, datetime] = {}
        self._removals: dict[str, dict[str, Any]] = {}
        self._new_origins: dict[str, dict[str, Any]] = {}
        self._new_ledgers: dict[str, dict[str, Any]] = {}
        self._new_files: dict[str, dict[str, Any]] = {}
        self._record_retention = RecordRetentionReplay(snapshot)
        self.deferred_count = self._record_retention.deferred_count
        records = snapshot.journal.records
        # A rolled-back intent can have the same transaction as a later committed one.
        committed = {
            signed.record.data.intentHash
            for signed in records
            if isinstance(signed.record.data, CAPSULE_TYPES)
        }
        task_contents = {
            signed.record.data.inputs.contentId
            for signed in records
            if isinstance(signed.record.data, TaskDerivationPlanIntent)
            and signed.recordHash in committed
        }
        file_completions = {
            signed.record.transactionId: signed.record.data
            for signed in records
            if signed.record.phase == "commit"
            and isinstance(signed.record.data, FileCollectionCompletionCapsule)
        }
        received_intents = {
            signed.record.transactionId: signed.record.sequence
            for signed in records
            if signed.record.phase == "intent"
            and isinstance(signed.record.data, ReceivedCollectionIntent)
        }
        received: dict[str, tuple[int, ReceivedCollectionCompletionCapsule]] = {}
        self._consents: dict[str, list[ContentConsentCapsule]] = {}
        self._staging: dict[str, FileStagingCompletionCapsule] = {}
        for signed in snapshot.suffix:
            data = signed.record.data
            if signed.record.phase != "commit":
                continue
            if isinstance(data, ContentConsentCapsule):
                self._consents.setdefault(data.contentId, []).append(data)
            elif isinstance(data, FileStagingCompletionCapsule):
                self._staging[data.stagingPlan.stagingId] = data
        plans: dict[str, OriginalCollectionPlan] = {}
        creations: dict[
            str, CollectionPlanIntent | DerivedCollectionPlanIntent | FileCollectionPlanIntent
        ] = {}
        derived_contents: set[str] = set()
        file_contents: set[str] = set()
        obligations: dict[str, list[DeletionObligationCapsule]] = {}
        bindings: dict[str, DeletionObligationCapsule] = {}
        floors = [
            signed.record.data
            for signed in snapshot.suffix
            if signed.record.phase == "commit"
            and isinstance(signed.record.data, OriginalRetentionFloorCapsule)
        ]
        removals: list[DeletionRemovalCapsule] = []
        for signed in records:
            guard()
            record, data = signed.record, signed.record.data
            # Task-derivation plans are deliberately absent: their task parent is
            # an uncaptured observation, so restore never reconstructs those rows.
            # Their committed obligations still shorten matching baseline rows.
            if (
                record.phase == "intent"
                and isinstance(
                    data,
                    (CollectionPlanIntent, DerivedCollectionPlanIntent, FileCollectionPlanIntent),
                )
                and signed.recordHash in committed
            ):
                content = data.collectionPlan.contentId
                if content in plans:
                    raise _conflict()
                plans[content] = data.collectionPlan
                if isinstance(data, DerivedCollectionPlanIntent):
                    derived_contents.add(content)
                elif isinstance(data, FileCollectionPlanIntent):
                    file_contents.add(content)
                # A delayed terminal alone cannot establish that creation SQL
                # followed the baseline. Never resurrect omitted older rows.
                if record.sequence > snapshot.baseline.baseline.manifest.headSequence:
                    creations[content] = data
            elif record.phase == "commit":
                if isinstance(data, DeletionObligationCapsule):
                    obligations.setdefault(data.contentId, []).append(data)
                    bindings[data.transition_binding()] = data
                elif isinstance(data, DeletionRemovalCapsule):
                    removals.append(data)
                elif isinstance(data, ReceivedCollectionCompletionCapsule):
                    if data.contentId in plans:
                        raise _conflict()
                    plans[data.contentId] = data.available_plan()
                    received[data.contentId] = (
                        received_intents.get(record.transactionId, 0),
                        data,
                    )
        if not (obligations or floors or removals or creations or received or self._consents):
            return

        ledgers: dict[str, dict[str, Any]] = {}
        origins: dict[str, dict[str, Any]] = {}
        files: set[str] = set()
        owner: str | None = None
        # The independently bounded file is fully consumed outside SQL. A
        # second validated pass during publication detects any file replacement.
        for family, row in snapshot.baseline.baseline.iter_records():
            guard()
            if family == "retained_contents":
                ledgers[row["content_id"]] = row
            elif family == "origin_contents":
                origins[row["artifact_id"]] = row
            elif family == "instance":
                owner = row["owner_id"]
            elif family == "artifacts":
                files.add(row["artifact_id"])

        for content, (sequence, completed) in received.items():
            guard()
            if content in ledgers:
                continue
            if (
                sequence <= snapshot.baseline.baseline.manifest.headSequence
                or content in files
                or completed.collectionPlan.inputs.originalOwnerId != owner
                or any(source not in ledgers for source in plans[content].sourceIds)
            ):
                # The first receipt started before the baseline, or its source is not
                # here. Later contents that use it cannot make source rows.
                task_contents.add(content)
                self.deferred_count += 1
                continue
            self._add_received(completed, plans[content], origins, ledgers)

        for content, intent in creations.items():
            guard()
            if any(source in task_contents for source in intent.collectionPlan.sourceIds):
                # The first facts of this parent are not in the journal.
                # Its descendants cannot manufacture recoverable source rows.
                continue
            if (
                content in origins
                or content in ledgers
                or content in files
                or intent.inputs.originalOwnerId != owner
            ):
                raise _conflict()
            creation_plan = intent.collectionPlan
            # These are the frozen first-creation SQL facts, not current
            # consent. Uncaptured later changes still prohibit fresh use.
            origin = {
                "artifact_id": content,
                "content_sha256": creation_plan.contentSha256,
                "metadata_sha256": creation_plan.metadataSha256,
                "revision": 1,
                "control_retention_allowed": intent.inputs.allowMinimalControl,
            }
            ledger = {
                "content_id": content,
                "content_class": creation_plan.contentClass,
                "collected_at": creation_plan.collectedAt,
                "delete_by": creation_plan.effectiveDeleteBy,
                "source_ids": list(creation_plan.sourceIds),
                "metadata_sha256": creation_plan.metadataSha256,
            }
            origins[content] = self._new_origins[content] = origin
            ledgers[content] = self._new_ledgers[content] = ledger
            if isinstance(intent, FileCollectionPlanIntent):
                completion = file_completions.get(intent.transactionId)
                if completion is None:
                    raise _conflict()
                # The signed completion observes availability and its full hold.
                # It omits local locator/staging/current SQL deadline fields;
                # nullable frozen control DTOs keep those unknown, never guessed.
                self._new_files[content] = {
                    "artifact_id": content,
                    "token": None,
                    "size_bytes": completion.sizeBytes,
                    "content_sha256": completion.contentSha256,
                    "binding_sha256": completion.artifactBindingSha256,
                    "state": "available",
                    "due_by": None,
                    "delete_by": None,
                    "reserved_bytes": completion.sizeBytes,
                }

        for content in self._consents:
            if content not in origins:
                self.deferred_count += len(self._consents[content])

        floor_index = _floor_index(floors)
        file_floor_index = _floor_index(
            [floor for floor in floors if floor.family == "original_and_file_collection"]
        )
        deferred_classes: set[str] = set()
        for content, row in ledgers.items():
            guard()
            own = _instant(row["delete_by"])
            collected = _instant(row["collected_at"])
            for obligation in obligations.get(content, []):
                guard()
                self._match(row, origins.get(content), obligation)
                own = min(
                    own,
                    _instant(obligation.originalDeleteBy),
                    _instant(obligation.effectiveDeleteBy),
                )
            plan = plans.get(content)
            if plan is not None:
                self._match(row, origins.get(content), plan.obligation())
            series = (file_floor_index if content in file_contents else floor_index).get(
                row["content_class"]
            )
            if series is not None:
                if plan is None:
                    # A legacy timestamp or absent local revision cannot
                    # classify a collection as predating these floors.
                    deferred_classes.add(row["content_class"])
                else:
                    seconds = series.minimum_seconds(plan.retentionPolicyRevision)
                    if seconds is not None:
                        if content in derived_contents:
                            # This floor's frozen family is original_collection.
                            # Descendants still inherit ancestor reductions.
                            deferred_classes.add(row["content_class"])
                            self._bounds[content] = own
                            continue
                        period = timedelta(seconds=seconds)
                        # Add only when it shortens a representable bound; an
                        # extreme input clock cannot overflow before min().
                        if own - collected > period:
                            own = collected + period
            self._bounds[content] = own

        own_bounds = dict(self._bounds)
        for content, row in ledgers.items():
            guard()
            # Source IDs are the frozen flat ancestry. Every known ancestor's
            # local bound constrains a descendant even after its bytes disappear.
            for source in row["source_ids"]:
                if source not in own_bounds:
                    raise _conflict()
                self._bounds[content] = min(self._bounds[content], own_bounds[source])

        for removal in removals:
            guard()
            parent_obligation = bindings.get(removal.obligationBindingSha256)
            if (
                parent_obligation is None
                or parent_obligation.contentId != removal.contentId
                or _instant(parent_obligation.effectiveDeleteBy) != _instant(removal.deleteBy)
            ):
                raise _conflict()
            row = {
                "kind": "registered_content",
                "record_key": removal.contentId,
                "delete_by": removal.deleteBy,
                "removed_at": removal.removedAt,
                "payload_bytes_reclaimed": removal.payloadBytesReclaimed,
            }
            previous = self._removals.get(removal.contentId)
            if previous is not None and not _same_removal(previous, row):
                raise _conflict()
            self._removals[removal.contentId] = row
        deferred_floors: set[str] = set()
        for content_class in deferred_classes:
            deferred_floors.update(floor_index[content_class].intent_hashes)
        self.deferred_count += len(deferred_floors) + sum(
            signed.record.phase == "commit"
            and isinstance(signed.record.data, DeletionObligationCapsule)
            and signed.record.data.contentId not in ledgers
            for signed in snapshot.suffix
        )

    def _add_received(
        self,
        completed: ReceivedCollectionCompletionCapsule,
        plan: OriginalCollectionPlan,
        origins: dict[str, dict[str, Any]],
        ledgers: dict[str, dict[str, Any]],
    ) -> None:
        """Add the first clock and the byte hold of a received copy, never its bytes."""
        content = completed.contentId
        origins[content] = self._new_origins[content] = {
            "artifact_id": content,
            "content_sha256": plan.contentSha256,
            "metadata_sha256": plan.metadataSha256,
            "revision": 1,
            # The source owner gives no control consent for a received copy.
            "control_retention_allowed": False,
        }
        ledgers[content] = self._new_ledgers[content] = {
            "content_id": content,
            "content_class": plan.contentClass,
            "collected_at": plan.collectedAt,
            "delete_by": plan.effectiveDeleteBy,
            "source_ids": list(plan.sourceIds),
            "metadata_sha256": plan.metadataSha256,
        }
        self._new_files[content] = {
            "artifact_id": content,
            "token": None,
            "size_bytes": completed.sizeBytes,
            "content_sha256": plan.contentSha256,
            "binding_sha256": completed.artifactBindingSha256,
            "state": "available",
            "due_by": None,
            "delete_by": completed.effectiveDeleteBy,
            "reserved_bytes": completed.sizeBytes,
        }

    def _consent(self, row: dict[str, Any]) -> dict[str, Any]:
        """Apply each newer consent decision; a replayed grant never opens a denial."""
        for change in sorted(
            self._consents.get(row["artifact_id"], []), key=lambda value: value.afterRevision
        ):
            if (row["content_sha256"], row["metadata_sha256"]) != (
                change.contentSha256,
                change.metadataSha256,
            ):
                raise _conflict()
            if change.afterRevision >= row["revision"]:
                row["revision"] = change.afterRevision
                if not change.allowed:
                    row["control_retention_allowed"] = False
        return row

    @staticmethod
    def _match(
        ledger: dict[str, Any], origin: dict[str, Any] | None, capsule: DeletionObligationCapsule
    ) -> None:
        """Join immutable identity/clock/ancestry before applying any restrictive delta."""
        if (
            ledger["metadata_sha256"] != capsule.metadataSha256
            or ledger["content_class"] != capsule.contentClass
            or _instant(ledger["collected_at"]) != _instant(capsule.collectedAt)
            or sorted(ledger["source_ids"]) != capsule.sourceIds
            or (
                origin is not None
                and (
                    origin["content_sha256"] != capsule.contentSha256
                    or origin["metadata_sha256"] != capsule.metadataSha256
                )
            )
        ):
            raise _conflict()

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Transform a caller-owned safe row; retain known unchanged source clock text."""
        row = self._record_retention.project(family, row)
        if family == "retained_contents" and row["content_id"] in self._bounds:
            until = self._bounds[row["content_id"]]
            if until < _instant(row["delete_by"]):
                row["delete_by"] = until.isoformat()
        elif family == "origin_contents" and row["artifact_id"] in self._consents:
            row = self._consent(row)
        elif family == "artifacts" and row["token"] in self._staging:
            # A finished staging step can only make the deadlines earlier. Its result
            # does not release the bytes here.
            step = self._staging[row["token"]]
            for column, bound in (
                ("due_by", step.effectiveDueBy),
                ("delete_by", step.effectiveDeleteBy),
            ):
                if row[column] is None or _instant(bound) < _instant(row[column]):
                    row[column] = bound
        elif family == "retention_removals" and row["kind"] == "registered_content":
            expected = self._removals.pop(row["record_key"], None)
            if expected is not None and not _same_removal(row, expected):
                raise _conflict()
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield confirmed new controls and observed proofs, never payloads or capacity."""
        for content in sorted(self._new_origins):
            yield "origin_contents", self.project("origin_contents", self._new_origins[content])
            yield "retained_contents", self.project("retained_contents", self._new_ledgers[content])
            if content in self._new_files:
                yield "artifacts", self._new_files[content]
        for content in sorted(self._removals):
            yield "retention_removals", self._removals[content]
