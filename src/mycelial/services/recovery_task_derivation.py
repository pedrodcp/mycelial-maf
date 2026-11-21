"""Capture task-derived inline content with an observed, explicitly uncaptured task parent.

Ticket 41, D6. The first plan binds the accepted task's observed input clocks,
delete-by values and a provenance digest before SQL, together with any explicit
captured parents. Custody retains only typed references, bounds and hashes. The
task parent stays ``parentCaptured=false`` until task-input capture exists, so
restore never reconstructs this content from the observation. Repeated owner
inputs recover the same first plan after process loss; nothing here grants new
source or recipient permission.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import timestamp
from mycelial.services.origins import (
    INLINE_CONTENT_BYTES,
    ORIGIN_BYTES,
    ORIGIN_METADATA_BYTES,
    OriginStore,
    RegisteredContent,
)
from mycelial.services.recovery_collection import (
    OriginalCollectionCapture,
    _Profile,
    _profile,
    _retention,
)
from mycelial.services.recovery_derived_collection import DerivedCollectionCapture
from mycelial.services.recovery_first_bound import BoundRecord, require_first_bound
from mycelial.services.recovery_journal import (
    AppendReceipt,
    EntityRef,
    JournalClient,
    TaskDerivationInputs,
    TaskDerivationPlan,
    TaskDerivationPlanIntent,
    task_derivation_capsule,
    task_derivation_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_records import RecordAdmission, require_record
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_TASK_DERIVATIONS = 4096
TASK_DERIVATION_RELAY_BYTES = 98304


def _provenance_bindings(provenance: Any) -> tuple[dict[str, Any], ...]:
    """Validate actual retained disclosure bindings and historical retention observations.

    Accepted tasks retain the disclosure offer binding, rather than a content
    retention binding. Both closed contracts contain the observed delete-by and
    origin references. Neither observation proves independent parent capture.
    """
    try:
        if not isinstance(provenance, dict):
            raise ValueError
        bindings: tuple[dict[str, Any], ...]
        if "request" in provenance:
            if set(provenance) != {"request", "input"}:
                raise ValueError
            bindings = (provenance["request"], provenance["input"])
        else:
            bindings = (provenance,)
        for binding in bindings:
            if not isinstance(binding, dict):
                raise ValueError
            schema = "DisclosureOfferBinding" if "transferId" in binding else "RetentionBinding"
            validate_record(schema, binding)
        return bindings
    except ValueError, KeyError, ServiceFault:
        raise ServiceFault("source_evidence_missing", 409) from None


@dataclass(frozen=True)
class _Relay:
    """Source-local outbox progress: the first plan, its intent and any terminal."""

    transaction_id: UUID
    request_binding: str
    plan: TaskDerivationPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None


@dataclass(frozen=True)
class _TaskParent:
    """Observed task input facts. Only the digest and clocks reach custody."""

    collected_at: datetime
    delete_by: datetime
    bindings: tuple[dict[str, Any], ...]
    provenance_sha256: str
    captured: BoundRecord | None = None

    def observation(self) -> dict[str, Any]:
        facts: dict[str, Any] = {
            "inputCollectedAt": timestamp(self.collected_at),
            "inputDeleteBy": timestamp(self.delete_by),
            "provenanceSha256": self.provenance_sha256,
            "provenanceDeleteBy": [binding["deleteBy"] for binding in self.bindings],
            "parentCaptured": False,
        }
        if self.captured is not None:
            first = self.captured
            if first.intent is None or first.terminal is None or first.completion is None:
                raise ServiceFault("journal_capture_pending")
            facts.update(
                parentCaptured=True,
                firstBoundRef=first.plan.recordRef.model_dump(),
                firstIntentHash=first.intent.recordHash,
                firstCommitHash=first.terminal.recordHash,
                inputCollectedAt=first.plan.collectedAt,
                inputDeleteBy=first.completion.effectiveDeleteBy,
            )
        return facts


def require_task_derivation_publication(
    store: ControlStore, connection: Connection, artifact: UUID
) -> None:
    """Keep every content consumer behind the persisted terminal barrier."""
    relay = _relay(connection, artifact)
    if relay is None:
        return
    profile = _profile(store, connection).value
    verify_append_receipt(profile, relay.intent)
    if relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, relay.terminal)
    if relay.intent.transactionId != task_derivation_transaction_id(
        profile.authorityRef, str(artifact)
    ):
        raise ServiceFault("journal_capture_pending")


def _relay(connection: Connection, artifact: UUID) -> _Relay | None:
    """Load and structurally bind one outbox row; signatures are checked by callers.

    The intent must bind this content's exact plan, and any terminal must be a
    later commit for the same transaction, authority, stream and epoch. A row
    that fails these checks is refused, never treated as absent.
    """
    row = (
        connection.execute(
            text(
                "SELECT transaction_id,request_binding_sha256,collection_plan,intent_receipt,"
                "terminal_receipt FROM control.recovery_task_derivation_outbox "
                "WHERE content_id=:id"
            ),
            {"id": artifact},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        plan = TaskDerivationPlan.model_validate(row["collection_plan"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if (
            plan.contentId != str(artifact)
            or intent.transactionId != str(row["transaction_id"])
            or intent.phase != "intent"
            or intent.bindingSha256 != plan.obligation().transition_binding()
        ):
            raise ValueError
        if terminal is not None and (
            terminal.phase != "commit"
            or terminal.transactionId != intent.transactionId
            or terminal.bindingSha256 != intent.bindingSha256
            or terminal.authorityRef != intent.authorityRef
            or terminal.streamId != intent.streamId
            or terminal.epoch != intent.epoch
            or terminal.sequence <= intent.sequence
        ):
            raise ValueError
        return _Relay(row["transaction_id"], row["request_binding_sha256"], plan, intent, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


class TaskDerivationCapture:
    """Own a bounded first-plan barrier for owner bytes derived from an accepted task."""

    def __init__(self, origins: OriginStore) -> None:
        """Reuse the original collection authority/profile and existing owner storage locks."""
        self.origins, self.store = origins, origins.store

    def _task(self, connection: Connection, task: UUID) -> _TaskParent:
        """Read the accepted task's retained input bound; a peer assertion cannot supply it."""
        row = (
            connection.execute(
                text(
                    "SELECT t.input_delete_by,t.input_collected_at,p.provenance "
                    "FROM control.work_tasks t "
                    "JOIN payload.work_tasks p USING(task_id) WHERE task_id=:task"
                ),
                {"task": task},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        if row["input_collected_at"] is None or row["input_delete_by"] is None:
            raise ServiceFault("source_evidence_missing", 409)
        provenance = row["provenance"]
        bindings = _provenance_bindings(provenance)
        require_record(self.store, connection, "task_input", str(task))
        require_record(self.store, connection, "task_input", f"{task}/input")
        part = RecordAdmission("task_input", f"{task}/input", "0" * 64)
        captured = require_first_bound(
            self.store, connection, "task_input", part.identifier(self.store)
        )
        provenance_sha256 = hashlib.sha256(rfc8785.dumps(provenance)).hexdigest()
        if captured is not None and (
            captured.completion is None or captured.completion.metadataSha256 != provenance_sha256
        ):
            raise ServiceFault("source_evidence_missing", 409)
        return _TaskParent(
            row["input_collected_at"],
            row["input_delete_by"],
            bindings,
            provenance_sha256,
            captured,
        )

    def _bounds(self, task: _TaskParent) -> list[datetime]:
        """Every observed task bound the child may never outlive."""
        return [
            content_expiry(self.store.settings, "input", task.collected_at, task.delete_by),
            task.delete_by,
            *(datetime.fromisoformat(binding["deleteBy"]) for binding in task.bindings),
        ]

    def _metadata(
        self,
        connection: Connection,
        inputs: TaskDerivationInputs,
        plan: TaskDerivationPlan,
        task: _TaskParent,
        classification: str,
    ) -> bytes:
        """Build the same metadata shape as uncaptured task derivation, from pinned facts."""
        reference = {
            "authorityAgentId": self.store.settings.instance_id,
            "artifactId": inputs.contentId,
            "sha256": inputs.contentSha256,
            "originalOwnerId": self.store.settings.owner_id,
        }
        validate_record("DataOriginRef", reference)
        origins: dict[bytes, dict[str, Any]] = {}
        for binding in task.bindings:
            for origin in binding["originRefs"]:
                origins[rfc8785.dumps(origin)] = origin
        sources = [self.origins.describe(connection, UUID(value)) for value in inputs.sourceIds]
        for source in sources:
            for origin in source.retention["originRefs"]:
                origins[rfc8785.dumps(origin)] = origin
        origins[rfc8785.dumps(reference)] = reference
        if len(origins) > 64:
            raise ServiceFault("payload_too_large", 413)
        bindings = plan.model_dump(mode="json")["sourceBindings"]
        retention = {
            "originalOwnerId": self.store.settings.owner_id,
            "collectedAt": plan.collectedAt,
            "deleteBy": plan.effectiveDeleteBy,
            "classification": classification,
            "sourceRefs": [
                {
                    "ownerAgentId": source.origin_ref["authorityAgentId"],
                    "artifactId": source.origin_ref["artifactId"],
                    "sha256": source.origin_ref["sha256"],
                }
                for source in sources
            ],
            "sourceDeleteBy": [
                *(binding["deleteBy"] for binding in task.bindings),
                *(binding["effectiveDeleteBy"] for binding in bindings),
            ],
            "originRefs": list(origins.values()),
            "policyRef": plan.model_dump(mode="json")["policyRef"],
        }
        validate_record("RetentionBinding", retention)
        metadata = rfc8785.dumps(
            {
                "originRef": reference,
                "retention": retention,
                "initialControlRetentionAllowed": inputs.allowMinimalControl,
                "contentClass": inputs.contentClass,
            }
        )
        if len(metadata) > ORIGIN_METADATA_BYTES:
            raise ServiceFault("payload_too_large", 413)
        return metadata

    def _propose(
        self,
        connection: Connection,
        inputs: TaskDerivationInputs,
        task: _TaskParent,
        sources: tuple[UUID, ...],
        classification: str,
        delete_by: datetime,
        content_class: ContentClass,
    ) -> TaskDerivationPlan:
        """Compute a fresh first-plan proposal; custody keeps any earlier plan instead."""
        parents = DerivedCollectionCapture(self.origins)._parents(
            connection, sources, classification
        )
        policy, _ = self.origins.policy.current(connection, "policy")
        retention_revision, seconds = _retention(connection, content_class)
        collected = datetime.now(UTC)
        original = min(
            delete_by,
            *self._bounds(task),
            *(datetime.fromisoformat(parent["effectiveDeleteBy"]) for parent in parents),
        )
        expires = min(
            content_expiry(self.store.settings, content_class, collected, original),
            collected + timedelta(seconds=seconds),
        )
        if collected >= expires:
            raise ServiceFault("content_expired", 410)
        proposal: dict[str, Any] = {
            "contentId": inputs.contentId,
            "contentSha256": inputs.contentSha256,
            "classificationSha256": inputs.classificationSha256,
            "contentClass": content_class,
            "collectedAt": timestamp(collected),
            "originalDeleteBy": timestamp(original),
            "effectiveDeleteBy": timestamp(expires),
            "metadataSha256": "0" * 64,
            "policyRef": policy["definitionRef"],
            "policyRevision": policy["revision"],
            "retentionPolicyRevision": retention_revision,
            "sourceIds": sorted(inputs.sourceIds),
            "sourceBindings": parents,
            "taskParent": {"taskId": inputs.taskId, **task.observation()},
        }
        initial = TaskDerivationPlan.model_validate(proposal)
        encoded = self._metadata(connection, inputs, initial, task, classification)
        proposal["metadataSha256"] = hashlib.sha256(encoded).hexdigest()
        return TaskDerivationPlan.model_validate(proposal)

    def _recheck(
        self,
        connection: Connection,
        plan: TaskDerivationPlan,
        task: _TaskParent,
        sources: tuple[UUID, ...],
        classification: str,
        delete_by: datetime,
        content_class: ContentClass,
    ) -> None:
        """Deny SQL unless current parents, task, policy and bound still match the first plan."""
        parents = DerivedCollectionCapture(self.origins)._parents(
            connection, sources, classification
        )

        def stable(values: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return [
                {key: value for key, value in item.items() if key != "effectiveDeleteBy"}
                for item in values
            ]

        first = plan.model_dump(mode="json")
        observed = {"taskId": plan.taskParent.taskId, **task.observation()}
        if not plan.taskParent.parentCaptured:
            observed = {
                "taskId": plan.taskParent.taskId,
                **_TaskParent(
                    task.collected_at, task.delete_by, task.bindings, task.provenance_sha256
                ).observation(),
            }
        if stable(parents) != stable(first["sourceBindings"]) or observed != first["taskParent"]:
            raise ServiceFault("source_evidence_missing", 409)
        current, _ = self.origins.policy.current(connection, "policy")
        revision, seconds = _retention(connection, content_class)
        if (
            current["revision"] != plan.policyRevision
            or current["definitionRef"] != first["policyRef"]
            or revision != plan.retentionPolicyRevision
        ):
            raise ServiceFault("collection_policy_changed", 409)
        collected = datetime.fromisoformat(plan.collectedAt)
        current_bound = min(
            datetime.fromisoformat(plan.effectiveDeleteBy),
            content_expiry(self.store.settings, content_class, collected, delete_by),
            collected + timedelta(seconds=seconds),
            *self._bounds(task),
            *(datetime.fromisoformat(parent["effectiveDeleteBy"]) for parent in parents),
        )
        if datetime.now(UTC) >= current_bound:
            raise ServiceFault("content_expired", 410)
        if current_bound != datetime.fromisoformat(plan.effectiveDeleteBy):
            # A changed bound cannot replace the independently retained first
            # metadata. It stays uncertain rather than restarting the clock.
            raise ServiceFault("collection_policy_changed", 409)

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        inputs: TaskDerivationInputs,
        relay: _Relay,
        profile: _Profile,
        client: JournalClient,
    ) -> None:
        """Commit the exact pinned obligation in custody, then persist its terminal.

        Custody is idempotent for an identical capsule, so a retry after source
        loss recovers the same receipt instead of repeating the mutation.
        """
        if relay.request_binding != inputs.stable_binding():
            raise ServiceFault("conflict", 409)
        publish_storage_quota(self.store, relay.transaction_id)
        terminal = client.commit_intent(
            relay.intent, task_derivation_capsule(inputs, relay.plan, relay.intent.recordHash)
        )
        with self.store.pools.ordinary.begin() as connection:
            self.origins._owner(connection, identity)
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_task_derivation_outbox SET terminal_receipt="
                    "CAST(:receipt AS jsonb) WHERE content_id=:id AND transaction_id=:transaction "
                    "AND terminal_receipt IS NULL"
                ),
                {
                    "id": artifact,
                    "transaction": relay.transaction_id,
                    "receipt": terminal.model_dump_json(),
                },
            )
            saved = _relay(connection, artifact)
            if saved is None or saved.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def _insert(
        self,
        connection: Connection,
        artifact: UUID,
        data: bytes,
        metadata: bytes,
        inputs: TaskDerivationInputs,
        plan: TaskDerivationPlan,
        intent: AppendReceipt,
    ) -> _Relay:
        """Commit payload, lineage and the relay atomically, bounded by the relay budget."""
        if (
            connection.execute(
                text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                {"id": artifact},
            ).scalar_one_or_none()
            is not None
        ):
            raise ServiceFault("conflict", 409)
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_task_derivation_outbox")
            ).scalar_one()
            >= MAX_TASK_DERIVATIONS
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        bind_quota_owner(connection, UUID(intent.transactionId), inputs.stable_binding())
        charge(connection, ORIGIN_BYTES + TASK_DERIVATION_RELAY_BYTES, len(data) + len(metadata))
        connection.execute(
            text("INSERT INTO control.origin_contents VALUES(:id,:digest,:metadata,1,:allowed)"),
            {
                "id": artifact,
                "digest": inputs.contentSha256,
                "metadata": plan.metadataSha256,
                "allowed": inputs.allowMinimalControl,
            },
        )
        connection.execute(
            text("INSERT INTO payload.origin_contents VALUES(:id,CAST(:metadata AS jsonb),:data)"),
            {"id": artifact, "metadata": metadata.decode(), "data": data},
        )
        connection.execute(
            text(
                "INSERT INTO control.recovery_task_derivation_outbox "
                "VALUES(:id,:transaction,:binding,CAST(:plan AS jsonb),CAST(:intent AS jsonb),NULL)"
            ),
            {
                "id": artifact,
                "transaction": UUID(intent.transactionId),
                "binding": inputs.stable_binding(),
                "plan": plan.model_dump_json(),
                "intent": intent.model_dump_json(),
            },
        )
        return _Relay(UUID(intent.transactionId), inputs.stable_binding(), plan, intent, None)

    def register(
        self,
        identity: AuthenticatedIdentity,
        task: UUID,
        artifact: UUID,
        data: bytes,
        *,
        sources: tuple[UUID, ...],
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool,
        content_class: ContentClass,
    ) -> RegisteredContent:
        """Reserve the first plan, commit one derivation, and publish before returning bytes."""
        if type(data) is not bytes or len(data) > INLINE_CONTENT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        if (
            not isinstance(task, UUID)
            or not isinstance(artifact, UUID)
            or len(sources) > 63
            or artifact in sources
            or type(classification) is not str
            or not classification
            or type(content_class) is not str
            or content_class not in {"input", "result", "knowledge"}
            or type(allow_minimal_control) is not bool
            or not isinstance(delete_by, datetime)
            or delete_by.tzinfo is None
            or datetime.now(UTC) >= delete_by
        ):
            raise ServiceFault("invalid_request", 400)
        try:
            classification_bytes = classification.encode("utf-8")
        except UnicodeError:
            raise ServiceFault("invalid_request", 400) from None
        if len(classification_bytes) > ORIGIN_METADATA_BYTES:
            raise ServiceFault("payload_too_large", 413)
        try:
            inputs = TaskDerivationInputs.model_validate(
                {
                    "originalOwnerId": self.store.settings.owner_id,
                    "contentId": str(artifact),
                    "contentSha256": hashlib.sha256(data).hexdigest(),
                    "classificationSha256": hashlib.sha256(classification_bytes).hexdigest(),
                    "contentClass": content_class,
                    "allowMinimalControl": allow_minimal_control,
                    "requiredDeleteBy": timestamp(delete_by),
                    "taskId": str(task),
                    "sourceIds": [str(source) for source in sources],
                }
            )
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                profile = _profile(self.store, connection)
                payload_present = connection.execute(
                    text(
                        "SELECT p.metadata IS NOT NULL AS present FROM control.origin_contents c "
                        "LEFT JOIN payload.origin_contents p USING(artifact_id) "
                        "WHERE c.artifact_id=:id"
                    ),
                    {"id": artifact},
                ).scalar_one_or_none()
                if payload_present is False:
                    raise ServiceFault("content_expired", 410)
                existing = _relay(connection, artifact)
                proposal = None
                if payload_present is None:
                    # Enrollment alone grants nothing. Commit it before custody so
                    # a later profile removal cannot revert this source to legacy.
                    OriginalCollectionCapture(self.origins)._enroll(connection, profile)
                    parent = self._task(connection, task)
                    proposal = self._propose(
                        connection,
                        inputs,
                        parent,
                        sources,
                        classification,
                        delete_by,
                        content_class,
                    )
            if payload_present is not None and existing is None:
                # Surviving legacy metadata stays legacy. Never manufacture an
                # independently pre-existing intent for content already collected.
                return self.origins._register_content(
                    identity,
                    artifact,
                    data,
                    sources=sources,
                    classification=classification,
                    delete_by=delete_by,
                    allow_minimal_control=allow_minimal_control,
                    content_class=content_class,
                    task_source=task,
                )
            with JournalClient(profile.path) as client:
                if existing is None:
                    if proposal is None:
                        raise ServiceFault("journal_capture_pending")
                    capsule = task_derivation_capsule(inputs, proposal)
                    reserved = client.reserve_task_derivation_plan(
                        TaskDerivationPlanIntent(
                            transactionId=task_derivation_transaction_id(
                                profile.value.authorityRef, str(artifact)
                            ),
                            bindingSha256=capsule.transition_binding(),
                            requestBindingSha256=inputs.stable_binding(),
                            scopes=["deletion"],
                            entities=[EntityRef(family="registered_content", id=str(artifact))],
                            inputs=inputs,
                            collectionPlan=proposal,
                        )
                    )
                    plan, intent = reserved.collectionPlan, reserved.intentReceipt
                    with self.store.pools.ordinary.begin() as connection:
                        self.origins._owner(connection, identity)
                        if _profile(self.store, connection).sha256 != profile.sha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        parent = self._task(connection, task)
                        self._recheck(
                            connection,
                            plan,
                            parent,
                            sources,
                            classification,
                            delete_by,
                            content_class,
                        )
                        metadata = self._metadata(connection, inputs, plan, parent, classification)
                        if hashlib.sha256(metadata).hexdigest() != plan.metadataSha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        winner = _relay(connection, artifact)
                        existing = winner or self._insert(
                            connection, artifact, data, metadata, inputs, plan, intent
                        )
                self._publish(identity, artifact, inputs, existing, profile, client)
            return self.origins.read(identity, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValueError, TypeError, ValidationError, OverflowError:
            raise ServiceFault("invalid_request", 400) from None
