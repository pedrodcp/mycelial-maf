"""Capture derived inline content with bounded authenticated transitive provenance.

The first plan binds source identities, clocks and raw metadata fingerprint before
SQL. Repeated owner inputs recover that plan after process loss. Custody contains
only typed references, bounds and hashes; it grants no new source permission.
File parents require their independently committed availability.
Observed task-input ancestry remains quarantined during restore.
Derived-file outputs and legacy parents remain uncovered.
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
    _Profile,
    _profile,
    _retention,
)
from mycelial.services.recovery_collection import (
    _relay as original_relay,
)
from mycelial.services.recovery_file_collection import (
    _relay as file_relay,
)
from mycelial.services.recovery_file_collection import require_file_collection_publication
from mycelial.services.recovery_journal import (
    DERIVED_PLAN,
    AppendReceipt,
    DerivedCollectionInputs,
    DerivedCollectionPlanRequest,
    DerivedPlan,
    JournalClient,
    OriginalCollectionPlan,
    TransitiveDerivedCollectionPlan,
    derived_collection_capsule,
    derived_collection_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_DERIVED_COLLECTIONS = 4096
DERIVED_RELAY_BYTES = 98304


@dataclass(frozen=True)
class _Relay:
    transaction_id: UUID
    request_binding: str
    plan: DerivedPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None


def require_derived_publication(
    store: ControlStore, connection: Connection, artifact: UUID
) -> None:
    """Keep all actual content consumers behind the same persisted terminal barrier."""
    relay = _relay(connection, artifact)
    if relay is None:
        return
    profile = _profile(store, connection).value
    verify_append_receipt(profile, relay.intent)
    if relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, relay.terminal)
    if relay.intent.transactionId != derived_collection_transaction_id(
        profile.authorityRef, str(artifact)
    ):
        raise ServiceFault("journal_capture_pending")


def _relay(connection: Connection, artifact: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT transaction_id,request_binding_sha256,collection_plan,intent_receipt,"
                "terminal_receipt FROM control.recovery_derived_collection_outbox "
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
        plan = DERIVED_PLAN.validate_python(row["collection_plan"])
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


class DerivedCollectionCapture:
    """Own a bounded first-plan barrier for derived bytes with captured original parents."""

    def __init__(self, origins: OriginStore) -> None:
        """Reuse the original collection authority/profile and existing owner storage locks."""
        self.origins, self.store = origins, origins.store

    def _parents(
        self,
        connection: Connection,
        sources: tuple[UUID, ...],
        classification: str,
        *,
        transitive: bool = False,
    ) -> list[dict[str, Any]]:
        """Read current authenticated sources; portable assertions cannot create ancestry."""
        result = []
        for source in sources:
            # Provenance needs authenticated metadata and current lifetime, not
            # an inline byte value. File bytes stay behind their stream API.
            content = self.origins.describe(connection, source)
            captured = original_relay(connection, source)
            plan: OriginalCollectionPlan | None
            if captured is None and transitive:
                from mycelial.services.recovery_task_derivation import _relay as task_relay

                descendant = _relay(connection, source)
                task = task_relay(connection, source)
                candidate = descendant or task
                if candidate is not None:
                    if candidate.terminal is None:
                        raise ServiceFault("source_evidence_missing", 409)
                    plan = candidate.plan
                else:
                    from mycelial.services.recovery_received_collection import (
                        _relay as received_relay,
                    )

                    received = received_relay(connection, source)
                    if received is not None:
                        if received.completion is None or received.terminal is None:
                            raise ServiceFault("source_evidence_missing", 409)
                        plan = received.completion.available_plan()
                    else:
                        plan = None
            else:
                plan = None
            if captured is not None:
                if captured.terminal is None or captured.plan.sourceIds:
                    raise ServiceFault("source_evidence_missing", 409)
                plan = captured.plan
            elif plan is None:
                file = file_relay(connection, source)
                if file is None:
                    raise ServiceFault("source_evidence_missing", 409)
                require_file_collection_publication(self.store, connection, source)
                plan = file.plan
            if content.retention["classification"] != classification:
                raise ServiceFault("classification_conflict", 403)
            registered_metadata = connection.execute(
                text("SELECT metadata_sha256 FROM control.origin_contents WHERE artifact_id=:id"),
                {"id": source},
            ).scalar_one()
            if (
                registered_metadata != plan.metadataSha256
                or content.retention["collectedAt"] != plan.collectedAt
                or content.origin_ref["authorityAgentId"] != self.store.settings.instance_id
                or content.origin_ref["originalOwnerId"] != self.store.settings.owner_id
                or content.origin_ref["sha256"] != plan.contentSha256
            ):
                raise ServiceFault("source_evidence_missing", 409)
            result.append(
                {
                    "contentId": str(source),
                    "contentSha256": plan.contentSha256,
                    "metadataSha256": plan.metadataSha256,
                    "collectedAt": plan.collectedAt,
                    "originalDeleteBy": plan.originalDeleteBy,
                    "effectiveDeleteBy": content.retention["deleteBy"],
                }
            )
        return result

    def _ancestry(
        self,
        connection: Connection,
        sources: tuple[UUID, ...],
        classification: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Join bounded local ancestry and exact current metadata before proposing the child."""
        identifiers = set(sources)
        origins: dict[bytes, dict[str, Any]] = {}
        for source in sources:
            content = self.origins.describe(connection, source)
            local = connection.execute(
                text("SELECT source_ids FROM control.retained_contents WHERE content_id=:id"),
                {"id": source},
            ).scalar_one_or_none()
            if local is None:
                raise ServiceFault("source_evidence_missing", 409)
            identifiers.update(local)
            for origin in content.retention["originRefs"]:
                origins[rfc8785.dumps(origin)] = origin
        if len(identifiers) > 63 or len(origins) > 63:
            raise ServiceFault("payload_too_large", 413)
        parents = self._parents(
            connection, tuple(sorted(identifiers)), classification, transitive=True
        )
        return parents, [origins[key] for key in sorted(origins)]

    def _metadata(
        self, inputs: DerivedCollectionInputs, plan: DerivedPlan, classification: str
    ) -> bytes:
        bindings = plan.model_dump(mode="json")["sourceBindings"]
        reference = {
            "authorityAgentId": self.store.settings.instance_id,
            "artifactId": inputs.contentId,
            "sha256": inputs.contentSha256,
            "originalOwnerId": self.store.settings.owner_id,
        }
        parents = [
            {
                "authorityAgentId": self.store.settings.instance_id,
                "artifactId": source["contentId"],
                "sha256": source["contentSha256"],
                "originalOwnerId": self.store.settings.owner_id,
            }
            for source in bindings
        ]
        direct = set(inputs.sourceIds)
        inherited = (
            [value.model_dump() for value in plan.originRefs]
            if isinstance(plan, TransitiveDerivedCollectionPlan)
            else parents
        )
        validate_record("DataOriginRef", reference)
        retention = {
            "originalOwnerId": self.store.settings.owner_id,
            "collectedAt": plan.collectedAt,
            "deleteBy": plan.effectiveDeleteBy,
            "classification": classification,
            "sourceRefs": [
                {
                    "ownerAgentId": source["authorityAgentId"],
                    "artifactId": source["artifactId"],
                    "sha256": source["sha256"],
                }
                for source in parents
                if source["artifactId"] in direct
            ],
            "sourceDeleteBy": [
                source["effectiveDeleteBy"] for source in bindings if source["contentId"] in direct
            ],
            "originRefs": [*inherited, reference],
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

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        inputs: DerivedCollectionInputs,
        relay: _Relay,
        profile: _Profile,
        client: JournalClient,
    ) -> None:
        if relay.request_binding != inputs.stable_binding():
            raise ServiceFault("conflict", 409)
        publish_storage_quota(self.store, relay.transaction_id)
        terminal = client.commit_intent(
            relay.intent, derived_collection_capsule(inputs, relay.plan, relay.intent.recordHash)
        )
        with self.store.pools.ordinary.begin() as connection:
            self.origins._owner(connection, identity)
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_derived_collection_outbox SET terminal_receipt="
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

    def register(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        data: bytes,
        *,
        sources: tuple[UUID, ...],
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool,
        content_class: ContentClass,
    ) -> RegisteredContent:
        """Reserve first metadata, commit one derivation, and publish before returning its bytes."""
        if type(data) is not bytes or len(data) > INLINE_CONTENT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        if (
            not isinstance(artifact, UUID)
            or not 1 <= len(sources) <= 63
            or any(not isinstance(source, UUID) for source in sources)
            or len(set(sources)) != len(sources)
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
            inputs = DerivedCollectionInputs.model_validate(
                {
                    "originalOwnerId": self.store.settings.owner_id,
                    "contentId": str(artifact),
                    "contentSha256": hashlib.sha256(data).hexdigest(),
                    "classificationSha256": hashlib.sha256(classification_bytes).hexdigest(),
                    "contentClass": content_class,
                    "allowMinimalControl": allow_minimal_control,
                    "requiredDeleteBy": timestamp(delete_by),
                    "sourceIds": [str(source) for source in sources],
                }
            )
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                profile = _profile(self.store, connection)
                prior = connection.execute(
                    text(
                        "SELECT p.metadata IS NOT NULL AS present FROM control.origin_contents c "
                        "LEFT JOIN payload.origin_contents p USING(artifact_id) "
                        "WHERE c.artifact_id=:id"
                    ),
                    {"id": artifact},
                ).scalar_one_or_none()
                if prior is False:
                    raise ServiceFault("content_expired", 410)
                existing = _relay(connection, artifact)
                proposal = None
                if prior is None:
                    if (
                        connection.execute(
                            text(
                                "SELECT 1 FROM control.recovery_collection_enrollment "
                                "WHERE singleton UNION ALL SELECT 1 FROM "
                                "control.recovery_file_collection_enrollment "
                                "WHERE singleton LIMIT 1"
                            )
                        ).scalar_one_or_none()
                        is None
                    ):
                        raise ServiceFault("journal_profile_required")
                    parents, inherited = self._ancestry(connection, sources, classification)
                    extended = connection.execute(
                        text(
                            "SELECT EXISTS(SELECT 1 FROM "
                            "control.recovery_derived_collection_outbox "
                            "WHERE content_id=ANY(:ids) UNION ALL SELECT 1 FROM "
                            "control.recovery_task_derivation_outbox WHERE content_id=ANY(:ids) "
                            "UNION ALL SELECT 1 FROM control.recovery_received_collections "
                            "WHERE content_id=ANY(:ids))"
                        ),
                        {"ids": list(sources)},
                    ).scalar_one()
                    if not extended:
                        # Direct original parents keep their established wire
                        # and metadata order. New ancestry uses the additive plan.
                        parents = self._parents(connection, sources, classification)
                    policy, _ = self.origins.policy.current(connection, "policy")
                    retention_revision, seconds = _retention(connection, content_class)
                    collected = datetime.now(UTC)
                    expires = min(
                        content_expiry(self.store.settings, content_class, collected, delete_by),
                        collected + timedelta(seconds=seconds),
                        *(
                            datetime.fromisoformat(parent["effectiveDeleteBy"])
                            for parent in parents
                        ),
                    )
                    if collected >= expires:
                        raise ServiceFault("content_expired", 410)
                    proposal_data = {
                        "contentId": str(artifact),
                        "contentSha256": inputs.contentSha256,
                        "classificationSha256": inputs.classificationSha256,
                        "contentClass": content_class,
                        "collectedAt": timestamp(collected),
                        "originalDeleteBy": timestamp(
                            min(
                                delete_by,
                                *(
                                    datetime.fromisoformat(parent["effectiveDeleteBy"])
                                    for parent in parents
                                ),
                            )
                        ),
                        "effectiveDeleteBy": timestamp(expires),
                        "metadataSha256": "0" * 64,
                        "policyRef": policy["definitionRef"],
                        "policyRevision": policy["revision"],
                        "retentionPolicyRevision": retention_revision,
                        "sourceIds": sorted(parent["contentId"] for parent in parents),
                        "sourceBindings": parents,
                    }
                    if extended:
                        proposal_data.update(directSourceIds=inputs.sourceIds, originRefs=inherited)
                    initial = DERIVED_PLAN.validate_python(proposal_data)
                    encoded = self._metadata(inputs, initial, classification)
                    proposal_data["metadataSha256"] = hashlib.sha256(encoded).hexdigest()
                    proposal = DERIVED_PLAN.validate_python(proposal_data)
            if prior is not None and existing is None:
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
                )
            with JournalClient(profile.path) as client:
                if existing is None:
                    if proposal is None:
                        raise ServiceFault("journal_capture_pending")
                    reserved = client.reserve_derived_collection_plan(
                        DerivedCollectionPlanRequest(
                            transactionId=derived_collection_transaction_id(
                                profile.value.authorityRef, str(artifact)
                            ),
                            inputs=inputs,
                            proposal=proposal,
                        )
                    )
                    if reserved.requestBindingSha256 != inputs.stable_binding():
                        raise ServiceFault("journal_identity_mismatch", 403)
                    plan, intent = reserved.collectionPlan, reserved.intentReceipt
                    metadata = self._metadata(inputs, plan, classification)
                    if hashlib.sha256(metadata).hexdigest() != plan.metadataSha256:
                        raise ServiceFault("journal_identity_mismatch", 403)
                    with self.store.pools.ordinary.begin() as connection:
                        self.origins._owner(connection, identity)
                        if _profile(self.store, connection).sha256 != profile.sha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        if isinstance(plan, TransitiveDerivedCollectionPlan):
                            parents, inherited = self._ancestry(connection, sources, classification)
                            if inherited != [value.model_dump() for value in plan.originRefs]:
                                raise ServiceFault("source_evidence_missing", 409)
                        else:
                            parents = self._parents(connection, sources, classification)
                        first = plan.model_dump(mode="json")["sourceBindings"]
                        if [
                            {
                                key: value
                                for key, value in parent.items()
                                if key != "effectiveDeleteBy"
                            }
                            for parent in parents
                        ] != [
                            {
                                key: value
                                for key, value in parent.items()
                                if key != "effectiveDeleteBy"
                            }
                            for parent in first
                        ]:
                            raise ServiceFault("source_evidence_missing", 409)
                        current, _ = self.origins.policy.current(connection, "policy")
                        revision, seconds = _retention(connection, content_class)
                        if (
                            current["revision"] != plan.policyRevision
                            or current["definitionRef"] != plan.model_dump(mode="json")["policyRef"]
                            or revision != plan.retentionPolicyRevision
                        ):
                            raise ServiceFault("collection_policy_changed", 409)
                        current_bound = min(
                            datetime.fromisoformat(plan.effectiveDeleteBy),
                            content_expiry(
                                self.store.settings,
                                content_class,
                                datetime.fromisoformat(plan.collectedAt),
                                delete_by,
                            ),
                            datetime.fromisoformat(plan.collectedAt) + timedelta(seconds=seconds),
                            *(
                                datetime.fromisoformat(parent["effectiveDeleteBy"])
                                for parent in parents
                            ),
                        )
                        if datetime.now(UTC) >= current_bound:
                            raise ServiceFault("content_expired", 410)
                        if current_bound != datetime.fromisoformat(plan.effectiveDeleteBy):
                            # A changed proposed boundary cannot replace the exact
                            # independently retained first metadata. It remains
                            # uncertain rather than restarting collection clocks.
                            raise ServiceFault("collection_policy_changed", 409)
                        winner = _relay(connection, artifact)
                        if winner is None:
                            if (
                                connection.execute(
                                    text(
                                        "SELECT 1 FROM control.origin_contents "
                                        "WHERE artifact_id=:id"
                                    ),
                                    {"id": artifact},
                                ).scalar_one_or_none()
                                is not None
                            ):
                                raise ServiceFault("conflict", 409)
                            if (
                                connection.execute(
                                    text(
                                        "SELECT count(*) FROM "
                                        "control.recovery_derived_collection_outbox"
                                    )
                                ).scalar_one()
                                >= MAX_DERIVED_COLLECTIONS
                            ):
                                raise ServiceFault("journal_capacity_exceeded", 429)
                            bind_quota_owner(
                                connection, UUID(intent.transactionId), inputs.stable_binding()
                            )
                            charge(
                                connection,
                                ORIGIN_BYTES + DERIVED_RELAY_BYTES,
                                len(data) + len(metadata),
                            )
                            connection.execute(
                                text(
                                    "INSERT INTO control.origin_contents "
                                    "VALUES(:id,:digest,:metadata,1,:allowed)"
                                ),
                                {
                                    "id": artifact,
                                    "digest": inputs.contentSha256,
                                    "metadata": plan.metadataSha256,
                                    "allowed": allow_minimal_control,
                                },
                            )
                            connection.execute(
                                text(
                                    "INSERT INTO payload.origin_contents "
                                    "VALUES(:id,CAST(:metadata AS jsonb),:data)"
                                ),
                                {"id": artifact, "metadata": metadata.decode(), "data": data},
                            )
                            connection.execute(
                                text(
                                    "INSERT INTO control.recovery_derived_collection_outbox "
                                    "VALUES(:id,:transaction,:binding,CAST(:plan AS jsonb),"
                                    "CAST(:intent AS jsonb),NULL)"
                                ),
                                {
                                    "id": artifact,
                                    "transaction": UUID(intent.transactionId),
                                    "binding": inputs.stable_binding(),
                                    "plan": plan.model_dump_json(),
                                    "intent": intent.model_dump_json(),
                                },
                            )
                            existing = _Relay(
                                UUID(intent.transactionId),
                                inputs.stable_binding(),
                                plan,
                                intent,
                                None,
                            )
                        else:
                            existing = winner
                self._publish(identity, artifact, inputs, existing, profile, client)
            return self.origins.read(identity, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValueError, TypeError, ValidationError, OverflowError:
            raise ServiceFault("invalid_request", 400) from None
