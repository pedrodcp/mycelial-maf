"""Retain the first original collection plan before granting SQL content storage.

Enrollment survives a process crash even if source content SQL rolls back. The
custodian pins clocks and metadata across retries; it grants no owner permission
or baseline coverage. Payload, lineage and relay commit together, and content
use stays blocked until independent terminal custody is durably acknowledged.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.origins import (
    INLINE_CONTENT_BYTES,
    ORIGIN_BYTES,
    ORIGIN_METADATA_BYTES,
    OriginStore,
    RegisteredContent,
)
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    CollectionPlanRequest,
    DeletionObligationCapsule,
    JournalClient,
    OriginalCollectionInputs,
    OriginalCollectionPlan,
    collection_capsule,
    collection_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_COLLECTIONS = 4096
COLLECTION_RELAY_BYTES = 16384


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class _Relay:
    transaction_id: UUID
    request_binding: str
    plan: OriginalCollectionPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        file = Path(path)
        profile = ClientProfile.model_validate(protected_json(file, 65536))
        digest = hashlib.sha256(rfc8785.dumps(profile.model_dump())).hexdigest()
    except OSError, ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    actual = connection.execute(
        text("SELECT kind,instance_id::text,owner_id::text FROM control.instance WHERE singleton")
    ).one()
    if (
        actual[0] != "agent"
        or (actual[0], actual[1], actual[2])
        != (store.settings.kind, store.settings.instance_id, store.settings.owner_id)
        or (profile.authorityRef.kind, profile.authorityRef.id) != (actual[0], actual[1])
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    recorded = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_collection_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if recorded is not None and recorded != digest:
        raise ServiceFault("journal_identity_mismatch", 403)
    return _Profile(file, profile, digest)


def require_collection_profile(store: ControlStore, connection: Connection) -> None:
    """Prevent a removed profile from reverting an enrolled source to legacy collection."""
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_collection_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is not None:
        _profile(store, connection)


def require_collection_publication(
    store: ControlStore, connection: Connection, content: UUID
) -> None:
    """Guard actual content consumers; expiry/removal never calls or waits on custody."""
    relay = _relay(connection, content)
    if relay is None:
        return  # Legacy content is not retrospectively claimed as captured.
    profile = _profile(store, connection).value
    verify_append_receipt(profile, relay.intent)
    if relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, relay.terminal)
    if (
        relay.intent.phase != "intent"
        or relay.intent.transactionId
        != collection_transaction_id(profile.authorityRef, str(content))
        or relay.intent.bindingSha256 != relay.plan.obligation().transition_binding()
        or relay.terminal.phase != "commit"
        or relay.terminal.transactionId != relay.intent.transactionId
        or relay.terminal.bindingSha256 != relay.intent.bindingSha256
        or relay.terminal.sequence <= relay.intent.sequence
    ):
        raise ServiceFault("journal_capture_pending")


def _metadata(
    store: ControlStore,
    artifact: UUID,
    digest: str,
    classification: str,
    allowed: bool,
    collected: str,
    expires: str,
    content_class: ContentClass,
    policy_ref: dict[str, Any],
) -> bytes:
    reference = {
        "authorityAgentId": store.settings.instance_id,
        "artifactId": str(artifact),
        "sha256": digest,
        "originalOwnerId": store.settings.owner_id,
    }
    validate_record("DataOriginRef", reference)
    retention = {
        "originalOwnerId": store.settings.owner_id,
        "collectedAt": collected,
        "deleteBy": expires,
        "classification": classification,
        "sourceRefs": [],
        "sourceDeleteBy": [],
        "originRefs": [reference],
        "policyRef": policy_ref,
    }
    validate_record("RetentionBinding", retention)
    encoded = rfc8785.dumps(
        {
            "originRef": reference,
            "retention": retention,
            "initialControlRetentionAllowed": allowed,
            "contentClass": content_class,
        }
    )
    if len(encoded) > ORIGIN_METADATA_BYTES:
        raise ServiceFault("payload_too_large", 413)
    return encoded


def _retention(connection: Connection, content_class: ContentClass) -> tuple[int, int]:
    row = connection.execute(
        text(
            "SELECT revision,CASE :class WHEN 'input' THEN input_seconds "
            "WHEN 'result' THEN result_seconds ELSE knowledge_seconds END "
            "FROM control.retention_policy WHERE singleton"
        ),
        {"class": content_class},
    ).one()
    return int(row[0]), int(row[1])


def _relay(connection: Connection, content: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT transaction_id,request_binding_sha256,collection_plan,intent_receipt,"
                "terminal_receipt FROM control.recovery_collection_outbox WHERE content_id=:id"
            ),
            {"id": content},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        plan = OriginalCollectionPlan.model_validate(row["collection_plan"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if plan.contentId != str(content) or intent.transactionId != str(row["transaction_id"]):
            raise ValueError
        return _Relay(row["transaction_id"], row["request_binding_sha256"], plan, intent, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def completed_collection_obligation(
    store: ControlStore, client: JournalClient, obligation: DeletionObligationCapsule
) -> AppendReceipt | None:
    """Verify an exact already-published first obligation without appending a duplicate.

    A changed bound needs its own observation, and a pending first collection is
    not completed here. This only verifies an existing fact; it grants no content
    permission and never holds source locks while contacting independent custody.
    """
    try:
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            _profile(store, connection)
            relay = _relay(connection, UUID(obligation.contentId))
        if (
            relay is None
            or relay.terminal is None
            or obligation.transition_binding() != relay.plan.obligation().transition_binding()
        ):
            return None
        terminal = client.commit_intent(
            relay.intent, obligation.model_copy(update={"intentHash": relay.intent.recordHash})
        )
        if terminal != relay.terminal:
            raise ServiceFault("journal_identity_mismatch", 403)
        return terminal
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None


class OriginalCollectionCapture:
    """Capture originals only; derivations and file/task collection retain separate seams."""

    def __init__(self, origins: OriginStore) -> None:
        """Keep collection authority and bounded pools on the existing owning store."""
        self.origins, self.store = origins, origins.store

    def _enroll(self, connection: Connection, profile: _Profile) -> None:
        exists = connection.execute(
            text("SELECT 1 FROM control.recovery_collection_enrollment WHERE singleton")
        ).scalar_one_or_none()
        if exists is None:
            instance = UUID(self.store.settings.instance_id)
            bind_quota_owner(
                connection, uuid5(instance, "original-collection-enrollment"), profile.sha256
            )
            charge(connection, 4096, 0)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_collection_enrollment "
                    "VALUES(true,:digest,'agent',:agent,:owner,:stream,:epoch,:service)"
                ),
                {
                    "digest": profile.sha256,
                    "agent": UUID(self.store.settings.instance_id),
                    "owner": UUID(str(self.store.settings.owner_id)),
                    "stream": UUID(profile.value.streamId),
                    "epoch": profile.value.epoch,
                    "service": UUID(profile.value.serviceId),
                },
            )

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        inputs: OriginalCollectionInputs,
        relay: _Relay,
        profile: _Profile,
        client: JournalClient,
    ) -> None:
        if relay.request_binding != inputs.stable_binding():
            raise ServiceFault("conflict", 409)
        publish_storage_quota(self.store, relay.transaction_id)
        capsule = collection_capsule(inputs, relay.plan, relay.intent.recordHash)
        terminal = client.commit_intent(relay.intent, capsule)
        with self.store.pools.ordinary.begin() as connection:
            self.origins._owner(connection, identity)
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_collection_outbox SET terminal_receipt=CAST(:receipt "
                    "AS jsonb) WHERE content_id=:id AND transaction_id=:transaction "
                    "AND terminal_receipt IS NULL"
                ),
                {
                    "id": artifact,
                    "transaction": relay.transaction_id,
                    "receipt": terminal.model_dump_json(),
                },
            )
            persisted = _relay(connection, artifact)
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def register(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        data: bytes,
        *,
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool,
        content_class: ContentClass,
    ) -> RegisteredContent:
        """Grant new original bytes only under the independently pinned first plan."""
        if type(data) is not bytes or len(data) > INLINE_CONTENT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        if (
            type(content_class) is not str
            or content_class not in {"input", "result", "knowledge"}
            or type(allow_minimal_control) is not bool
            or not isinstance(delete_by, datetime)
            or delete_by.tzinfo is None
            or datetime.now(UTC) >= delete_by
            or type(classification) is not str
            or not classification
            or not isinstance(artifact, UUID)
        ):
            raise ServiceFault("invalid_request", 400)
        try:
            classification_bytes = classification.encode("utf-8")
        except UnicodeError:
            raise ServiceFault("invalid_request", 400) from None
        if len(classification_bytes) > ORIGIN_METADATA_BYTES:
            raise ServiceFault("payload_too_large", 413)
        inputs = OriginalCollectionInputs.model_validate(
            {
                "originalOwnerId": self.store.settings.owner_id,
                "contentId": str(artifact),
                "contentSha256": hashlib.sha256(data).hexdigest(),
                "classificationSha256": hashlib.sha256(classification_bytes).hexdigest(),
                "contentClass": content_class,
                "allowMinimalControl": allow_minimal_control,
                "requiredDeleteBy": timestamp(delete_by),
            }
        )
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.origins._owner(connection, identity)
                profile = _profile(self.store, connection)
                policy, _ = self.origins.policy.current(connection, "policy")
                retention_revision, seconds = _retention(connection, content_class)
                prior = (
                    connection.execute(
                        text(
                            "SELECT c.metadata_sha256,p.metadata FROM control.origin_contents c "
                            "LEFT JOIN payload.origin_contents p USING(artifact_id) "
                            "WHERE c.artifact_id=:id"
                        ),
                        {"id": artifact},
                    )
                    .mappings()
                    .one_or_none()
                )
                if prior is not None and prior["metadata"] is None:
                    raise ServiceFault("content_expired", 410)
                existing = _relay(connection, artifact)
                # Enrollment alone grants no collection. Commit it before the
                # independent reservation so crash/omission cannot restart clocks.
                self._enroll(connection, profile)
                proposal = None
                if prior is None:
                    collected = datetime.now(UTC)
                    expires = min(
                        content_expiry(self.store.settings, content_class, collected, delete_by),
                        collected + timedelta(seconds=seconds),
                    )
                    encoded = _metadata(
                        self.store,
                        artifact,
                        inputs.contentSha256,
                        classification,
                        allow_minimal_control,
                        timestamp(collected),
                        timestamp(expires),
                        content_class,
                        policy["definitionRef"],
                    )
                    proposal = OriginalCollectionPlan.model_validate(
                        {
                            "contentId": str(artifact),
                            "contentSha256": inputs.contentSha256,
                            "classificationSha256": inputs.classificationSha256,
                            "contentClass": content_class,
                            "collectedAt": timestamp(collected),
                            "originalDeleteBy": inputs.requiredDeleteBy,
                            "effectiveDeleteBy": timestamp(expires),
                            "metadataSha256": hashlib.sha256(encoded).hexdigest(),
                            "policyRef": policy["definitionRef"],
                            "policyRevision": policy["revision"],
                            "retentionPolicyRevision": retention_revision,
                            "sourceIds": [],
                        }
                    )
            instance = UUID(self.store.settings.instance_id)
            publish_storage_quota(self.store, uuid5(instance, "original-collection-enrollment"))
            if prior is not None and existing is None:
                # A surviving legacy row supplies its actual old metadata. It
                # cannot acquire a fictional pre-collection independent intent.
                return self.origins._register_content(
                    identity,
                    artifact,
                    data,
                    classification=classification,
                    delete_by=delete_by,
                    allow_minimal_control=allow_minimal_control,
                    content_class=content_class,
                )
            with JournalClient(profile.path) as client:
                if existing is None:
                    if proposal is None:
                        raise ServiceFault("journal_capture_pending")
                    reserved = client.reserve_collection_plan(
                        CollectionPlanRequest(
                            transactionId=collection_transaction_id(
                                profile.value.authorityRef, str(artifact)
                            ),
                            inputs=inputs,
                            proposal=proposal,
                        )
                    )
                    if reserved.requestBindingSha256 != inputs.stable_binding():
                        raise ServiceFault("journal_identity_mismatch", 403)
                    plan, intent = reserved.collectionPlan, reserved.intentReceipt
                    encoded = _metadata(
                        self.store,
                        artifact,
                        inputs.contentSha256,
                        classification,
                        allow_minimal_control,
                        plan.collectedAt,
                        plan.effectiveDeleteBy,
                        content_class,
                        plan.model_dump(mode="json")["policyRef"],
                    )
                    if hashlib.sha256(encoded).hexdigest() != plan.metadataSha256:
                        raise ServiceFault("journal_identity_mismatch", 403)
                    with self.store.pools.ordinary.begin() as connection:
                        self.origins._owner(connection, identity)
                        if _profile(self.store, connection).sha256 != profile.sha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        current, _ = self.origins.policy.current(connection, "policy")
                        current_revision, current_seconds = _retention(connection, content_class)
                        if (
                            current["revision"] != plan.policyRevision
                            or current["definitionRef"] != plan.model_dump(mode="json")["policyRef"]
                            or current_revision != plan.retentionPolicyRevision
                        ):
                            raise ServiceFault("collection_policy_changed", 409)
                        bound = min(
                            content_expiry(
                                self.store.settings,
                                content_class,
                                datetime.fromisoformat(plan.collectedAt),
                                delete_by,
                            ),
                            datetime.fromisoformat(plan.collectedAt)
                            + timedelta(seconds=current_seconds),
                        )
                        if bound != datetime.fromisoformat(plan.effectiveDeleteBy):
                            raise ServiceFault("collection_policy_changed", 409)
                        if datetime.now(UTC) >= bound:
                            raise ServiceFault("content_expired", 410)
                        winner = _relay(connection, artifact)
                        if winner is None:
                            present = connection.execute(
                                text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                                {"id": artifact},
                            ).scalar_one_or_none()
                            if present is not None:
                                raise ServiceFault("conflict", 409)
                            if (
                                connection.execute(
                                    text("SELECT count(*) FROM control.recovery_collection_outbox")
                                ).scalar_one()
                                >= MAX_COLLECTIONS
                            ):
                                raise ServiceFault("journal_capacity_exceeded", 429)
                            bind_quota_owner(
                                connection, UUID(intent.transactionId), inputs.stable_binding()
                            )
                            charge(
                                connection,
                                ORIGIN_BYTES + COLLECTION_RELAY_BYTES,
                                len(data) + len(encoded),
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
                                {"id": artifact, "metadata": encoded.decode(), "data": data},
                            )
                            connection.execute(
                                text(
                                    "INSERT INTO control.recovery_collection_outbox "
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
            # Never return a cached pre-publication value: owner authority and
            # current lifetime may have changed while custody was unavailable.
            return self.origins.read(identity, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValidationError, ValueError, TypeError, OverflowError:
            raise ServiceFault("invalid_request", 400) from None
