"""Pin owner-original file collection before staging and publish actual completion.

A receiving reservation grants no readable availability. The source attests final
completion only after checksum verification, file fsync, durable publication and
atomic availability SQL. Immutable completion survives expirable payload removal;
replaying it grants no current read and never delays required cleanup.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import timestamp
from mycelial.services.recovery_collection import _metadata, _Profile, _profile, _retention
from mycelial.services.recovery_journal import (
    AppendReceipt,
    FileCollectionCompletionCapsule,
    FileCollectionInputs,
    FileCollectionPlan,
    FileCollectionPlanRequest,
    JournalClient,
    file_collection_binding,
    file_collection_transaction_id,
    validate_file_completion,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.artifacts import ArtifactStore
    from mycelial.services.recovery_file_staging import FileStagingCapture

# Includes two local removal proofs, their publication marker, one deletion
# report, and shared deletion enrollment. Cleanup can finish at the source quota.
FILE_RELAY_BYTES = 32768
MAX_FILES = 4096


@dataclass(frozen=True)
class _Relay:
    inputs: FileCollectionInputs
    plan: FileCollectionPlan
    intent: AppendReceipt
    completion: FileCollectionCompletionCapsule | None
    terminal: AppendReceipt | None


def _file_profile(store: ControlStore, connection: Connection) -> _Profile:
    profile = _profile(store, connection)
    recorded = connection.execute(
        text(
            "SELECT profile_sha256 FROM control.recovery_file_collection_enrollment WHERE singleton"
        )
    ).scalar_one_or_none()
    if recorded is not None and recorded != profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)
    return profile


def require_file_collection_profile(store: ControlStore, connection: Connection) -> None:
    """Do not let profile removal bypass file capture after durable enrollment."""
    if (
        connection.execute(
            text("SELECT 1 FROM control.recovery_file_collection_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    ):
        _file_profile(store, connection)


def require_file_collection_publication(
    store: ControlStore, connection: Connection, artifact: UUID
) -> None:
    """Gate all content consumers without contacting custody or gating cleanup."""
    from mycelial.services.recovery_file_staging import require_staging_publication

    relay = _relay(connection, artifact)
    if relay is None:
        require_staging_publication(store, connection, artifact)
        return
    profile = _file_profile(store, connection).value
    verify_append_receipt(profile, relay.intent)
    if relay.terminal is None or relay.completion is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, relay.terminal)
    if (
        relay.intent.phase != "intent"
        or relay.intent.transactionId
        != file_collection_transaction_id(profile.authorityRef, str(artifact))
        or relay.terminal.phase != "commit"
        or relay.terminal.transactionId != relay.intent.transactionId
        or relay.terminal.bindingSha256 != relay.intent.bindingSha256
        or relay.terminal.sequence <= relay.intent.sequence
    ):
        raise ServiceFault("journal_capture_pending")
    try:
        validate_file_completion(
            relay.inputs, relay.plan, relay.completion, relay.intent.recordHash
        )
    except ValueError:
        raise ServiceFault("journal_capture_pending") from None
    require_staging_publication(store, connection, artifact)


def _relay(connection: Connection, artifact: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT inputs,collection_plan,intent_receipt,completion,terminal_receipt "
                "FROM control.recovery_file_collection_outbox WHERE content_id=:id"
            ),
            {"id": artifact},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        inputs = FileCollectionInputs.model_validate(row["inputs"])
        plan = FileCollectionPlan.model_validate(row["collection_plan"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        completion = (
            FileCollectionCompletionCapsule.model_validate(row["completion"])
            if row["completion"] is not None
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if (
            plan.contentId != str(artifact)
            or file_collection_binding(inputs, plan) != intent.bindingSha256
        ):
            raise ValueError
        return _Relay(inputs, plan, intent, completion, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


class FileCollectionCapture:
    """Attach first-plan and completion custody to the existing bounded file writer."""

    def __init__(
        self,
        artifacts: ArtifactStore,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        size: int,
        digest: str,
        media_type: str,
        classification: str,
        context: dict[str, Any],
        delete_by: datetime,
        consent: bool,
        content_class: ContentClass,
    ) -> None:
        """Keep owner inputs local; custody receives only closed identities, hashes and bounds."""
        self.artifacts, self.store, self.identity = artifacts, artifacts.store, identity
        self.artifact, self.size, self.digest = artifact, size, digest
        self.media_type, self.classification, self.context = media_type, classification, context
        self.delete_by, self.consent, self.content_class = delete_by, consent, content_class
        self.plan: FileCollectionPlan | None = None
        self.intent: AppendReceipt | None = None
        self.inputs: FileCollectionInputs | None = None
        self.staging: FileStagingCapture | None = None

    def _values(
        self, collected: str, ends: str, policy: dict[str, Any]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        encoded = _metadata(
            self.store,
            self.artifact,
            self.digest,
            self.classification,
            self.consent,
            collected,
            ends,
            self.content_class,
            policy,
        )
        metadata = json.loads(encoded)
        manifest = {
            "artifactRef": {
                "ownerAgentId": self.store.settings.instance_id,
                "artifactId": str(self.artifact),
                "sha256": self.digest,
            },
            "sizeBytes": self.size,
            "contentSha256": self.digest,
            "mediaType": self.media_type,
            "context": self.context,
            "state": "receiving",
            "retention": metadata["retention"],
            "createdAt": collected,
            "revision": 1,
        }
        validate_record("ArtifactManifest", manifest)
        if len(rfc8785.dumps(manifest)) > 16384:
            raise ServiceFault("payload_too_large", 413)
        return manifest, metadata

    def _verified_values(self, plan: FileCollectionPlan) -> tuple[dict[str, Any], dict[str, Any]]:
        """Reconstruct the pinned first values and verify all three immutable hashes."""
        manifest, metadata = self._values(
            plan.collectedAt,
            plan.effectiveDeleteBy,
            plan.model_dump(mode="json")["policyRef"],
        )
        if (
            hashlib.sha256(rfc8785.dumps(metadata)).hexdigest() != plan.metadataSha256
            or hashlib.sha256(rfc8785.dumps(manifest)).hexdigest() != plan.manifestSha256
            or hashlib.sha256(rfc8785.dumps([manifest, self.consent])).hexdigest()
            != plan.artifactBindingSha256
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return manifest, metadata

    def prepare(self) -> dict[str, Any] | None:
        """Commit enrollment, then recover the first plan before any staging SQL or copy."""
        if (
            type(self.artifact) is not UUID
            or type(self.size) is not int
            or not 0 <= self.size <= self.artifacts.limits.object_bytes
            or type(self.consent) is not bool
            or not isinstance(self.delete_by, datetime)
            or self.delete_by.tzinfo is None
            or type(self.classification) is not str
            or type(self.media_type) is not str
            or type(self.content_class) is not str
            or self.content_class not in {"input", "result", "knowledge"}
        ):
            raise ServiceFault("invalid_request", 400)
        try:
            context = rfc8785.dumps(self.context)
            if len(context) > 16384:
                raise ServiceFault("payload_too_large", 413)
            self.context = json.loads(context)
            inputs = FileCollectionInputs.model_validate(
                {
                    "originalOwnerId": self.store.settings.owner_id,
                    "contentId": str(self.artifact),
                    "contentSha256": self.digest,
                    "classificationSha256": hashlib.sha256(
                        self.classification.encode()
                    ).hexdigest(),
                    "contentClass": self.content_class,
                    "allowMinimalControl": self.consent,
                    "requiredDeleteBy": timestamp(self.delete_by),
                    "sizeBytes": self.size,
                    "mediaTypeSha256": hashlib.sha256(self.media_type.encode()).hexdigest(),
                    "contextSha256": hashlib.sha256(rfc8785.dumps(self.context)).hexdigest(),
                }
            )
            self.inputs = inputs
            with self.store.pools.ordinary.begin() as connection:
                self.artifacts.origins._owner(connection, self.identity)
                profile = _file_profile(self.store, connection)
                captured = _relay(connection, self.artifact)
                if captured is not None and captured.inputs != inputs:
                    raise ServiceFault("conflict", 409)
                if (
                    connection.execute(
                        text(
                            "SELECT 1 FROM control.recovery_file_collection_enrollment "
                            "WHERE singleton"
                        )
                    ).scalar_one_or_none()
                    is None
                ):
                    instance = UUID(self.store.settings.instance_id)
                    bind_quota_owner(
                        connection, uuid5(instance, "file-collection-enrollment"), profile.sha256
                    )
                    charge(connection, 4096, 0)
                    connection.execute(
                        text(
                            "INSERT INTO control.recovery_file_collection_enrollment "
                            "VALUES(true,:profile,:authority,:owner,:stream,:epoch,:service)"
                        ),
                        {
                            "profile": profile.sha256,
                            "authority": UUID(self.store.settings.instance_id),
                            "owner": UUID(str(self.store.settings.owner_id)),
                            "stream": UUID(profile.value.streamId),
                            "epoch": profile.value.epoch,
                            "service": UUID(profile.value.serviceId),
                        },
                    )
                if captured is not None and captured.completion is not None:
                    self.plan, self.intent = captured.plan, captured.intent
                    proposal = captured.plan
                else:
                    if datetime.now(UTC) >= self.delete_by:
                        if captured is None:
                            raise ServiceFault("invalid_request", 400)
                        raise ServiceFault("content_expired", 410)
                    prior = connection.execute(
                        text("SELECT 1 FROM control.artifacts WHERE artifact_id=:id"),
                        {"id": self.artifact},
                    ).scalar_one_or_none()
                    if prior is not None and captured is None:
                        raise ServiceFault("file_collection_evidence_unavailable", 409)
                    if (
                        prior is None
                        and connection.execute(
                            text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                            {"id": self.artifact},
                        ).scalar_one_or_none()
                        is not None
                    ):
                        raise ServiceFault("conflict", 409)
                    policy, _ = self.artifacts.origins.policy.current(connection, "policy")
                    revision, seconds = _retention(connection, self.content_class)
                    collected = datetime.now(UTC)
                    ends = min(
                        content_expiry(
                            self.store.settings, self.content_class, collected, self.delete_by
                        ),
                        collected + timedelta(seconds=seconds),
                    )
                    manifest, metadata = self._values(
                        timestamp(collected), timestamp(ends), policy["definitionRef"]
                    )
                    proposal = FileCollectionPlan.model_validate(
                        {
                            "contentId": str(self.artifact),
                            "contentSha256": self.digest,
                            "classificationSha256": inputs.classificationSha256,
                            "contentClass": self.content_class,
                            "collectedAt": timestamp(collected),
                            "originalDeleteBy": inputs.requiredDeleteBy,
                            "effectiveDeleteBy": timestamp(ends),
                            "metadataSha256": hashlib.sha256(rfc8785.dumps(metadata)).hexdigest(),
                            "policyRef": policy["definitionRef"],
                            "policyRevision": policy["revision"],
                            "retentionPolicyRevision": revision,
                            "sourceIds": [],
                            "sizeBytes": self.size,
                            "mediaTypeSha256": inputs.mediaTypeSha256,
                            "contextSha256": inputs.contextSha256,
                            "manifestSha256": hashlib.sha256(rfc8785.dumps(manifest)).hexdigest(),
                            "artifactBindingSha256": hashlib.sha256(
                                rfc8785.dumps([manifest, self.consent])
                            ).hexdigest(),
                        }
                    )
            instance = UUID(self.store.settings.instance_id)
            publish_storage_quota(self.store, uuid5(instance, "file-collection-enrollment"))
            if captured is not None and captured.completion is not None:
                self.publish()
                manifest = self.artifacts.manifest(self.identity, self.artifact)
                with self.artifacts.open(self.identity, self.artifact) as retained:
                    while retained.read():
                        pass
                return manifest
            with JournalClient(profile.path) as client:
                reserved = client.reserve_file_collection_plan(
                    FileCollectionPlanRequest(
                        transactionId=file_collection_transaction_id(
                            profile.value.authorityRef, str(self.artifact)
                        ),
                        inputs=inputs,
                        proposal=proposal,
                    )
                )
            if (
                reserved.inputs != inputs
                or reserved.requestBindingSha256 != inputs.stable_binding()
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
            self.plan, self.intent = reserved.collectionPlan, reserved.intentReceipt
            self._verified_values(self.plan)
            from mycelial.services.recovery_file_staging import FileStagingCapture

            self.staging = FileStagingCapture(self.artifacts, self.identity, self.artifact)
            self.staging.prepare(self.plan, self.intent)
            return None
        except SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None
        except ValueError, TypeError, UnicodeError, ValidationError:
            raise ServiceFault("invalid_request", 400) from None

    def admission(
        self,
        connection: Connection,
        policy: dict[str, Any],
        old: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], dict[str, Any], datetime]:
        """Reconstruct the exact first hashes while retaining all stricter local floors."""
        if self.plan is None or self.intent is None or self.inputs is None:
            raise ServiceFault("journal_capture_pending")
        _file_profile(self.store, connection)
        revision, seconds = _retention(connection, self.content_class)
        if (
            policy["definitionRef"] != self.plan.model_dump(mode="json")["policyRef"]
            or policy["revision"] != self.plan.policyRevision
            or revision != self.plan.retentionPolicyRevision
        ):
            raise ServiceFault("collection_policy_changed", 409)
        collected = datetime.fromisoformat(self.plan.collectedAt)
        bound = min(
            content_expiry(self.store.settings, self.content_class, collected, self.delete_by),
            collected + timedelta(seconds=seconds),
        )
        if bound != datetime.fromisoformat(self.plan.effectiveDeleteBy):
            raise ServiceFault("collection_policy_changed", 409)
        if old is not None:
            bound = min(bound, old["delete_by"])
        if datetime.now(UTC) >= bound:
            raise ServiceFault("content_expired", 410)
        manifest, metadata = self._verified_values(self.plan)
        return manifest, metadata, bound

    def record_reservation(self, connection: Connection) -> None:
        """Retain the first plan in the same transaction as its receiving reservation."""
        if self.plan is None or self.intent is None or self.inputs is None:
            raise ServiceFault("journal_capture_pending")
        existing = _relay(connection, self.artifact)
        if existing is not None:
            if (existing.inputs, existing.plan, existing.intent) != (
                self.inputs,
                self.plan,
                self.intent,
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
            return
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_file_collection_outbox")
            ).scalar_one()
            >= MAX_FILES
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        charge(connection, FILE_RELAY_BYTES, 0)
        connection.execute(
            text(
                "INSERT INTO control.recovery_file_collection_outbox "
                "VALUES(:id,:transaction,CAST(:inputs AS jsonb),CAST(:plan AS jsonb),"
                "CAST(:intent AS jsonb),NULL,NULL)"
            ),
            {
                "id": self.artifact,
                "transaction": UUID(self.intent.transactionId),
                "inputs": self.inputs.model_dump_json(),
                "plan": self.plan.model_dump_json(),
                "intent": self.intent.model_dump_json(),
            },
        )

    def record_completion(
        self,
        connection: Connection,
        manifest: dict[str, Any],
        metadata: bytes,
    ) -> None:
        """Persist only verified fsync/publish completion atomically with availability SQL."""
        if self.plan is None or self.intent is None:
            raise ServiceFault("journal_capture_pending")
        if hashlib.sha256(metadata).hexdigest() != self.plan.metadataSha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        completion = FileCollectionCompletionCapsule.model_validate(
            {
                "kind": "file_collection_available",
                "intentHash": self.intent.recordHash,
                "planBindingSha256": self.intent.bindingSha256,
                "contentId": str(self.artifact),
                "contentSha256": self.digest,
                "sizeBytes": self.size,
                "metadataSha256": self.plan.metadataSha256,
                "artifactBindingSha256": self.plan.artifactBindingSha256,
                "manifestSha256": hashlib.sha256(rfc8785.dumps(manifest)).hexdigest(),
                "availableAt": manifest["availableAt"],
            }
        )
        connection.execute(
            text(
                "UPDATE control.recovery_file_collection_outbox "
                "SET completion=CAST(:completion AS jsonb) "
                "WHERE content_id=:id AND completion IS NULL"
            ),
            {"id": self.artifact, "completion": completion.model_dump_json()},
        )
        persisted = _relay(connection, self.artifact)
        if persisted is None or persisted.completion != completion:
            raise ServiceFault("journal_capture_pending")

    def publish(self) -> None:
        """Publish the retained completion without requiring a surviving file or payload."""
        with self.store.pools.ordinary.begin() as connection:
            self.artifacts.origins._owner(connection, self.identity)
            profile = _file_profile(self.store, connection)
            relay = _relay(connection, self.artifact)
        if relay is None or relay.completion is None:
            raise ServiceFault("journal_capture_pending")
        publish_storage_quota(self.store, uuid5(self.artifact, "artifact-complete"))
        with JournalClient(profile.path) as client:
            terminal = client.commit_file_collection(relay.intent, relay.completion)
        with self.store.pools.ordinary.begin() as connection:
            self.artifacts.origins._owner(connection, self.identity)
            _file_profile(self.store, connection)
            connection.execute(
                text(
                    "UPDATE control.recovery_file_collection_outbox "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE content_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": self.artifact, "receipt": terminal.model_dump_json()},
            )
            persisted = _relay(connection, self.artifact)
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")
        from mycelial.services.recovery_file_staging import publish_staging

        publish_staging(self.store, content=self.artifact)
