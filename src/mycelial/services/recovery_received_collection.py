"""Capture received task artifacts before staging and acknowledge verified availability only.

The first proposal survives ordinary process loss before custody or receiving SQL.
Each attempt retains its own transfer metadata hash and bounded staging token.
Remote references and task-input observations grant no restored authority.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.recovery_file_collection import _file_profile
from mycelial.services.recovery_file_staging import (
    FileStagingCapture,
    ReceivedAttemptFacts,
    publish_staging,
    record_staging_end,
)
from mycelial.services.recovery_journal import (
    AppendReceipt,
    EntityRef,
    JournalClient,
    ReceivedCollectionCompletionCapsule,
    ReceivedCollectionInputs,
    ReceivedCollectionIntent,
    ReceivedCollectionPlan,
    ReceivedSourceRef,
    received_collection_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_task_derivation import TaskDerivationCapture
from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_relay, peer_publisher

if TYPE_CHECKING:
    from mycelial.services.received_artifacts import ReceivedArtifacts

# Includes bounded local removal proofs, report, publication, and shared enrollment.
RECEIVED_RELAY_BYTES = 65536
# This part pays for the removal proofs, so it stays after a reclaim.
KEPT_RELAY_BYTES = 12288
MAX_RECEIVED_COLLECTIONS = 4096


@dataclass(frozen=True)
class _Relay:
    """Retain first-plan identity and immutable actual availability independently of payloads."""

    plan: ReceivedCollectionPlan
    profile_sha256: str
    intent: AppendReceipt | None
    completion: ReceivedCollectionCompletionCapsule | None
    terminal: AppendReceipt | None


def _relay(connection: Connection, content: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text("SELECT * FROM control.recovery_received_collections WHERE content_id=:id"),
            {"id": content},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        plan = ReceivedCollectionPlan.model_validate(row["collection_plan"])
        intent = (
            AppendReceipt.model_validate(row["intent_receipt"]) if row["intent_receipt"] else None
        )
        completion = (
            ReceivedCollectionCompletionCapsule.model_validate(row["completion"])
            if row["completion"]
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"]
            else None
        )
        if (
            plan.inputs.contentId != str(content)
            or (
                intent is not None
                and (intent.phase != "intent" or intent.bindingSha256 != plan.transition_binding())
            )
            or completion is not None
            and (
                intent is None
                or completion.collectionPlan != plan
                or completion.intentHash != intent.recordHash
            )
            or terminal is not None
            and (
                intent is None
                or completion is None
                or terminal.phase != "commit"
                or terminal.transactionId != intent.transactionId
                or terminal.bindingSha256 != intent.bindingSha256
                or terminal.authorityRef != intent.authorityRef
                or terminal.streamId != intent.streamId
                or terminal.epoch != intent.epoch
                or terminal.sequence <= intent.sequence
            )
        ):
            raise ValueError
        return _Relay(plan, row["profile_sha256"], intent, completion, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(store: ControlStore, connection: Connection, relay: _Relay, *, terminal: bool) -> None:
    profile = _file_profile(store, connection)
    if (
        relay.profile_sha256 != profile.sha256
        or relay.intent is None
        or (
            relay.intent.transactionId
            != received_collection_transaction_id(
                profile.value.authorityRef, relay.plan.inputs.contentId
            )
        )
    ):
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile.value, relay.intent)
    if terminal:
        if relay.terminal is None or relay.completion is None:
            raise ServiceFault("journal_capture_pending")
        verify_append_receipt(profile.value, relay.terminal)


def require_received_publication(
    store: ControlStore, connection: Connection, content: UUID
) -> None:
    """Keep all local content, task-input, and worker reads behind actual availability proof."""
    relay = _relay(connection, content)
    if relay is not None:
        _verify(store, connection, relay, terminal=True)


def received_pending(store: ControlStore) -> bool:
    """Expose uncertain admission and unpublished availability without custody I/O."""
    if store.settings.kind != "agent":
        return False
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.recovery_received_collections WHERE "
                    "admission_xid IS NULL OR (completion IS NOT NULL AND terminal_receipt IS "
                    "NULL))"
                )
            ).scalar_one()
        )


class _ReceivedStaging(FileStagingCapture):
    """Use the installed task authority instead of owner-upload authority for received bytes."""

    def __init__(self, capture: ReceivedCollectionCapture) -> None:
        self.capture = capture
        super().__init__(capture.receiver.artifacts, None, capture.content)
        self.sender = capture.sender

    def _authorize(self, connection: Connection) -> None:
        self.capture.receiver.artifacts._lock(connection)
        self.capture.receiver._task(connection, self.capture.binding, self.capture.source_artifact)


class ReceivedCollectionCapture:
    """Pin one task/source identity before any reservation and retain bounded attempt facts."""

    def __init__(
        self,
        receiver: ReceivedArtifacts,
        binding: dict[str, Any],
        source_artifact: UUID | None,
    ) -> None:
        """Bind the installed receiver and exact offer; task validation selects the content ID."""
        self.receiver, self.store, self.binding = receiver, receiver.store, binding
        self.source_artifact = source_artifact
        self._content: UUID | None = None
        self.plan: ReceivedCollectionPlan | None = None
        self.intent: AppendReceipt | None = None
        self.staging: _ReceivedStaging | None = None

    @property
    def content(self) -> UUID:
        """Expose only the identity selected by the authenticated accepted task."""
        if self._content is None:
            raise ServiceFault("journal_capture_pending")
        return self._content

    @property
    def sender(self) -> UUID:
        """Name the agent that sent the content, whose limit pays for its relays."""
        return UUID(self.binding["senderAgentId"])

    def prepare(self, sender: dict[str, Any], maximum: int) -> None:
        """Persist the first proposal, reserve custody, and prepare one exact staging attempt."""
        from mycelial.services.received_artifacts import received_artifact_id, source_media_type

        with self.store.pools.ordinary.begin() as connection:
            self.receiver.artifacts._lock(connection)
            task, source = self.receiver._task(connection, self.binding, self.source_artifact)
            self._content = received_artifact_id(
                self.store.settings.instance_id, task["task_id"], source
            )
            prior = self.receiver._prior(connection, self.content, source)
            profile = _file_profile(self.store, connection)
            operation = UUID(
                received_collection_transaction_id(profile.value.authorityRef, str(self.content))
            )
            self.receiver._retention(
                sender,
                self.binding,
                timestamp(datetime.now(UTC)),
                datetime.fromisoformat(self.binding["deleteBy"]),
            )
            origins = sorted(sender["originRefs"], key=rfc8785.dumps)
            if len(origins) > 63:
                raise ServiceFault("payload_too_large", 413)
            inputs = ReceivedCollectionInputs(
                originalOwnerId=str(self.store.settings.owner_id),
                contentId=str(self.content),
                taskId=str(task["task_id"]),
                senderAgentId=self.binding["senderAgentId"],
                sourceRef=ReceivedSourceRef.model_validate(source),
                contentSha256=self.binding["dataSha256"],
                classificationSha256=hashlib.sha256(sender["classification"].encode()).hexdigest(),
                mediaTypeSha256=hashlib.sha256(
                    source_media_type(task["input"], source).encode()
                ).hexdigest(),
                originRefsSha256=hashlib.sha256(rfc8785.dumps(origins)).hexdigest(),
            )
            relay = _relay(connection, self.content)
            if relay is None:
                if prior is not None:
                    raise ServiceFault("received_collection_evidence_unavailable", 409)
                if (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_received_collections")
                    ).scalar_one()
                    >= MAX_RECEIVED_COLLECTIONS
                ):
                    raise ServiceFault("journal_capacity_exceeded", 429)
                observed = TaskDerivationCapture(self.receiver.artifacts.origins)._task(
                    connection, task["task_id"]
                )
                collected = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
                revision, seconds = connection.execute(
                    text(
                        "SELECT revision,input_seconds FROM control.retention_policy WHERE "
                        "singleton"
                    )
                ).one()
                policy, _ = self.receiver.artifacts.origins.policy.current(connection, "policy")
                original = min(
                    datetime.fromisoformat(self.binding["deleteBy"]),
                    datetime.fromisoformat(sender["deleteBy"]),
                    datetime.fromisoformat(task["record"]["acceptedTerms"]["completeBy"]),
                    observed.delete_by,
                    *(datetime.fromisoformat(value["deleteBy"]) for value in observed.bindings),
                )
                until = min(
                    content_expiry(self.store.settings, "input", collected, original),
                    collected + timedelta(seconds=int(seconds)),
                )
                if collected >= until:
                    raise ServiceFault("content_expired", 410)
                local = sorted(
                    {
                        value["artifactId"]
                        for value in origins
                        if value["authorityAgentId"] == self.store.settings.instance_id
                    }
                )
                plan = ReceivedCollectionPlan.model_validate(
                    {
                        "inputs": inputs.model_dump(),
                        "collectedAt": timestamp(collected),
                        "originalDeleteBy": timestamp(original),
                        "effectiveDeleteBy": timestamp(until),
                        "maximumBytes": maximum,
                        "sourceOriginRefs": origins,
                        "sourceIds": local,
                        "sourceRetentionSha256": hashlib.sha256(rfc8785.dumps(sender)).hexdigest(),
                        "taskCompleteBy": task["record"]["acceptedTerms"]["completeBy"],
                        "localPolicyRef": policy["definitionRef"],
                        "localPolicyRevision": policy["revision"],
                        "retentionPolicyRevision": int(revision),
                        "taskParent": {"taskId": str(task["task_id"]), **observed.observation()},
                    }
                )
                enrolled = connection.execute(
                    text(
                        "SELECT 1 FROM control.recovery_file_collection_enrollment WHERE singleton"
                    )
                ).scalar_one_or_none()
                bind_quota_owner(connection, operation, inputs.stable_binding())
                charge(connection, KEPT_RELAY_BYTES + (4096 if enrolled is None else 0), 0)
                # The sender caused this relay, so its own limit pays until a reclaim.
                charge_relay(
                    connection,
                    "received_collection",
                    self.content,
                    RECEIVED_RELAY_BYTES - KEPT_RELAY_BYTES,
                    publisher=peer_publisher(
                        connection, self.store.settings.instance_id, self.sender
                    ),
                )
                connection.execute(
                    text(
                        "INSERT INTO control.recovery_file_collection_enrollment "
                        "VALUES(true,:profile,:authority,:owner,:stream,:epoch,:service) "
                        "ON CONFLICT(singleton) DO NOTHING"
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
                connection.execute(
                    text(
                        "INSERT INTO "
                        "control.recovery_received_collections(content_id,profile_sha256,"
                        "collection_plan) VALUES(:id,:profile,CAST(:plan AS jsonb))"
                    ),
                    {"id": self.content, "profile": profile.sha256, "plan": plan.model_dump_json()},
                )
                relay = _relay(connection, self.content)
            if (
                relay is None
                or relay.plan.inputs != inputs
                or relay.profile_sha256 != profile.sha256
            ):
                raise ServiceFault("conflict", 409)
            self.plan = relay.plan
        if relay.intent is None:
            publish_storage_quota(self.store, operation)
            with JournalClient(profile.path) as client:
                intent = client.reserve_received_collection(
                    ReceivedCollectionIntent(
                        transactionId=str(operation),
                        bindingSha256=relay.plan.transition_binding(),
                        scopes=["deletion"],
                        entities=[EntityRef(family="registered_content", id=str(self.content))],
                        collectionPlan=relay.plan,
                    )
                )
            verify_append_receipt(profile.value, intent)
            with self.store.pools.ordinary.begin() as connection:
                self.receiver._task(connection, self.binding, self.source_artifact)
                if _file_profile(self.store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                connection.execute(
                    text(
                        "UPDATE control.recovery_received_collections SET "
                        "intent_receipt=CAST(:intent AS jsonb) "
                        "WHERE content_id=:id AND intent_receipt IS NULL"
                    ),
                    {"id": self.content, "intent": intent.model_dump_json()},
                )
                relay = _relay(connection, self.content)
        if relay is None or relay.intent is None:
            raise ServiceFault("journal_capture_pending")
        self.intent = relay.intent
        with self.store.pools.ordinary.begin() as connection:
            _verify(self.store, connection, relay, terminal=False)
            task, source = self.receiver._task(connection, self.binding, self.source_artifact)
            prior = self.receiver._prior(connection, self.content, source)
            if prior is not None and prior["state"] == "available":
                return
            until, collected = self.receiver._lifetime(
                task, self.binding, prior, datetime.now(UTC), first=self.plan.collectedAt
            )
            until = min(
                until,
                datetime.fromisoformat(self.plan.effectiveDeleteBy),
                datetime.fromisoformat(sender["deleteBy"]),
            )
            retention = self.receiver._retention(
                sender, self.binding, collected, datetime.fromisoformat(self.plan.effectiveDeleteBy)
            )
            _manifest, metadata = self.receiver._records(
                self.content,
                task,
                source,
                self.binding,
                retention,
                min(maximum, self.plan.maximumBytes),
                prior,
                datetime.fromisoformat(collected),
            )
            facts = ReceivedAttemptFacts(
                self.binding["dataSha256"],
                hashlib.sha256(rfc8785.dumps(metadata)).hexdigest(),
                "0" * 64,
                min(maximum, self.plan.maximumBytes),
                collected,
                timestamp(until),
            )
        self.staging = _ReceivedStaging(self)
        self.staging.prepare(facts, self.intent)

    def admit(
        self,
        connection: Connection,
        prior: dict[str, Any] | None,
        metadata: dict[str, Any],
        maximum: int,
        until: datetime,
    ) -> tuple[UUID, datetime]:
        """Join exact prepared attempt facts to the owning receiving transaction."""
        if self.plan is None or self.staging is None or self.staging.relay is None:
            raise ServiceFault("journal_capture_pending")
        relay = _relay(connection, self.content)
        if relay is None:
            raise ServiceFault("journal_capture_pending")
        _verify(self.store, connection, relay, terminal=False)
        stage = self.staging.relay.plan
        if stage.metadataSha256 != hashlib.sha256(rfc8785.dumps(metadata)).hexdigest() or (
            stage.sizeBytes != maximum or until > datetime.fromisoformat(stage.deleteBy)
        ):
            raise ServiceFault("collection_policy_changed", 409)
        token, due = self.staging.admit(connection, prior, until)
        connection.execute(
            text(
                "UPDATE control.recovery_received_collections SET "
                "admission_xid=pg_current_xact_id()::text "
                "WHERE content_id=:id AND admission_xid IS NULL"
            ),
            {"id": self.content},
        )
        return token, due

    def complete(
        self,
        connection: Connection,
        current: dict[str, Any],
        size: int,
        manifest: dict[str, Any],
        binding_sha256: str,
    ) -> None:
        """Record actual fsync/publish facts in the same transaction as availability SQL."""
        if (
            self.plan is None
            or self.intent is None
            or self.staging is None
            or self.staging.relay is None
        ):
            raise ServiceFault("journal_capture_pending")
        stage = self.staging.relay
        if stage.intent is None or str(current["token"]) != stage.plan.stagingId:
            raise ServiceFault("journal_capture_pending")
        record_staging_end(connection, current, "available", available_size=size)
        completion = ReceivedCollectionCompletionCapsule(
            kind="received_collection_available",
            intentHash=self.intent.recordHash,
            collectionPlan=self.plan,
            stagingId=stage.plan.stagingId,
            stagingIntentHash=stage.intent.recordHash,
            sizeBytes=size,
            metadataSha256=hashlib.sha256(rfc8785.dumps(current["origin_metadata"])).hexdigest(),
            artifactBindingSha256=binding_sha256,
            manifestSha256=hashlib.sha256(rfc8785.dumps(manifest)).hexdigest(),
            availableAt=manifest["availableAt"],
            effectiveDeleteBy=timestamp(current["delete_by"]),
        )
        connection.execute(
            text(
                "UPDATE control.recovery_received_collections SET completion=CAST(:completion "
                "AS jsonb),"
                "completion_xid=pg_current_xact_id()::text WHERE content_id=:id AND completion "
                "IS NULL"
            ),
            {"id": self.content, "completion": completion.model_dump_json()},
        )

    def publish(self) -> None:
        """Publish historical proof without granting current task or content authority."""
        publish_received(self.store, content=self.content)


def publish_received(store: ControlStore, *, content: UUID | None = None) -> None:
    """Publish at most 64 immutable availability relays after their staging terminals."""
    if store.settings.kind != "agent":
        return
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        keys = (
            connection.execute(
                text(
                    "SELECT content_id FROM control.recovery_received_collections WHERE "
                    "completion IS NOT NULL "
                    "AND terminal_receipt IS NULL AND (CAST(:id AS uuid) IS NULL OR "
                    "content_id=CAST(:id AS uuid)) "
                    "ORDER BY content_id LIMIT 64"
                ),
                {"id": content},
            )
            .scalars()
            .all()
        )
        if not keys:
            return
        profile = _file_profile(store, connection)
    for key in keys:
        publish_storage_quota(store, uuid5(key, "received-artifact-complete"))
        publish_staging(store, content=key)
        with store.pools.ordinary.begin() as connection:
            relay = _relay(connection, key)
            if relay is None or relay.intent is None or relay.completion is None:
                raise ServiceFault("journal_capture_pending")
            _verify(store, connection, relay, terminal=False)
        with JournalClient(profile.path) as client:
            terminal = client.commit_intent(relay.intent, relay.completion)
        verify_append_receipt(profile.value, terminal)
        with store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            if _file_profile(store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_received_collections SET "
                    "terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE content_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": key, "receipt": terminal.model_dump_json()},
            )
            current = _relay(connection, key)
            if current is None or current.terminal != terminal:
                raise ServiceFault("journal_capture_pending")
            _verify(store, connection, current, terminal=True)
