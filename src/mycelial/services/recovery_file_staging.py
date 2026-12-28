"""Capture bounded staging attempts before bytes and terminal state before fresh use.

Immutable source proposals preserve each generated token and staging deadline.
Independent intent precedes reservation SQL and private-volume writes. Cleanup
uses that existing intent without custody I/O, then stores the actual terminal
atomically with quota finalization. Unknown legacy/corrupt progress retains a
permanent local gap. Namespace removal never attests physical or remote erasure.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4, uuid5

from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.recovery_collection import _Profile
from mycelial.services.recovery_file_collection import _file_profile
from mycelial.services.recovery_journal import (
    STAGING_PLAN,
    AppendReceipt,
    EntityRef,
    FileCollectionPlan,
    FileStagingCompletionCapsule,
    FileStagingIntent,
    JournalClient,
    ReceivedStagingPlan,
    StagingPlan,
    file_staging_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge_relay, peer_publisher

if TYPE_CHECKING:
    from mycelial.services.artifacts import ArtifactStore

MAX_STAGING_ATTEMPTS = 4096
STAGING_RELAY_BYTES = 24576


@dataclass(frozen=True)
class _Relay:
    plan: StagingPlan
    previous_token: UUID | None
    profile_sha256: str
    intent: AppendReceipt | None
    admission_xid: str | None
    end_outcome: Literal["available", "failed", "abandoned"] | None
    ended_at: datetime | None
    completion: FileStagingCompletionCapsule | None
    terminal: AppendReceipt | None


def _relay(connection: Connection, staging: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text("SELECT * FROM control.recovery_file_staging WHERE staging_id=:id"),
            {"id": staging},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        plan = STAGING_PLAN.validate_python(row["staging_plan"])
        intent = (
            AppendReceipt.model_validate(row["intent_receipt"]) if row["intent_receipt"] else None
        )
        completion = (
            FileStagingCompletionCapsule.model_validate(row["completion"])
            if row["completion"] is not None
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if plan.stagingId != str(staging) or plan.contentId != str(row["content_id"]):
            raise ValueError
        if intent is not None and (
            intent.phase != "intent" or intent.bindingSha256 != plan.transition_binding()
        ):
            raise ValueError
        if completion is not None and (
            intent is None
            or completion.intentHash != intent.recordHash
            or completion.stagingPlan != plan
            or row["admission_xid"] is None
            or completion.outcome != row["end_outcome"]
            or datetime.fromisoformat(completion.outcomeObservedAt) != row["ended_at"]
        ):
            raise ValueError
        if terminal is not None and (
            intent is None
            or completion is None
            or terminal.phase != "commit"
            or terminal.transactionId != intent.transactionId
            or terminal.bindingSha256 != intent.bindingSha256
            or terminal.authorityRef != intent.authorityRef
            or terminal.streamId != intent.streamId
            or terminal.epoch != intent.epoch
            or terminal.sequence <= intent.sequence
        ):
            raise ValueError
        return _Relay(
            plan,
            row["previous_token"],
            row["profile_sha256"],
            intent,
            row["admission_xid"],
            row["end_outcome"],
            row["ended_at"],
            completion,
            terminal,
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(profile: _Profile, relay: _Relay, *, terminal: bool) -> None:
    if (
        relay.profile_sha256 != profile.sha256
        or relay.intent is None
        or (
            relay.intent.transactionId
            != file_staging_transaction_id(profile.value.authorityRef, relay.plan.stagingId)
        )
    ):
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile.value, relay.intent)
    if terminal:
        if relay.terminal is None or relay.completion is None:
            raise ServiceFault("journal_capture_pending")
        verify_append_receipt(profile.value, relay.terminal)


def require_staging_publication(store: ControlStore, connection: Connection, content: UUID) -> None:
    """Keep every file consumer behind the terminal for its actual current token."""
    token = connection.execute(
        text("SELECT token FROM control.artifacts WHERE artifact_id=:id"), {"id": content}
    ).scalar_one_or_none()
    if token is None:
        return
    relay = _relay(connection, token)
    if relay is None:
        return  # Legacy available files gain no retrospective staging claim.
    if (
        relay.plan.contentId != str(content)
        or relay.completion is None
        or (relay.completion.outcome != "available")
    ):
        raise ServiceFault("journal_capture_pending")
    _verify(_file_profile(store, connection), relay, terminal=True)


def _gap(connection: Connection) -> None:
    connection.execute(
        text("UPDATE control.recovery_file_staging_health SET capture_gap=true WHERE singleton")
    )


def observe_staging_end(
    connection: Connection,
    row: dict[str, Any],
    *,
    available: bool = False,
) -> None:
    """Persist logical failure without releasing quota or claiming namespace removal."""
    if row["state"] == "available":
        return
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_file_collection_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is None:
        return
    try:
        relay = _relay(connection, row["token"])
        if relay is None or relay.intent is None or relay.admission_xid is None:
            raise ServiceFault("journal_capture_pending")
        if relay.end_outcome is not None:
            if available and relay.end_outcome != "available":
                raise ServiceFault("journal_capture_pending")
            return
        observed = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        outcome = (
            "available"
            if available
            else ("abandoned" if observed >= min(row["due_by"], row["delete_by"]) else "failed")
        )
        connection.execute(
            text(
                "UPDATE control.recovery_file_staging SET end_outcome=:outcome,ended_at=:observed,"
                "end_xid=pg_current_xact_id()::text WHERE staging_id=:id AND end_outcome IS NULL"
            ),
            {"id": row["token"], "outcome": outcome, "observed": observed},
        )
    except ServiceFault, ValueError, TypeError, ValidationError:
        if available:
            raise ServiceFault("journal_capture_pending") from None
        _gap(connection)


def record_staging_end(
    connection: Connection,
    row: dict[str, Any],
    outcome: Literal["available", "failed", "abandoned"],
    *,
    available_size: int | None = None,
) -> None:
    """Record actual fsync/removal before owning SQL finalization, without custody I/O.

    The caller holds the storage lock. Removal callers have already unlinked and
    fsynced the namespace. A gap permits only restrictive local finalization.
    """
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_file_collection_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is None:
        return
    observe_staging_end(connection, row, available=outcome == "available")
    try:
        relay = _relay(connection, row["token"])
        if (
            relay is None
            or relay.intent is None
            or relay.admission_xid is None
            or relay.end_outcome is None
            or relay.ended_at is None
        ):
            raise ServiceFault("journal_capture_pending")
        if relay.completion is not None:
            if row["state"] == "failed" and row["reserved_bytes"] == 0:
                return
            if outcome == "available" and relay.completion.outcome == "available":
                return
            raise ServiceFault("journal_capture_pending")
        plan = relay.plan
        if (
            outcome == "available"
            and isinstance(plan, ReceivedStagingPlan)
            and (type(available_size) is not int or not 0 <= available_size <= plan.sizeBytes)
        ):
            raise ServiceFault("journal_capture_pending")
        if (
            plan.contentId != str(row["artifact_id"])
            or plan.contentSha256 != row["content_sha256"]
            or plan.artifactBindingSha256 != row["binding_sha256"]
            or plan.sizeBytes != row["size_bytes"]
            or row["reserved_bytes"] != plan.sizeBytes
        ):
            raise ServiceFault("journal_capture_pending")
        finished = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        completion = FileStagingCompletionCapsule(
            kind="file_staging_finished",
            intentHash=relay.intent.recordHash,
            stagingPlan=plan,
            outcome=relay.end_outcome,
            outcomeObservedAt=timestamp(relay.ended_at),
            finishedAt=timestamp(finished),
            effectiveDueBy=timestamp(row["due_by"]),
            effectiveDeleteBy=timestamp(row["delete_by"]),
            namespaceRemoved=outcome != "available",
            releasedBytes=(
                plan.sizeBytes - available_size
                if outcome == "available"
                and isinstance(plan, ReceivedStagingPlan)
                and available_size is not None
                else 0
                if outcome == "available"
                else row["reserved_bytes"]
            ),
        )
        connection.execute(
            text(
                "UPDATE control.recovery_file_staging SET completion=CAST(:completion AS jsonb),"
                "completion_xid=pg_current_xact_id()::text WHERE staging_id=:id "
                "AND completion IS NULL"
            ),
            {"id": row["token"], "completion": completion.model_dump_json()},
        )
    except ServiceFault, ValueError, TypeError, ValidationError:
        if outcome == "available":
            raise ServiceFault("journal_capture_pending") from None
        # Required removal still finishes with an explicit, irreversible gap.
        _gap(connection)


@dataclass(frozen=True)
class ReceivedAttemptFacts:
    """Bind one received attempt's metadata and reservation under the prior collection plan."""

    contentSha256: str
    metadataSha256: str
    artifactBindingSha256: str
    sizeBytes: int
    collectedAt: str
    effectiveDeleteBy: str


class FileStagingCapture:
    """Prepare one stable staging token outside the owning receiving transaction."""

    def __init__(
        self, artifacts: ArtifactStore, identity: AuthenticatedIdentity | None, content: UUID
    ) -> None:
        """Bind one installed owner call and its private artifact store."""
        self.artifacts, self.store, self.identity, self.content = (
            artifacts,
            artifacts.store,
            identity,
            content,
        )
        self.relay: _Relay | None = None
        # The agent that sent received content. Its limit pays for the relay.
        self.sender: UUID | None = None

    def _authorize(self, connection: Connection) -> None:
        """Require owner authority unless a task-bound installed subclass supplies its guard."""
        if self.identity is None:
            raise ServiceFault("unauthenticated", 401)
        self.artifacts.origins._owner(connection, self.identity)

    def prepare(
        self, first: FileCollectionPlan | ReceivedAttemptFacts, parent: AppendReceipt
    ) -> None:
        """Commit a bounded proposal, then independently reserve its exact plan."""
        # A new attempt depends on the actual cleanup of its predecessor.
        # Publish outside source SQL, then verify that exact prior token below.
        publish_staging(self.store, content=self.content)
        with self.store.pools.ordinary.begin() as connection:
            self._authorize(connection)
            profile = _file_profile(self.store, connection)
            verify_append_receipt(profile.value, parent)
            old = (
                connection.execute(
                    text(
                        "SELECT token,state,reserved_bytes,delete_by FROM control.artifacts "
                        "WHERE artifact_id=:id"
                    ),
                    {"id": self.content},
                )
                .mappings()
                .one_or_none()
            )
            if old is not None and (old["state"] != "failed" or old["reserved_bytes"] != 0):
                raise ServiceFault("artifact_busy", 409)
            if old is not None:
                previous_relay = _relay(connection, old["token"])
                if previous_relay is None or previous_relay.completion is None:
                    raise ServiceFault("journal_capture_pending")
                if previous_relay.completion.outcome not in {"failed", "abandoned"}:
                    raise ServiceFault("journal_capture_pending")
                _verify(profile, previous_relay, terminal=True)
            previous = old["token"] if old is not None else None
            # The proposed staging token is random until this transaction commits.
            # The predecessor identifies the retry before that token exists.
            operation = uuid5(self.content, f"mycelial:file-staging:proposal:{previous}")
            key = connection.execute(
                text(
                    "SELECT staging_id FROM control.recovery_file_staging WHERE content_id=:id "
                    "AND previous_token IS NOT DISTINCT FROM CAST(:previous AS uuid)"
                ),
                {"id": self.content, "previous": previous},
            ).scalar_one_or_none()
            if key is None:
                count = connection.execute(
                    text("SELECT count(*) FROM control.recovery_file_staging")
                ).scalar_one()
                if count >= MAX_STAGING_ATTEMPTS:
                    raise ServiceFault("journal_capacity_exceeded", 429)
                started = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
                deletion = datetime.fromisoformat(first.effectiveDeleteBy)
                if old is not None:
                    deletion = min(deletion, old["delete_by"])
                if started >= deletion:
                    raise ServiceFault("content_expired", 410)
                due = min(
                    deletion, started + timedelta(seconds=self.artifacts.limits.total_seconds)
                )
                values: dict[str, Any] = {
                    "contentId": str(self.content),
                    "stagingId": str(uuid4()),
                    "collectionIntentHash": parent.recordHash,
                    "contentSha256": first.contentSha256,
                    "metadataSha256": first.metadataSha256,
                    "artifactBindingSha256": first.artifactBindingSha256,
                    "sizeBytes": first.sizeBytes,
                    "collectedAt": first.collectedAt,
                    "startedAt": timestamp(started),
                    "dueBy": timestamp(due),
                    "deleteBy": timestamp(deletion),
                }
                if isinstance(first, ReceivedAttemptFacts):
                    values["received"] = True
                plan = STAGING_PLAN.validate_python(values)
                bind_quota_owner(connection, operation, parent.recordHash)
                key = UUID(plan.stagingId)
                charge_relay(
                    connection,
                    "file_staging",
                    key,
                    STAGING_RELAY_BYTES,
                    publisher=None
                    if self.sender is None
                    else peer_publisher(connection, self.store.settings.instance_id, self.sender),
                    admission=True,
                )
                connection.execute(
                    text(
                        "INSERT INTO control.recovery_file_staging(staging_id,content_id,"
                        "previous_token,"
                        "profile_sha256,staging_plan,due_at) VALUES(:token,:id,:previous,:profile,"
                        "CAST(:plan AS jsonb),:due)"
                    ),
                    {
                        "token": key,
                        "id": self.content,
                        "previous": previous,
                        "profile": profile.sha256,
                        "plan": plan.model_dump_json(),
                        "due": due,
                    },
                )
            relay = _relay(connection, key)
            if relay is None:
                raise ServiceFault("journal_capture_pending")
            if (
                relay.profile_sha256 != profile.sha256
                or relay.plan.collectionIntentHash != parent.recordHash
                or relay.plan.metadataSha256 != first.metadataSha256
                or relay.plan.contentSha256 != first.contentSha256
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
        if datetime.now(UTC) >= datetime.fromisoformat(relay.plan.dueBy):
            # The first attempt remains uncertain. A late caller cannot create
            # another clock from an absent reservation or expired lease.
            raise ServiceFault("journal_capture_pending")
        if relay.intent is None:
            publish_storage_quota(self.store, operation)
        with JournalClient(profile.path) as client:
            intent = client.reserve_file_staging(
                FileStagingIntent(
                    transactionId=file_staging_transaction_id(
                        profile.value.authorityRef, relay.plan.stagingId
                    ),
                    bindingSha256=relay.plan.transition_binding(),
                    scopes=["deletion"],
                    entities=[EntityRef(family="registered_content", id=str(self.content))],
                    stagingPlan=relay.plan,
                )
            )
        verify_append_receipt(profile.value, intent)
        with self.store.pools.ordinary.begin() as connection:
            self._authorize(connection)
            if _file_profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_file_staging SET "
                    "intent_receipt=CAST(:receipt AS jsonb) "
                    "WHERE staging_id=:id AND intent_receipt IS NULL"
                ),
                {"id": key, "receipt": intent.model_dump_json()},
            )
            current = _relay(connection, key)
            if current is None or current.intent != intent:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, current, terminal=False)
            self.relay = current

    def admit(
        self, connection: Connection, old: dict[str, Any] | None, deletion: datetime
    ) -> tuple[UUID, datetime]:
        """Recheck the prior source token and mark admission in the receiving SQL transaction."""
        relay = self.relay
        if relay is None:
            raise ServiceFault("journal_capture_pending")
        _verify(_file_profile(self.store, connection), relay, terminal=False)
        if (old["token"] if old is not None else None) != relay.previous_token:
            raise ServiceFault("conflict", 409)
        due = min(datetime.fromisoformat(relay.plan.dueBy), deletion)
        if datetime.now(UTC) >= due:
            raise ServiceFault("artifact_expired", 410)
        token = UUID(relay.plan.stagingId)
        changed = connection.execute(
            text(
                "UPDATE control.recovery_file_staging SET admission_xid=pg_current_xact_id()::text "
                "WHERE staging_id=:id AND admission_xid IS NULL RETURNING staging_id"
            ),
            {"id": token},
        ).scalar_one_or_none()
        if changed != token:
            raise ServiceFault("journal_capture_pending")
        return token, due


def staging_pending(store: ControlStore) -> bool:
    """Inspect local missing terminals and gaps without custody or private-volume I/O."""
    if store.settings.kind != "agent":
        return False
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.recovery_file_staging WHERE "
                    "(completion IS NOT NULL AND terminal_receipt IS NULL) OR "
                    "(completion IS NULL AND (admission_xid IS NULL "
                    "OR end_outcome IS NOT NULL OR due_at<=clock_timestamp()))) "
                    "OR EXISTS(SELECT 1 FROM control.recovery_file_staging_health "
                    "WHERE capture_gap)"
                )
            ).scalar_one()
        )


def publish_staging(store: ControlStore, *, content: UUID | None = None) -> None:
    """Publish at most 64 immutable terminal observations outside source transactions."""
    if store.settings.kind != "agent":
        return
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        keys = (
            connection.execute(
                text(
                    "SELECT staging_id FROM control.recovery_file_staging "
                    "WHERE completion IS NOT NULL AND terminal_receipt IS NULL "
                    "AND (CAST(:id AS uuid) IS NULL OR content_id=CAST(:id AS uuid)) "
                    "ORDER BY staging_id LIMIT 64"
                ),
                {"id": str(content) if content is not None else None},
            )
            .scalars()
            .all()
        )
        if not keys:
            return
        profile = _file_profile(store, connection)
    with JournalClient(profile.path) as client:
        for key in keys:
            with store.pools.ordinary.begin() as connection:
                relay = _relay(connection, key)
            if relay is None or relay.intent is None or relay.completion is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay, terminal=False)
            terminal = client.commit_intent(relay.intent, relay.completion)
            verify_append_receipt(profile.value, terminal)
            with store.pools.ordinary.begin() as connection:
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                if _file_profile(store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                connection.execute(
                    text(
                        "UPDATE control.recovery_file_staging SET "
                        "terminal_receipt=CAST(:receipt AS jsonb) "
                        "WHERE staging_id=:id AND terminal_receipt IS NULL"
                    ),
                    {"id": key, "receipt": terminal.model_dump_json()},
                )
                current = _relay(connection, key)
                if current is None or current.terminal != terminal:
                    raise ServiceFault("journal_capture_pending")
                _verify(profile, current, terminal=True)
