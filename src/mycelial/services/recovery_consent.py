"""Capture exact owner consent revisions without delaying restrictive local denial.

The source enrolls before custody I/O. A grant needs an independently durable
intent before SQL and a verified terminal before acknowledgement or fresh use.
A custody outage still permits the authenticated owner to withdraw consent.
That path retains an irreversible local gap and publishes only a later denial
observation. It never relabels the observation as independently prior intent.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Never
from uuid import UUID, uuid5

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.origins import OriginStore
from mycelial.services.recovery_collection import OriginalCollectionCapture, _Profile
from mycelial.services.recovery_file_collection import _file_profile as _profile
from mycelial.services.recovery_journal import (
    AppendReceipt,
    AuthorityRef,
    ContentConsentCapsule,
    EntityRef,
    IntentRequest,
    JournalClient,
    consent_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_CONSENT_OPERATIONS = 4096
CONSENT_RELAY_BYTES = 12288
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 384 KiB of superseded relays is held.
MIN_RECLAIM_RELAYS = 32


@dataclass(frozen=True)
class _Relay:
    """Keep the immutable SQL transition and its independently verified publication progress."""

    transaction_id: UUID
    capsule: ContentConsentCapsule
    profile_sha256: str | None
    intent: AppendReceipt | None
    terminal: AppendReceipt | None


def _relay(connection: Connection, content: UUID, revision: int) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT * FROM control.recovery_consent_outbox "
                "WHERE content_id=:id AND before_revision=:revision"
            ),
            {"id": content, "revision": revision},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        capsule = ContentConsentCapsule.model_validate(row["capsule"])
        intent = (
            AppendReceipt.model_validate(row["intent_receipt"])
            if row["intent_receipt"] is not None
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if (
            capsule.contentId != str(content)
            or capsule.beforeRevision != revision
            or capsule.afterRevision != row["after_revision"]
            or capsule.intentHash != "0" * 64
            or capsule.transition_binding() != row["binding_sha256"]
            or row["local_gap"] != (capsule.captureMode == "observed_denial")
            or (intent is None and not row["local_gap"])
        ):
            raise ValueError
        if intent is not None and (
            intent.phase != "intent"
            or intent.transactionId != str(row["transaction_id"])
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ValueError
        if terminal is not None and (
            intent is None
            or terminal.phase != "commit"
            or terminal.transactionId != intent.transactionId
            or terminal.bindingSha256 != intent.bindingSha256
            or terminal.authorityRef != intent.authorityRef
            or terminal.streamId != intent.streamId
            or terminal.epoch != intent.epoch
            or terminal.sequence <= intent.sequence
        ):
            raise ValueError
        return _Relay(row["transaction_id"], capsule, row["profile_sha256"], intent, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(profile: _Profile, relay: _Relay, *, terminal: bool) -> None:
    if (
        relay.profile_sha256 != profile.sha256
        or relay.intent is None
        or str(relay.transaction_id)
        != consent_transaction_id(profile.value.authorityRef, relay.capsule)
    ):
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile.value, relay.intent)
    if terminal:
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        verify_append_receipt(profile.value, relay.terminal)


def require_consent_publication(
    store: ControlStore, connection: Connection, content: UUID, revision: int, allowed: bool
) -> None:
    """Do not use unpublished consent grants; local owner denial remains effective."""
    if not allowed or revision < 2:
        return
    relay = _relay(connection, content, revision - 1)
    if relay is None:
        # A pre-enrollment consent row remains historical legacy state.
        return
    if not relay.capsule.allowed or relay.capsule.captureMode != "prior_intent":
        raise ServiceFault("journal_capture_pending")
    _verify(_profile(store, connection), relay, terminal=True)


class ConsentCapture:
    """Own bounded consent relays and independent publication at the owner CAS boundary."""

    def __init__(self, origins: OriginStore) -> None:
        """Use the existing owner authorization and reserved control database pool."""
        self.origins, self.store = origins, origins.store

    def required(self, connection: Connection) -> bool:
        """Remember capture after a profile disappears or a restrictive local gap occurs."""
        if self.store.settings.recovery_journal_profile is not None:
            return True
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.recovery_collection_enrollment) "
                    "OR EXISTS(SELECT 1 FROM control.recovery_file_collection_enrollment) "
                    "OR EXISTS(SELECT 1 FROM control.recovery_consent_outbox) "
                    "OR EXISTS(SELECT 1 FROM control.recovery_consent_health WHERE capture_gap)"
                )
            ).scalar_one()
        )

    @staticmethod
    def _row(connection: Connection, content: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT artifact_id,revision,content_sha256,metadata_sha256,"
                    "control_retention_allowed FROM control.origin_contents WHERE artifact_id=:id"
                ),
                {"id": content},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("conflict", 409)
        return dict(row)

    def _room(self, connection: Connection) -> bool:
        count = connection.execute(
            text("SELECT count(*) FROM control.recovery_consent_outbox")
        ).scalar_one()
        if count >= MAX_CONSENT_OPERATIONS:
            return False
        try:
            charge(connection, CONSENT_RELAY_BYTES, 0, safety=True, admission=False)
        except ServiceFault as fault:
            if fault.code != "rate_limited":
                raise
            return False
        return True

    @staticmethod
    def _result(capsule: ContentConsentCapsule) -> dict[str, Any]:
        return {
            "artifactId": capsule.contentId,
            "revision": capsule.afterRevision,
            "allowed": capsule.allowed,
        }

    def _insert(
        self,
        connection: Connection,
        capsule: ContentConsentCapsule,
        profile: _Profile | None,
        intent: AppendReceipt | None,
    ) -> None:
        authority = (
            profile.value.authorityRef
            if profile is not None
            else AuthorityRef(kind="agent", id=self.store.settings.instance_id)
        )
        connection.execute(
            text(
                "INSERT INTO control.recovery_consent_outbox(content_id,before_revision,"
                "after_revision,transaction_id,binding_sha256,capsule,profile_sha256,"
                "intent_receipt,mutation_xid,local_gap) VALUES(:id,:before,:after,:transaction,"
                ":binding,CAST(:capsule AS jsonb),:profile,CAST(:intent AS jsonb),"
                "pg_current_xact_id()::text,:gap)"
            ),
            {
                "id": UUID(capsule.contentId),
                "before": capsule.beforeRevision,
                "after": capsule.afterRevision,
                "transaction": UUID(consent_transaction_id(authority, capsule)),
                "binding": capsule.transition_binding(),
                "capsule": capsule.model_dump_json(),
                "profile": profile.sha256 if profile is not None else None,
                "intent": intent.model_dump_json() if intent is not None else None,
                "gap": capsule.captureMode == "observed_denial",
            },
        )

    def _apply(
        self,
        identity: AuthenticatedIdentity,
        capsule: ContentConsentCapsule,
        profile: _Profile | None,
        intent: AppendReceipt | None,
    ) -> _Relay | None:
        content = UUID(capsule.contentId)
        with self.store.pools.control.begin() as connection:
            self.origins._owner(connection, identity)
            existing = _relay(connection, content, capsule.beforeRevision)
            if existing is not None:
                if existing.capsule.allowed != capsule.allowed:
                    raise ServiceFault("conflict", 409)
                return existing
            row = self._row(connection, content)
            if (
                row["revision"] != capsule.beforeRevision
                or row["control_retention_allowed"] != capsule.beforeAllowed
                or row["content_sha256"] != capsule.contentSha256
                or row["metadata_sha256"] != capsule.metadataSha256
            ):
                raise ServiceFault("conflict", 409)
            gap = capsule.captureMode == "observed_denial"
            if not gap:
                if profile is None or intent is None:
                    raise ServiceFault("journal_capture_pending")
                if _profile(self.store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                verify_append_receipt(profile.value, intent)
            bind_quota_owner(
                connection, uuid5(content, f"consent:{capsule.beforeRevision}:{capsule.allowed}")
            )
            room = self._room(connection)
            if room:
                self._insert(connection, capsule, profile, intent)
            elif not gap:
                raise ServiceFault("rate_limited", 429)
            if gap:
                # This preallocated row remains available when relay quota is
                # exhausted. Its irreversible gap cannot authorize a grant.
                connection.execute(
                    text(
                        "UPDATE control.recovery_consent_health SET capture_gap=true "
                        "WHERE singleton"
                    )
                )
            changed = connection.execute(
                text(
                    "UPDATE control.origin_contents SET control_retention_allowed=:allowed,"
                    "revision=revision+1 WHERE artifact_id=:id AND revision=:before "
                    "RETURNING revision"
                ),
                {"id": content, "before": capsule.beforeRevision, "allowed": capsule.allowed},
            ).scalar_one_or_none()
            if changed != capsule.afterRevision:
                raise ServiceFault("conflict", 409)
            return _relay(connection, content, capsule.beforeRevision)

    def _deny(
        self,
        identity: AuthenticatedIdentity,
        capsule: ContentConsentCapsule,
        profile: _Profile | None,
    ) -> Never:
        """Persist local denial without reclassifying an already committed captured operation."""
        denied = ContentConsentCapsule.model_validate(
            capsule.model_dump() | {"captureMode": "observed_denial"}
        )
        relay = self._apply(identity, denied, profile, None)
        if relay is not None and relay.capsule.captureMode == "prior_intent":
            raise ServiceFault("journal_capture_pending")
        raise ServiceFault("journal_capture_gap")

    @staticmethod
    def _reserve(
        client: JournalClient, profile: _Profile, capsule: ContentConsentCapsule
    ) -> AppendReceipt:
        intent = client.reserve_intent(
            IntentRequest(
                transactionId=consent_transaction_id(profile.value.authorityRef, capsule),
                bindingSha256=capsule.transition_binding(),
                scopes=["deletion"],
                entities=[EntityRef(family="registered_content", id=capsule.contentId)],
            )
        )
        verify_append_receipt(profile.value, intent)
        if (
            intent.phase != "intent"
            or intent.transactionId != consent_transaction_id(profile.value.authorityRef, capsule)
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        return intent

    @staticmethod
    def _replaced(connection: Connection, capsule: ContentConsentCapsule) -> bool:
        """Accept an absent grant only when a later published relay replaced it."""
        return capsule.allowed and bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.recovery_consent_outbox "
                    "WHERE content_id=:id AND before_revision>:before "
                    "AND terminal_receipt IS NOT NULL)"
                ),
                {"id": UUID(capsule.contentId), "before": capsule.beforeRevision},
            ).scalar_one()
        )

    def _publish(self, relay: _Relay, client: JournalClient, profile: _Profile) -> None:
        content, capsule = UUID(relay.capsule.contentId), relay.capsule
        if relay.intent is None:
            if capsule.captureMode != "observed_denial":
                raise ServiceFault("journal_capture_pending")
            intent = self._reserve(client, profile, capsule)
            with self.store.pools.control.begin() as connection:
                self.origins.lock(connection)
                if _profile(self.store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                connection.execute(
                    text(
                        "UPDATE control.recovery_consent_outbox SET intent_receipt=CAST(:receipt "
                        "AS jsonb),profile_sha256=:profile WHERE content_id=:id "
                        "AND before_revision=:before AND intent_receipt IS NULL"
                    ),
                    {
                        "id": content,
                        "before": capsule.beforeRevision,
                        "receipt": intent.model_dump_json(),
                        "profile": profile.sha256,
                    },
                )
                current = _relay(connection, content, capsule.beforeRevision)
                if current is None:
                    raise ServiceFault("journal_capture_pending")
                relay = current
        _verify(profile, relay, terminal=False)
        if relay.intent is None:
            raise ServiceFault("journal_capture_pending")
        terminal = client.commit_intent(
            relay.intent, capsule.model_copy(update={"intentHash": relay.intent.recordHash})
        )
        verify_append_receipt(profile.value, terminal)
        with self.store.pools.control.begin() as connection:
            self.origins.lock(connection)
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_consent_outbox SET terminal_receipt=CAST(:receipt "
                    "AS jsonb) WHERE content_id=:id AND before_revision=:before "
                    "AND terminal_receipt IS NULL"
                ),
                {
                    "id": content,
                    "before": capsule.beforeRevision,
                    "receipt": terminal.model_dump_json(),
                },
            )
            current = _relay(connection, content, capsule.beforeRevision)
            if current is None and self._replaced(connection, capsule):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if current is None or current.terminal != terminal:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, current, terminal=True)

    def change(
        self, identity: AuthenticatedIdentity, content: UUID, revision: int, allowed: bool
    ) -> dict[str, Any]:
        """Commit one exact owner CAS, preserving retries and mandatory local restriction."""
        try:
            profile = None
            profile_fault = None
            with self.store.pools.control.begin() as connection:
                self.origins._owner(connection, identity)
                existing = _relay(connection, content, revision)
                if existing is not None and existing.capsule.allowed != allowed:
                    raise ServiceFault("conflict", 409)
                row = self._row(connection, content)
                if existing is None and row["revision"] != revision:
                    raise ServiceFault("conflict", 409)
                try:
                    profile = _profile(self.store, connection)
                    OriginalCollectionCapture(self.origins)._enroll(connection, profile)
                except ServiceFault as fault:
                    if allowed:
                        raise
                    profile_fault = fault
                capsule = (
                    existing.capsule
                    if existing is not None
                    else ContentConsentCapsule(
                        kind="content_consent_changed",
                        intentHash="0" * 64,
                        contentId=str(content),
                        contentSha256=row["content_sha256"],
                        metadataSha256=row["metadata_sha256"],
                        beforeRevision=revision,
                        afterRevision=revision + 1,
                        beforeAllowed=row["control_retention_allowed"],
                        allowed=allowed,
                        captureMode="prior_intent",
                    )
                )
            if existing is None:
                intent = None
                if profile_fault is None and profile is not None:
                    try:
                        with JournalClient(profile.path) as client:
                            intent = self._reserve(client, profile, capsule)
                    except ServiceFault:
                        if allowed:
                            raise
                if intent is None:
                    self._deny(identity, capsule, profile)
                try:
                    existing = self._apply(identity, capsule, profile, intent)
                except ServiceFault as fault:
                    if allowed or (
                        not fault.code.startswith("journal_") and fault.code != "rate_limited"
                    ):
                        raise
                    self._deny(identity, capsule, None)
            if profile is None or existing is None:
                raise ServiceFault("journal_capture_pending")
            with JournalClient(profile.path) as client:
                self._publish(existing, client, profile)
            if existing.capsule.captureMode == "observed_denial":
                raise ServiceFault("journal_capture_gap")
            return self._result(existing.capsule)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def pending(self) -> bool:
        """Inspect local progress only; missing custody never delays denial or cleanup."""
        if self.store.settings.kind != "agent":
            return False
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM control.recovery_consent_outbox "
                        "WHERE terminal_receipt IS NULL) OR EXISTS(SELECT 1 FROM "
                        "control.recovery_consent_health WHERE capture_gap)"
                    )
                ).scalar_one()
            )

    def publish(self) -> None:
        """Publish at most 64 committed transitions, preserving any irreversible local gap."""
        if self.store.settings.kind != "agent":
            return
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            keys = connection.execute(
                text(
                    "SELECT content_id,before_revision FROM control.recovery_consent_outbox "
                    "WHERE terminal_receipt IS NULL ORDER BY content_id,before_revision LIMIT 64"
                )
            ).all()
            if not keys:
                return
            profile = _profile(self.store, connection)
        with JournalClient(profile.path) as client:
            for content, revision in keys:
                with self.store.pools.control.begin() as connection:
                    relay = _relay(connection, content, revision)
                if relay is not None:
                    self._publish(relay, client, profile)


class ConsentRelays:
    """Offer superseded consent grants to the reclaimer (ticket 62)."""

    kind: RelayKind = "consent"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published grants that a later published change replaced.

        A withdrawal always stays, and so does the latest relay of each content.
        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if (
            self._store.settings.kind != "agent"
            or self._store.settings.recovery_journal_profile is None
        ):
            return RelayPage(Path(), (), None)
        rows = connection.execute(
            text("""
                SELECT c.content_id,c.before_revision
                FROM control.recovery_consent_outbox c
                    JOIN control.origin_contents o ON o.artifact_id=c.content_id
                WHERE c.terminal_receipt IS NOT NULL AND NOT c.local_gap
                    AND c.capsule->'allowed'='true'::jsonb AND o.revision>c.after_revision
                    AND EXISTS(SELECT FROM control.recovery_consent_outbox n
                        WHERE n.content_id=c.content_id AND n.before_revision>c.before_revision
                            AND n.terminal_receipt IS NOT NULL)
                    AND NOT EXISTS(SELECT FROM control.recovery_consent_outbox p
                        WHERE p.content_id=c.content_id AND p.before_revision<c.before_revision
                            AND p.terminal_receipt IS NULL)
                ORDER BY c.content_id,c.before_revision OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(Path(), (), None)
        profile = _profile(self._store, connection)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            relay = _relay(connection, row.content_id, row.before_revision)
            if relay is None or relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay, terminal=True)
            candidates.append(
                RelayCandidate(
                    relay.transaction_id,
                    place,
                    relay.terminal.transactionId,
                    relay.terminal,
                    CONSENT_RELAY_BYTES,
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
