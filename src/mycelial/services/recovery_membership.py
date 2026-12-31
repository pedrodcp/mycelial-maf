"""Retain network-owned membership changes without private reasons or authority renewal.

Independent RPC never holds SQL locks. A captured revision and command commit
with one immutable relay. Pending publication blocks acknowledgement and fresh
use of approval; historical publication never repeats a membership mutation.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import Field, ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.engine import Row

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.locked_reads import read_locked
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    EntityRef,
    IntentRequest,
    JournalClient,
    JournalModel,
    MembershipChangedCapsule,
    MembershipChangePlan,
    MembershipState,
    PositiveInt,
    Uuid,
    membership_change_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_CHANGES = 4096
RELAY_BYTES = 16384
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 512 KiB is held.
MIN_RECLAIM_RELAYS = 32
MANAGEMENT_SCOPE = "network:membership:admin"


class _Member(JournalModel):
    """Validate the closed safe membership projection kept outside private history."""

    networkId: Uuid
    agentId: Uuid
    ownerId: Uuid
    principalId: Uuid
    state: MembershipState
    revision: PositiveInt
    changedAt: str = Field(min_length=20, max_length=40)
    changedByPrincipalId: Uuid


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class PreparedMembershipChange:
    """Pin one command's proposed transition to its independently durable intent."""

    profile: _Profile
    plan: MembershipChangePlan
    intent: AppendReceipt


@dataclass(frozen=True)
class _Saved:
    profile: _Profile
    capsule: MembershipChangedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _lock(store: ControlStore, connection: Connection) -> None:
    require_schema(connection, runtime=True)
    store.check_clock(connection)
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))


def _enrollment(connection: Connection) -> tuple[Any, ...] | None:
    rows = read_locked(
        connection,
        "SELECT profile_sha256,database_role,source_uid "
        "FROM control.recovery_membership_enrollment WHERE singleton",
        {},
    )
    return tuple(rows[0].values()) if rows else None


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        value = ClientProfile.model_validate(protected_json(Path(path), 65536))
        digest = hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest()
    except OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    actual = connection.execute(
        text(
            "SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user "
            "FROM control.instance WHERE singleton"
        )
    ).one()
    enrolled = _enrollment(connection)
    if tuple(actual[:4]) != (
        "network",
        store.settings.instance_id,
        None,
        store.settings.network_id,
    ) or (value.authorityRef.kind, value.authorityRef.id) != (actual[0], actual[1]):
        raise ServiceFault("journal_identity_mismatch", 403)
    if enrolled is not None and enrolled != (digest, actual[4], os.getuid()):
        raise ServiceFault("journal_identity_mismatch", 403)
    return _Profile(Path(path), value, digest)


def require_membership_profile(store: ControlStore, connection: Connection) -> bool:
    """Prevent a legacy source from omitting custody after permanent enrollment."""
    if _enrollment(connection) is None:
        return False
    _profile(store, connection)
    return True


def _member(store: ControlStore, connection: Connection, agent: UUID) -> _Member:
    row = connection.execute(
        text(
            "SELECT agent_id,principal_id,owner_id,network_id,state,revision,record "
            "FROM control.memberships WHERE agent_id=:agent"
        ),
        {"agent": agent},
    ).one_or_none()
    if row is None:
        raise ServiceFault("not_found", 404)
    try:
        member = _Member.model_validate(row.record)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("membership_capture_stale", 409) from None
    if (
        member.agentId,
        member.principalId,
        member.ownerId,
        member.networkId,
        member.state,
        member.revision,
    ) != (
        str(row.agent_id),
        str(row.principal_id),
        str(row.owner_id),
        str(row.network_id),
        row.state,
        row.revision,
    ) or member.networkId != store.settings.instance_id:
        raise ServiceFault("membership_capture_stale", 409)
    return member


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _ledger_binding(store: ControlStore, body: dict[str, Any]) -> str:
    return _hash(
        {
            "method": "POST",
            "path": f"/v1/networks/{store.settings.instance_id}/membership/commands",
            "scope": MANAGEMENT_SCOPE,
            "body": body,
        }
    )


def _load(connection: Connection, profile: _Profile, actor: UUID, command: UUID) -> _Saved | None:
    row = connection.execute(
        text(
            "SELECT agent_id,after_revision,actor_id,command_id,capsule,"
            "intent_receipt,terminal_receipt "
            "FROM control.recovery_membership_changes WHERE actor_id=:actor AND command_id=:command"
        ),
        {"actor": actor, "command": command},
    ).one_or_none()
    if row is None:
        return None
    return _saved(profile, row)


def _transaction(profile: _Profile, actor: str, command: str) -> str:
    value = profile.value
    return membership_change_transaction_id(
        value.authorityRef,
        value.streamId,
        value.identity_epoch,
        value.serviceId,
        value.keyId,
        actor,
        command,
    )


def _require_reclaimed(profile: _Profile, actor: UUID, command: UUID) -> None:
    """Accept a committed command without its relay only if custody published it.

    A reclaim deletes only a published relay. A command from before enrollment
    never had one, so custody doesn't know its transaction.
    """
    try:
        with JournalClient(profile.path) as client:
            retained = client.read_transaction(_transaction(profile, str(actor), str(command)))
    except ServiceFault as error:
        if error.code == "journal_not_found":
            raise ServiceFault("membership_capture_unavailable", 409) from None
        raise
    if retained.state != "committed" or retained.terminalReceipt is None:
        raise ServiceFault("membership_capture_unavailable", 409)


def _saved(profile: _Profile, row: Row[Any]) -> _Saved:
    """Authenticate one bounded relay selected by a fixed source-owned query."""
    try:
        cap = MembershipChangedCapsule.model_validate(row.capsule)
        intent = AppendReceipt.model_validate(row.intent_receipt)
        terminal = (
            AppendReceipt.model_validate(row.terminal_receipt) if row.terminal_receipt else None
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    # Source-local progress is not a trust anchor. Authenticate both receipts
    # before a retained non-NULL terminal can become a fresh-use barrier.
    verify_append_receipt(profile.value, intent)
    if terminal is not None:
        verify_append_receipt(profile.value, terminal)
    value = profile.value
    if (
        (str(row.agent_id), row.after_revision, str(row.actor_id), str(row.command_id))
        != (cap.agentId, cap.afterRevision, cap.actorPrincipalId, cap.commandId)
        or cap.intentHash != "0" * 64
        or intent.phase != "intent"
        or intent.authorityRef != value.authorityRef
        or intent.streamId != value.streamId
        or intent.epoch > value.epoch
        or intent.bindingSha256 != cap.transition_binding()
        or intent.transactionId != _transaction(profile, cap.actorPrincipalId, cap.commandId)
    ):
        raise ServiceFault("journal_capture_pending")
    if terminal is not None and (
        terminal.phase != "commit"
        or terminal.authorityRef != intent.authorityRef
        or terminal.streamId != intent.streamId
        or terminal.epoch < intent.epoch
        or terminal.transactionId != intent.transactionId
        or terminal.bindingSha256 != intent.bindingSha256
        or terminal.sequence <= intent.sequence
    ):
        raise ServiceFault("journal_capture_pending")
    return _Saved(profile, cap, intent, terminal)


def _published_history(connection: Connection, profile: _Profile, agent: UUID) -> list[_Saved]:
    """Validate this member's retained publication history, without claiming a baseline.

    Later valid revisions cannot conceal older malformed or pending progress.
    Query and cryptographic work stay within the existing finite relay budget.
    """
    rows = connection.execute(
        text(
            "SELECT agent_id,after_revision,actor_id,command_id,capsule,"
            "intent_receipt,terminal_receipt FROM control.recovery_membership_changes "
            "WHERE agent_id=:agent ORDER BY after_revision LIMIT :limit"
        ),
        {"agent": agent, "limit": MAX_CHANGES + 1},
    ).all()
    if len(rows) > MAX_CHANGES:
        raise ServiceFault("journal_capacity_exceeded", 429)
    history = []
    for row in rows:
        saved = _saved(profile, row)
        if saved.terminal is None:
            raise ServiceFault("journal_capture_pending")
        history.append(saved)
    return history


def require_membership_publication(
    store: ControlStore, connection: Connection, agent: UUID
) -> None:
    """Require an approved live membership's exact current captured terminal."""
    from mycelial.services.recovery_first_bound import require_first_bound
    from mycelial.services.recovery_records import RecordAdmission

    member = _member(store, connection, agent)
    if member.state == "approved":
        # Membership authority survives private reason/event expiry. Only its
        # original first-bound publication fences the retained control state.
        reason = RecordAdmission("membership_reason", f"{agent}/{member.revision}", "0" * 64)
        require_first_bound(store, connection, "membership_reason", reason.identifier(store))
        event = connection.execute(
            text(
                "SELECT event_id FROM control.membership_change_events "
                "WHERE agent_id=:agent AND revision=:revision"
            ),
            {"agent": agent, "revision": member.revision},
        ).scalar_one_or_none()
        if event is not None:
            require_first_bound(store, connection, "membership_event", event)
    if not require_membership_profile(store, connection):
        return
    history = _published_history(connection, _profile(store, connection), agent)
    saved = next((s for s in history if s.capsule.afterRevision == member.revision), None)
    if saved is None:
        raise ServiceFault("membership_capture_unavailable", 409)
    if (
        saved.capsule.afterRecordSha256 != _hash(member.model_dump())
        or saved.capsule.afterState != member.state
    ):
        raise ServiceFault("journal_capture_pending")


def require_membership_event_publication(
    store: ControlStore,
    connection: Connection,
    event: UUID,
    agent: UUID,
    revision: int,
    digest: str,
) -> None:
    """Block a covered event until custody; pre-enrollment notifications grant no authority."""
    if not require_membership_profile(store, connection):
        return
    row = connection.execute(
        text(
            "SELECT actor_id,command_id FROM control.recovery_membership_changes "
            "WHERE agent_id=:agent AND after_revision=:revision"
        ),
        {"agent": agent, "revision": revision},
    ).one_or_none()
    if row is None:
        return
    saved = _load(connection, _profile(store, connection), row.actor_id, row.command_id)
    if (
        saved is None
        or saved.terminal is None
        or (saved.capsule.eventId != str(event) or saved.capsule.eventBodySha256 != digest)
    ):
        raise ServiceFault("journal_capture_pending")


class MembershipCapture:
    """Keep revision changes atomic with immutable evidence and independent publication."""

    def __init__(self, store: ControlStore) -> None:
        """Use only an actual network instance, never caller-selected source authority."""
        if store.settings.kind != "network":
            raise ValueError("membership_capture_requires_network")
        self.store = store

    def _authorize(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        if str(identity.receiver_id) != self.store.settings.instance_id:
            raise ServiceFault("not_found", 404)
        self.store.assert_identity_current(connection, identity)
        self.store.authorize(
            connection, identity.principal_id, MANAGEMENT_SCOPE, identity.receiver_id
        )

    def _plan(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        body: dict[str, Any],
        profile: _Profile,
    ) -> MembershipChangePlan:
        member = _member(self.store, connection, UUID(body["agentId"]))
        if member.revision != body["expectedRevision"]:
            raise ServiceFault("conflict", 409)
        _published_history(connection, profile, UUID(member.agentId))
        try:
            return MembershipChangePlan.model_validate(
                {
                    "kind": "membership_changed",
                    "intentHash": "0" * 64,
                    "agentId": member.agentId,
                    "ownerId": member.ownerId,
                    "memberPrincipalId": member.principalId,
                    "actorPrincipalId": str(identity.principal_id),
                    "commandId": body["commandId"],
                    "commandBodySha256": _hash(body),
                    "ledgerBindingSha256": _ledger_binding(self.store, body),
                    "beforeRevision": member.revision,
                    "afterRevision": member.revision + 1,
                    "beforeState": member.state,
                    "afterState": body["state"],
                    "beforeRecordSha256": _hash(member.model_dump()),
                    "beforeChangedAt": member.changedAt,
                }
            )
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("conflict", 409) from None

    def prepare(
        self,
        identity: AuthenticatedIdentity,
        body: dict[str, Any],
    ) -> PreparedMembershipChange | None:
        """Authenticate, permanently enroll, then reserve outside all owning SQL locks."""
        existing = None
        with self.store.pools.control.begin() as connection:
            _lock(self.store, connection)
            self._authorize(connection, identity)
            enrolled = require_membership_profile(self.store, connection)
            if not enrolled and self.store.settings.recovery_journal_profile is None:
                return None
            profile = _profile(self.store, connection)
            existing = _load(connection, profile, identity.principal_id, UUID(body["commandId"]))
            command = connection.execute(
                text(
                    "SELECT body_sha256 FROM control.commands "
                    "WHERE principal_id=:actor AND command_id=:command"
                ),
                {"actor": identity.principal_id, "command": UUID(body["commandId"])},
            ).one_or_none()
            if existing is not None:
                if existing.capsule.commandBodySha256 != _hash(body) or (
                    existing.capsule.ledgerBindingSha256 != _ledger_binding(self.store, body)
                ):
                    raise ServiceFault("conflict", 409)
                self._assert_committed(connection, existing)
            elif command is not None:
                if command.body_sha256 != _ledger_binding(self.store, body):
                    raise ServiceFault("conflict", 409)
                if body["state"] != "approved":
                    # A reclaim never deletes a relay that restricts a member.
                    raise ServiceFault("membership_capture_unavailable", 409)
            else:
                plan = self._plan(connection, identity, body, profile)
                if (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_membership_changes")
                    ).scalar_one()
                    >= MAX_CHANGES
                ):
                    raise ServiceFault("journal_capacity_exceeded", 429)
                if not enrolled:
                    bind_quota_owner(
                        connection,
                        uuid5(
                            UUID(self.store.settings.instance_id), "membership-capture-enrollment"
                        ),
                        profile.sha256,
                    )
                    charge(connection, 4096, 0, safety=True, admission=False)
                    connection.execute(
                        text(
                            "INSERT INTO control.recovery_membership_enrollment VALUES "
                            "(true,:profile,current_user,:uid)"
                        ),
                        {"profile": profile.sha256, "uid": os.getuid()},
                    )
        if existing is not None:
            if existing.terminal is None:
                self._publish(existing)
            # CommandLedger will reauthenticate and recheck private-history age.
            return None
        if command is not None:
            _require_reclaimed(profile, identity.principal_id, UUID(body["commandId"]))
            return None
        with JournalClient(profile.path) as client:
            intent = client.reserve_intent(
                IntentRequest(
                    transactionId=_transaction(
                        profile, str(identity.principal_id), body["commandId"]
                    ),
                    bindingSha256=plan.transition_binding(),
                    scopes=["revocation"],
                    entities=[EntityRef(family="memberships", id=plan.agentId)],
                )
            )
        return PreparedMembershipChange(profile, plan, intent)

    def validate(
        self,
        connection: Connection,
        prepared: PreparedMembershipChange | None,
        identity: AuthenticatedIdentity,
        body: dict[str, Any],
    ) -> None:
        """Recheck enrollment and the exact before-state in the owning command transaction."""
        enrolled = require_membership_profile(self.store, connection)
        if prepared is None:
            if enrolled or self.store.settings.recovery_journal_profile is not None:
                raise ServiceFault("journal_capture_pending")
            return
        profile = _profile(self.store, connection)
        if profile.sha256 != prepared.profile.sha256 or (
            self._plan(connection, identity, body, profile) != prepared.plan
        ):
            raise ServiceFault("membership_capture_stale", 409)

    def record(self, connection: Connection, prepared: PreparedMembershipChange) -> None:
        """Retain actual after-state/event evidence atomically with its command and revision."""
        plan = prepared.plan
        member = _member(self.store, connection, UUID(plan.agentId))
        if (
            member.revision,
            member.state,
            member.ownerId,
            member.principalId,
            member.changedByPrincipalId,
        ) != (
            plan.afterRevision,
            plan.afterState,
            plan.ownerId,
            plan.memberPrincipalId,
            plan.actorPrincipalId,
        ) or _profile(self.store, connection).sha256 != prepared.profile.sha256:
            raise ServiceFault("membership_capture_stale", 409)
        event = connection.execute(
            text(
                "SELECT event_id,body_sha256 FROM control.membership_change_events "
                "WHERE agent_id=:agent AND revision=:revision"
            ),
            {"agent": UUID(plan.agentId), "revision": plan.afterRevision},
        ).one()
        try:
            capsule = MembershipChangedCapsule(
                **plan.model_dump(),
                changedAt=member.changedAt,
                afterRecordSha256=_hash(member.model_dump()),
                eventId=str(event.event_id),
                eventBodySha256=event.body_sha256,
            )
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("membership_capture_stale", 409) from None
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_membership_changes")
            ).scalar_one()
            >= MAX_CHANGES
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        charge(connection, RELAY_BYTES, 0, safety=True, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.recovery_membership_changes VALUES "
                "(:agent,:revision,:actor,:command,:event,CAST(:capsule AS jsonb),"
                "CAST(:intent AS jsonb),NULL)"
            ),
            {
                "agent": UUID(plan.agentId),
                "revision": plan.afterRevision,
                "actor": UUID(plan.actorPrincipalId),
                "command": UUID(plan.commandId),
                "event": event.event_id,
                "capsule": capsule.model_dump_json(),
                "intent": prepared.intent.model_dump_json(),
            },
        )

    def _assert_committed(self, connection: Connection, saved: _Saved) -> None:
        cap = saved.capsule
        if _profile(self.store, connection).sha256 != saved.profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        command = connection.execute(
            text(
                "SELECT body_sha256 FROM control.commands "
                "WHERE principal_id=:actor AND command_id=:id"
            ),
            {"actor": UUID(cap.actorPrincipalId), "id": UUID(cap.commandId)},
        ).scalar_one_or_none()
        event = connection.execute(
            text(
                "SELECT agent_id,revision,body_sha256 FROM control.membership_change_events "
                "WHERE event_id=:id"
            ),
            {"id": UUID(cap.eventId)},
        ).one_or_none()
        if (
            command != cap.ledgerBindingSha256
            or event is None
            or tuple(event)
            != (
                UUID(cap.agentId),
                cap.afterRevision,
                cap.eventBodySha256,
            )
        ):
            raise ServiceFault("journal_capture_pending")
        if saved.terminal is None:
            member = _member(self.store, connection, UUID(cap.agentId))
            if _hash(member.model_dump()) != cap.afterRecordSha256:
                raise ServiceFault("journal_capture_pending")

    def _publish(self, saved: _Saved) -> None:
        """Close exact retained evidence; a concurrent completed revision stays historical."""
        with JournalClient(saved.profile.path) as client:
            terminal = client.commit_intent(
                saved.intent,
                saved.capsule.model_copy(
                    update={"intentHash": saved.intent.recordHash},
                ),
            )
        cap = saved.capsule
        with self.store.pools.control.begin() as connection:
            _lock(self.store, connection)
            current = _load(
                connection,
                _profile(self.store, connection),
                UUID(cap.actorPrincipalId),
                UUID(cap.commandId),
            )
            if current is None:
                # Another publisher stored this terminal first, a later change
                # replaced it, and a reclaim deleted it. Custody just confirmed it.
                return
            if current.capsule != cap or current.intent != saved.intent:
                raise ServiceFault("journal_capture_pending")
            self._assert_committed(connection, current)
            if current.terminal is not None:
                if current.terminal != terminal:
                    raise ServiceFault("journal_capture_pending")
                return
            connection.execute(
                text(
                    "UPDATE control.recovery_membership_changes "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE actor_id=:actor AND command_id=:id AND terminal_receipt IS NULL"
                ),
                {
                    "actor": UUID(cap.actorPrincipalId),
                    "id": UUID(cap.commandId),
                    "receipt": terminal.model_dump_json(),
                },
            )

    def publish_existing(self, identity: AuthenticatedIdentity, body: dict[str, Any]) -> None:
        """Publish a committed command only; the owning ledger reauthenticates afterward."""
        with self.store.pools.control.begin() as connection:
            _lock(self.store, connection)
            self._authorize(connection, identity)
            if not require_membership_profile(self.store, connection):
                return
            profile = _profile(self.store, connection)
            saved = _load(connection, profile, identity.principal_id, UUID(body["commandId"]))
            if saved is not None:
                if saved.capsule.commandBodySha256 != _hash(body):
                    raise ServiceFault("journal_capture_pending")
                self._assert_committed(connection, saved)
        if saved is None:
            _require_reclaimed(profile, identity.principal_id, UUID(body["commandId"]))
        elif saved.terminal is None:
            self._publish(saved)

    def publish_one_pending(self) -> bool:
        """Advance at most one existing relay without command replay or new authority."""
        with self.store.pools.control.begin() as connection:
            _lock(self.store, connection)
            if not require_membership_profile(self.store, connection):
                return False
            row = connection.execute(
                text(
                    "SELECT actor_id,command_id FROM control.recovery_membership_changes "
                    "WHERE terminal_receipt IS NULL ORDER BY after_revision,agent_id LIMIT 1"
                )
            ).one_or_none()
            if row is None:
                return False
            saved = _load(
                connection, _profile(self.store, connection), row.actor_id, row.command_id
            )
            if saved is None:
                raise ServiceFault("journal_capture_pending")
            self._assert_committed(connection, saved)
        self._publish(saved)
        return True


class MembershipRelays:
    """Offer superseded approval relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "membership"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published approvals that a later published change replaced.

        A relay that suspends or removes a member always stays, and so does the
        latest relay of each member. A revision belongs to one member, so
        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if self._store.settings.kind != "network" or not require_membership_profile(
            self._store, connection
        ):
            return RelayPage(Path(), (), None)
        profile = _profile(self._store, connection)
        rows = connection.execute(
            text("""
                SELECT agent_id,after_revision,actor_id,command_id,event_id,capsule,
                    intent_receipt,terminal_receipt
                FROM control.recovery_membership_changes c
                WHERE c.terminal_receipt IS NOT NULL
                    AND c.capsule->>'afterState'='approved'
                    AND EXISTS(SELECT FROM control.recovery_membership_changes n
                        WHERE n.agent_id=c.agent_id AND n.after_revision>c.after_revision
                            AND n.terminal_receipt IS NOT NULL)
                    AND NOT EXISTS(SELECT FROM control.recovery_membership_changes p
                        WHERE p.agent_id=c.agent_id AND p.after_revision<c.after_revision
                            AND p.terminal_receipt IS NULL)
                    AND EXISTS(SELECT FROM control.memberships o
                        WHERE o.agent_id=c.agent_id AND o.revision>c.after_revision)
                ORDER BY c.agent_id,c.after_revision OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            saved = _saved(profile, row)
            if saved.terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    row.event_id, place, saved.intent.transactionId, saved.terminal, RELAY_BYTES
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
