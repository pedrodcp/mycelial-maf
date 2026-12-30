"""Keep live network decisions separate from durable denial hints.

Only fresh online status can grant a membership permit. Authenticated events can
withdraw it, including while the network is unavailable. A permit is an internal
single-exchange guard, never a peer credential or a task/owner authorization.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Never, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity, VerifiedTrust
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.delivery import EventSubmission, event_submission
from mycelial.services.network_client import MemberStatus, NetworkClient
from mycelial.services.recovery_authority import (
    AuthorityCapture,
    AuthorityRelay,
    observation_quota_owner,
    require_authority_quota_owner,
)
from mycelial.services.recovery_journal import (
    MembershipObservationPlan,
    MembershipObservationState,
    MembershipObservedCapsule,
)
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota_after_commit,
)
from mycelial.services.recovery_records import capture_unavailable
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.transport import issued_token_trust

OUTAGE_CUSTODY_SECONDS = 1.0


@dataclass(frozen=True)
class MembershipPermit:
    """Bind exactly one online check to a pair and a short monotonic validity window."""

    members: tuple[tuple[UUID, int], ...]
    started: float
    trust: VerifiedTrust
    principal: UUID
    assertion_thumbprint: str
    observation_sequences: tuple[int, ...]


@dataclass(frozen=True)
class _DenialHold:
    revision: int
    state: str
    conflict: int

    def join(self, other: _DenialHold) -> _DenialHold:
        """Retain each higher floor and any known permanent removal."""
        revision = max(self.revision, other.revision)
        conflict = max(self.conflict, other.conflict)
        if self.revision == other.revision and self.state != other.state:
            conflict = max(conflict, revision)
        state = other.state if other.revision > self.revision else self.state
        if "removed" in {self.state, other.state}:
            state = "removed"
        return _DenialHold(revision, state, conflict)

    def covered_by(self, state: MembershipObservationState) -> bool:
        """Allow clearance only after the owning SQL enforces the full hold."""
        return (
            state.blocked
            and state.revision >= self.revision
            and state.conflictRevision >= self.conflict
            and (self.state != "removed" or state.state == "removed")
            and (
                state.revision > self.revision
                or state.state == self.state
                or state.conflictRevision == self.revision
            )
        )


@dataclass(frozen=True)
class _Observation:
    state: MembershipObservationState
    sequence: int
    gap: bool
    hold: _DenialHold | None
    hold_expires_at: datetime | None


@dataclass
class _CustodyWindow:
    deadline: float | None = None
    failed: bool = False

    def exhausted(self) -> bool:
        return self.failed or (self.deadline is not None and time.monotonic() >= self.deadline)

    def start(self) -> float:
        if self.deadline is None:
            self.deadline = time.monotonic() + OUTAGE_CUSTODY_SECONDS
        return self.deadline


@dataclass(frozen=True)
class _ObservationInput:
    agent: UUID
    kind: Literal["event", "live", "unavailable"]
    status: MemberStatus | None = None
    actor: UUID | None = None
    event: EventSubmission | None = None
    expected_sequence: int | None = None
    started: float | None = None
    active: bool = False
    query_id: str | None = None
    observed_at: str | None = None
    custody_window: _CustodyWindow | None = None


@dataclass(frozen=True)
class _Outcome:
    sequence: int
    conflict: bool = False
    receipt: dict[str, Any] | None = None


@dataclass(frozen=True)
class _LiveStatus:
    members: list[MemberStatus]
    sequences: dict[UUID, int]
    started: float
    trust: VerifiedTrust
    query_id: str
    observed_at: str


class _ObservationMoved(Exception):
    """Signal that a needed denial lost its source compare-and-set."""


def _digest(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _change_id(value: Any) -> UUID:
    return uuid5(NAMESPACE_URL, "mycelial:membership-observation:" + _digest(value))


def _utc_time(value: str) -> str:
    """Retain the original instant at the precision supported by the runtime."""
    return datetime.fromisoformat(value).isoformat().replace("+00:00", "Z")


class AuthorityStore:
    """Persist revision high-water marks and owner-visible security reasons."""

    def __init__(self, store: ControlStore) -> None:
        """Use the provisioned local network binding, never an event-selected authority."""
        self.store = store
        self.capture = AuthorityCapture(store)

    @staticmethod
    def _current(connection: Connection, agent: UUID) -> _Observation | None:
        row = connection.execute(
            text(
                "SELECT revision,state,blocked,conflict_revision,reason_code,"
                "recovery_sequence,recovery_gap,recovery_hold,"
                "recovery_hold_revision,recovery_hold_state,recovery_hold_conflict,"
                "recovery_hold_expires_at "
                "FROM control.membership_observations "
                "WHERE agent_id=:id"
            ),
            {"id": agent},
        ).one_or_none()
        if row is None:
            return None
        return _Observation(
            MembershipObservationState(
                revision=row.revision,
                state=row.state,
                blocked=row.blocked,
                conflictRevision=row.conflict_revision,
                reasonCode=row.reason_code,
            ),
            row.recovery_sequence,
            row.recovery_gap,
            _DenialHold(
                row.recovery_hold_revision, row.recovery_hold_state, row.recovery_hold_conflict
            )
            if row.recovery_hold
            else None,
            row.recovery_hold_expires_at,
        )

    @staticmethod
    def record_conflict(current: MembershipObservationState) -> MembershipObservationState:
        """Keep the existing fact and block all permits at the contradictory revision."""
        return current.model_copy(
            update={
                "blocked": True,
                "reasonCode": "membership_conflict",
                "conflictRevision": current.revision,
            },
        )

    def _after(
        self, request: _ObservationInput, current: _Observation | None
    ) -> tuple[MembershipObservationState | None, bool]:
        before = current.state if current else None
        if request.kind == "unavailable":
            if before is None:
                return None, False
            reason = "authority_unavailable" if before.state == "approved" else before.reasonCode
            return before.model_copy(update={"blocked": True, "reasonCode": reason}), False
        if request.status is None:
            raise ServiceFault("invalid_membership_observation")
        revision, state = request.status["revision"], request.status["state"]
        live = request.kind == "live"
        if before is not None:
            if revision < before.revision:
                if live:
                    raise ServiceFault("stale_membership_authority")
                return None, False
            if revision == before.revision and state != before.state:
                return self.record_conflict(before), True
            if before.state == "removed" and state != "removed":
                raise ServiceFault("membership_removed", 403)
        conflict_revision = before.conflictRevision if before else -1
        blocked = not live or state != "approved" or revision <= conflict_revision
        return MembershipObservationState.model_validate(
            {
                "revision": revision,
                "state": state,
                "blocked": blocked,
                "conflictRevision": conflict_revision,
                "reasonCode": "membership_conflict"
                if revision <= conflict_revision
                else ("membership_current" if not blocked else f"membership_{state}"),
            }
        ), False

    def observe(
        self, connection: Connection, agent: UUID, revision: int, state: str, *, live: bool
    ) -> None:
        """Apply a legacy installed observation inside its caller's storage lock."""
        if self.capture.enabled(connection):
            raise ServiceFault("journal_capture_pending")
        request = _ObservationInput(
            agent,
            "live" if live else "event",
            status=cast(
                MemberStatus, {"agentId": str(agent), "revision": revision, "state": state}
            ),
            started=time.monotonic() if live else None,
        )
        current = self._current(connection, agent)
        after, conflict = self._after(request, current)
        if conflict:
            raise ServiceFault("membership_revision_conflict", 409)
        if after is not None:
            self._write_observation(
                connection, request, current, after, sequence=0, conflict=False, gap=False
            )

    def _write_observation(
        self,
        connection: Connection,
        request: _ObservationInput,
        before: _Observation | None,
        after: MembershipObservationState,
        *,
        sequence: int,
        conflict: bool,
        gap: bool,
    ) -> datetime:
        """Commit the checked transition under the existing authority mutation lock."""
        if before is None:
            bind_quota_owner(
                connection,
                uuid5(request.agent, "membership-observation-first"),
                _digest(after.model_dump()),
            )
            charge(connection, 512, 0, safety=after.blocked, admission=False)
        recorded_at: datetime = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        checked_at = None
        if request.started is not None:
            elapsed = time.monotonic() - request.started
            if not after.blocked and elapsed >= 5:
                raise ServiceFault("stale_membership_authority")
            checked_at = recorded_at - timedelta(seconds=elapsed)
        finish_denial = (
            before is not None
            and before.hold is not None
            and before.hold.covered_by(after)
            and (gap or sequence > before.sequence)
        )
        connection.execute(
            text(
                "INSERT INTO control.membership_observations AS observation "
                "(agent_id,revision,state,blocked,checked_at,reason_code,logical_bytes,active,"
                "conflict_revision,recovery_sequence,recovery_gap) "
                "VALUES (:id,:revision,:state,:blocked,:checked_at,:reason,512,:active,"
                ":conflict_revision,:sequence,:gap) ON CONFLICT(agent_id) DO UPDATE SET "
                "revision=EXCLUDED.revision,state=EXCLUDED.state,blocked=EXCLUDED.blocked,"
                "checked_at=CASE WHEN :keep_check THEN observation.checked_at "
                "ELSE EXCLUDED.checked_at END,reason_code=EXCLUDED.reason_code,"
                "active=observation.active OR EXCLUDED.active,"
                "conflict_revision=EXCLUDED.conflict_revision,"
                "recovery_sequence=EXCLUDED.recovery_sequence,recovery_gap=EXCLUDED.recovery_gap,"
                "recovery_hold=observation.recovery_hold AND NOT :finish_denial,"
                "recovery_hold_revision=CASE WHEN NOT :finish_denial "
                "THEN observation.recovery_hold_revision END,"
                "recovery_hold_state=CASE WHEN NOT :finish_denial "
                "THEN observation.recovery_hold_state END,"
                "recovery_hold_conflict=CASE WHEN NOT :finish_denial "
                "THEN observation.recovery_hold_conflict END,"
                "recovery_hold_expires_at=CASE WHEN NOT :finish_denial "
                "THEN observation.recovery_hold_expires_at END"
            ),
            {
                "id": request.agent,
                "revision": after.revision,
                "state": after.state,
                "blocked": after.blocked,
                "checked_at": checked_at,
                "keep_check": conflict or request.kind == "unavailable",
                "active": request.active and not conflict,
                "reason": after.reasonCode,
                "conflict_revision": after.conflictRevision,
                "sequence": sequence,
                "gap": gap,
                "finish_denial": finish_denial,
            },
        )
        return recorded_at

    def receive_event(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Atomically record an exact network-service event and its denial hint.

        This safety path stores no event payload and consumes no ordinary inbox
        slot. Durable receipts remain bounded by the control storage ceiling.
        """
        event = event_submission(content)
        if event.source_id != self.store.settings.network_id or event.body["typeRef"] != {
            "name": "membership.changed",
            "version": "1",
        }:
            raise ServiceFault("forbidden", 403)
        payload = event.body["payload"]
        if not isinstance(payload, dict):
            raise ServiceFault("invalid_request", 400)
        validate_record("MembershipRecord", payload)
        if (
            payload["networkId"] != self.store.settings.network_id
            or payload["agentId"] != self.store.settings.instance_id
            or payload["ownerId"] != self.store.settings.owner_id
        ):
            raise ServiceFault("forbidden", 403)

        def authorize(connection: Connection) -> None:
            registered = connection.execute(
                text(
                    "SELECT m.agent_principal_id FROM control.membership_publishers m JOIN "
                    "control.principals p USING(principal_id) WHERE m.network_id=:network "
                    "AND p.principal_id=:principal AND p.enabled AND p.kind='network_service' "
                    "AND p.network_id=:network AND 'network:membership:publish'=ANY(p.scopes)"
                ),
                {
                    "network": UUID(self.store.settings.network_id),
                    "principal": identity.principal_id,
                },
            ).scalar_one_or_none()
            if (
                registered is None
                or payload["principalId"] != str(registered)
                or str(identity.receiver_id) != self.store.settings.instance_id
            ):
                raise ServiceFault("forbidden", 403)
            self.store.assert_identity_current(connection, identity)

        request = _ObservationInput(
            UUID(payload["agentId"]),
            "event",
            status={
                "agentId": payload["agentId"],
                "revision": payload["revision"],
                "state": payload["state"],
            },
            actor=identity.principal_id,
            event=event,
            observed_at=_utc_time(payload["changedAt"]),
        )
        try:
            result = self._change(request, authorize)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        if result.conflict:
            raise ServiceFault("membership_revision_conflict", 409)
        if result.receipt is None:
            raise ServiceFault("journal_capture_pending")
        return result.receipt

    def _lock(
        self,
        connection: Connection,
        request: _ObservationInput,
        authorize: Callable[[Connection], None] | None,
    ) -> None:
        self.capture.lock(connection)
        if request.kind != "unavailable":
            self.store.check_clock(connection)
        if authorize is not None:
            authorize(connection)

    @staticmethod
    def _hold(
        connection: Connection,
        agent: UUID,
        current: _Observation,
        denial: MembershipObservationState,
        *,
        may_redeliver: bool = False,
    ) -> _Observation:
        """Retain the exact restrictive floor before contacting custody."""
        hold = _DenialHold(denial.revision, denial.state, denial.conflictRevision)
        if current.hold is not None:
            hold = current.hold.join(hold)
        expires_at = current.hold_expires_at
        if hold != current.hold:
            expires_at = connection.execute(
                text(
                    "UPDATE control.membership_observations SET recovery_hold=true,"
                    "recovery_hold_revision=:revision,recovery_hold_state=:state,"
                    "recovery_hold_conflict=:conflict,"
                    "recovery_hold_expires_at=CASE WHEN :may_redeliver "
                    "THEN recovery_hold_expires_at ELSE coalesce(recovery_hold_expires_at,"
                    "clock_timestamp()+interval '20 seconds') END "
                    "WHERE agent_id=:agent RETURNING recovery_hold_expires_at"
                ),
                {
                    "agent": agent,
                    "revision": hold.revision,
                    "state": hold.state,
                    "conflict": hold.conflict,
                    "may_redeliver": may_redeliver,
                },
            ).scalar_one()
        return replace(current, hold=hold, hold_expires_at=expires_at)

    def hold_live_denials(
        self,
        requests: list[_ObservationInput],
        authorize: Callable[[Connection], None],
    ) -> None:
        """Fence all learned denials before processing any member of this response."""
        candidates = [
            request
            for request in requests
            if request.status is not None
            and (
                request.status["state"] != "approved"
                or self.store.settings.recovery_authority_journal_profile is not None
            )
        ]
        if not candidates:
            return
        with self.store.pools.control.begin() as connection:
            self._lock(connection, candidates[0], authorize)
            if not self.capture.enabled(connection):
                return
            for request in candidates:
                current = self._current(connection, request.agent)
                if current is not None and not current.gap:
                    denial, _ = self._required_denial(request, current)
                    if denial is not None:
                        self._hold(connection, request.agent, current, denial)

    def start_outage(self, agents: list[UUID]) -> bool:
        """Fence a capture batch or finish the legacy denial in one transaction."""
        with self.store.pools.control.begin() as connection:
            self.capture.lock(connection)
            if self.capture.enabled(connection):
                connection.execute(
                    text(
                        "UPDATE control.membership_observations SET recovery_hold=true,"
                        "recovery_hold_revision=revision,recovery_hold_state=state,"
                        "recovery_hold_conflict=conflict_revision,"
                        "recovery_hold_expires_at=clock_timestamp()+interval '20 seconds' "
                        "WHERE agent_id=ANY(:ids) "
                        "AND NOT blocked AND NOT recovery_hold"
                    ),
                    {"ids": agents},
                )
                return True
            connection.execute(
                text(
                    "UPDATE control.membership_observations SET blocked=true,"
                    "reason_code=CASE WHEN state='approved' THEN 'authority_unavailable' "
                    "ELSE reason_code END WHERE agent_id=ANY(:ids)"
                ),
                {"ids": agents},
            )
            return False

    def finish_outage_without_custody(self, agents: list[UUID]) -> None:
        """Commit only remaining required denials after the shared custody deadline."""
        with self.store.pools.control.begin() as connection:
            self.capture.lock(connection)
            connection.execute(
                text(
                    "UPDATE control.membership_observations SET blocked=true,"
                    "reason_code=CASE WHEN state='approved' THEN 'authority_unavailable' "
                    "ELSE reason_code END,recovery_gap=true "
                    "WHERE agent_id=ANY(:ids) AND NOT blocked"
                ),
                {"ids": agents},
            )

    @staticmethod
    def _receipt(connection: Connection, request: _ObservationInput) -> dict[str, Any] | None:
        if request.event is None:
            return None
        row = connection.execute(
            text(
                "SELECT body_sha256,receipt FROM control.membership_events "
                "WHERE principal_id=:principal AND event_id=:event"
            ),
            {"principal": request.actor, "event": request.event.event_id},
        ).one_or_none()
        if row is None:
            return None
        if row.body_sha256 != request.event.sha256:
            raise ServiceFault("conflict", 409)
        return dict(row.receipt)

    @staticmethod
    def _record_event(connection: Connection, request: _ObservationInput) -> dict[str, Any] | None:
        event = request.event
        if event is None:
            return None
        sequence = connection.execute(
            text(
                "UPDATE control.delivery_usage SET receipt_sequence=receipt_sequence+1 "
                "WHERE singleton RETURNING receipt_sequence"
            )
        ).scalar_one()
        receipt = {
            "receiptId": str(uuid4()),
            "eventRef": {"sourceId": event.source_id, "eventId": event.event_id},
            "typeRef": event.body["typeRef"],
            "bodySha256": event.sha256,
            "receivedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "receiptSequence": sequence,
            "processingState": "processed",
        }
        encoded = rfc8785.dumps(receipt)
        charge(connection, len(encoded) + 512, 0, safety=True)
        connection.execute(
            text(
                "INSERT INTO control.membership_events "
                "(principal_id,event_id,body_sha256,receipt) VALUES "
                "(:principal,:event,:digest,CAST(:receipt AS jsonb))"
            ),
            {
                "principal": request.actor,
                "event": event.event_id,
                "digest": event.sha256,
                "receipt": encoded.decode(),
            },
        )
        return receipt

    @staticmethod
    def _check_replay(
        request: _ObservationInput,
        saved: AuthorityRelay,
        receipt: dict[str, Any] | None,
    ) -> _Outcome:
        capsule = saved.capsule
        if not isinstance(capsule, MembershipObservedCapsule) or request.event is None:
            raise ServiceFault("journal_capture_pending")
        if capsule.bodySha256 != request.event.sha256:
            raise ServiceFault("conflict", 409)
        if (
            request.status is None
            or capsule.eventRevision != request.status["revision"]
            or capsule.eventState != request.status["state"]
            or capsule.agentId != str(request.agent)
            or capsule.actorPrincipalId != str(request.actor)
            or capsule.networkId != request.event.source_id
            or capsule.observationKind not in {"event", "event_conflict"}
            or capsule.eventReceiptSha256 != (_digest(receipt) if receipt is not None else None)
        ):
            raise ServiceFault("journal_capture_pending")
        return _Outcome(capsule.sequence, capsule.observationKind == "event_conflict", receipt)

    def _publish_event(
        self,
        request: _ObservationInput,
        authorize: Callable[[Connection], None] | None,
        change_id: UUID,
    ) -> _Outcome:
        """Publish the exact retained receipt, then recheck the current publisher."""
        self.capture.publish(change_id)
        with self.store.pools.control.begin() as connection:
            self._lock(connection, request, authorize)
            saved = self.capture.find(connection, change_id)
            if saved is None or saved.terminal is None:
                raise ServiceFault("journal_capture_pending")
            return self._check_replay(request, saved, self._receipt(connection, request))

    def require_published(
        self, connection: Connection, agent: UUID, sequence: int, *, permit: bool = True
    ) -> None:
        """Bind the current local observation to its authenticated publication.

        A planned stop can close the gap of a denial that has no record. The fenced
        baseline of the new epoch then holds that blocked row, and SQL permits no other
        difference. ``permit=False`` accepts such a row as the start of a new change.
        """
        relay = self.capture.require_current(connection, "membership_observations", agent, sequence)
        if relay is None:
            return
        current = self._current(connection, agent)
        capsule = relay.capsule
        if (
            not isinstance(capsule, MembershipObservedCapsule)
            or current is None
            or capsule.networkId != self.store.settings.network_id
            or (capsule.after != current.state and (permit or not current.state.blocked))
        ):
            raise ServiceFault("journal_capture_pending")

    def _plan(
        self,
        request: _ObservationInput,
        before: _Observation | None,
        after: MembershipObservationState,
        conflict: bool,
        event_id: UUID | None,
    ) -> MembershipObservationPlan:
        previous = before.state if before else None
        sequence = (before.sequence if before else 0) + 1
        kind = request.kind + "_conflict" if conflict else request.kind
        change = event_id or _change_id(
            [
                str(request.agent),
                sequence,
                kind,
                str(request.actor),
                request.query_id,
                previous.model_dump() if previous else None,
                after.model_dump(),
            ]
        )
        event_status = request.status if request.event is not None else None
        return MembershipObservationPlan.model_validate(
            {
                "kind": "membership_observed",
                "changeId": str(change),
                "agentId": str(request.agent),
                "networkId": self.store.settings.network_id,
                "sequence": sequence,
                "observationKind": kind,
                "actorPrincipalId": str(request.actor) if request.actor is not None else None,
                "bodySha256": request.event.sha256 if request.event else None,
                "eventRevision": event_status["revision"] if event_status is not None else None,
                "eventState": event_status["state"] if event_status is not None else None,
                "queryId": request.query_id,
                "observedAt": request.observed_at,
                "before": previous,
                "after": after,
            }
        )

    def _mandatory_denial(
        self,
        request: _ObservationInput,
        authorize: Callable[[Connection], None] | None,
    ) -> Never:
        """Keep an authenticated denial local even when evidence cannot complete."""
        with self.store.pools.control.begin() as connection:
            self._lock(connection, request, authorize)
            current = self._current(connection, request.agent)
            after, conflict = self._required_denial(request, current)
            if after is not None:
                self._write_observation(
                    connection,
                    request,
                    current,
                    after,
                    sequence=current.sequence if current else 0,
                    conflict=conflict,
                    gap=True,
                )
        raise ServiceFault("journal_capture_pending") from None

    def _required_denial(
        self, request: _ObservationInput, current: _Observation | None
    ) -> tuple[MembershipObservationState | None, bool]:
        """Find a missing protection before recording a permanent evidence gap."""
        try:
            after, conflict = self._after(request, current)
        except ServiceFault as error:
            if error.code in {"stale_membership_authority", "membership_removed"}:
                return None, False
            raise
        if after is None or not after.blocked:
            return None, False
        if current is not None and (
            current.state.blocked
            and after.revision == current.state.revision
            and after.conflictRevision == current.state.conflictRevision
        ):
            return None, False
        return after, conflict

    def _change(
        self,
        request: _ObservationInput,
        authorize: Callable[[Connection], None] | None = None,
    ) -> _Outcome:
        # Replan against moved SQL without renewing the authenticated source fact.
        for _ in range(3):
            try:
                return self._change_once(request, authorize)
            except _ObservationMoved:
                continue
        self._mandatory_denial(request, authorize)

    def _change_once(
        self,
        request: _ObservationInput,
        authorize: Callable[[Connection], None] | None,
    ) -> _Outcome:
        event_id = (
            _change_id([str(request.agent), str(request.actor), request.event.event_id])
            if request.event is not None
            else None
        )
        plan: MembershipObservationPlan | None = None
        saved: AuthorityRelay | None = None
        after: MembershipObservationState | None = None
        enrollment_error: ServiceFault | None = None
        needs_evidence = committed = False
        custody = request.custody_window
        try:
            with self.store.pools.control.begin() as connection:
                self._lock(connection, request, authorize)
                if event_id is not None and request.event is not None:
                    bind_quota_owner(connection, event_id, request.event.sha256)
                receipt = self._receipt(connection, request)
                saved = self.capture.find(connection, event_id) if event_id else None
                if saved is not None:
                    self._check_replay(request, saved, receipt)
                elif receipt is not None and event_id is not None:
                    require_authority_quota_owner(self.store, connection, event_id)
                    publish_storage_quota_after_commit(self.store, connection, event_id)
                    return _Outcome(0, receipt=receipt)
                else:
                    current = self._current(connection, request.agent)
                    after, conflict = self._after(request, current)
                    sequence = current.sequence if current else 0
                    if current is not None and current.gap:
                        needs_evidence = True
                        raise ServiceFault("journal_capture_pending")
                    if after is None:
                        return _Outcome(sequence, receipt=self._record_event(connection, request))
                    enabled = self.capture.enabled(connection)
                    if not after.blocked:
                        if request.expected_sequence is not None and (
                            request.expected_sequence != sequence
                        ):
                            raise ServiceFault("stale_membership_authority")
                        if enabled:
                            self.require_published(
                                connection, request.agent, sequence, permit=False
                            )
                    needs_evidence = enabled and (
                        current is None
                        or current.state != after
                        or (not after.blocked and not sequence)
                    )
                    if needs_evidence:
                        plan = self._plan(request, current, after, conflict, event_id)
                        if current is not None:
                            denial, _ = self._required_denial(request, current)
                            if denial is not None:
                                current = self._hold(
                                    connection,
                                    request.agent,
                                    current,
                                    denial,
                                    may_redeliver=request.event is not None,
                                )
                        try:
                            self.capture.enroll(connection)
                        except ServiceFault as error:
                            if not after.blocked or not capture_unavailable(error):
                                raise
                            # Keep the hold visible while the safety path records the gap.
                            enrollment_error = error
                    else:
                        if enabled and request.event is not None:
                            self.require_published(
                                connection, request.agent, sequence, permit=False
                            )
                        self._write_observation(
                            connection,
                            request,
                            current,
                            after,
                            sequence=sequence,
                            conflict=conflict,
                            gap=False,
                        )
                        receipt = None if conflict else self._record_event(connection, request)
                        return _Outcome(sequence, conflict, receipt)
            if enrollment_error is not None:
                raise enrollment_error
            if saved is not None:
                if event_id is None:
                    raise ServiceFault("journal_capture_pending")
                return self._publish_event(request, authorize, event_id)
            if plan is None or after is None:
                raise ServiceFault("journal_capture_pending")
            if custody is not None and custody.exhausted():
                raise ServiceFault("journal_unavailable")
            deadline = custody.start() if custody is not None else None
            try:
                prepared = self.capture.reserve(plan, deadline=deadline)
            except ServiceFault as error:
                if custody is not None and capture_unavailable(error):
                    custody.failed = True
                raise
            with self.store.pools.control.begin() as connection:
                self._lock(connection, request, authorize)
                change_id = UUID(plan.changeId)
                saved = self.capture.find(connection, change_id)
                if saved is None:
                    quota_binding = (
                        request.event.sha256
                        if request.event is not None
                        else _digest(plan.model_dump(exclude={"changeId", "queryId", "observedAt"}))
                    )
                    bind_quota_owner(connection, observation_quota_owner(plan), quota_binding)
                    actual = self._current(connection, request.agent)
                    if actual != current:
                        denial, _ = self._required_denial(request, actual)
                        if denial is not None:
                            raise _ObservationMoved
                        raise ServiceFault("journal_capture_pending")
                    recorded_at = self._write_observation(
                        connection,
                        request,
                        current,
                        after,
                        sequence=plan.sequence,
                        conflict=conflict,
                        gap=False,
                    )
                    receipt = None if conflict else self._record_event(connection, request)
                    capsule = MembershipObservedCapsule.model_validate(
                        {
                            **plan.model_dump(),
                            "intentHash": prepared.intent.recordHash,
                            "recordedAt": recorded_at.isoformat().replace("+00:00", "Z"),
                            "eventReceiptSha256": _digest(receipt) if receipt is not None else None,
                        }
                    )
                    self.capture.save(connection, prepared, capsule)
                    result = _Outcome(plan.sequence, conflict, receipt)
                elif request.event is not None:
                    result = self._check_replay(request, saved, self._receipt(connection, request))
                else:
                    result = _Outcome(plan.sequence, conflict)
            committed = True
            if request.event is not None:
                return self._publish_event(request, authorize, change_id)
            try:
                self.capture.publish(change_id, deadline=deadline)
            except ServiceFault as error:
                if custody is not None and capture_unavailable(error):
                    custody.failed = True
                raise
            return result
        except ServiceFault as error:
            if (
                needs_evidence
                and not committed
                and after is not None
                and after.blocked
                and capture_unavailable(error)
                and saved is None
            ):
                self._mandatory_denial(request, authorize)
            raise

    def faults(self) -> list[str]:
        """Return finite owner-visible categories without dropping denials behind history."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                return list(
                    connection.execute(
                        text(
                            "SELECT DISTINCT reason_code FROM control.membership_observations "
                            "WHERE blocked UNION SELECT 'identity_revoked' FROM "
                            "control.identity_revocations UNION SELECT 'journal_capture_pending' "
                            "WHERE EXISTS(SELECT 1 FROM control.membership_observations "
                            "WHERE recovery_gap OR recovery_hold) OR EXISTS(SELECT 1 FROM "
                            "control.recovery_authority_outbox WHERE "
                            "topic='membership_observations' AND terminal_receipt IS NULL) LIMIT 16"
                        )
                    ).scalars()
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def facts(self) -> list[dict[str, Any]]:
        """Read bounded compatibility facts; callers expose these only to the local owner."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                return [
                    dict(row)
                    for row in connection.execute(
                        text(
                            "SELECT agent_id,revision,state,blocked OR recovery_hold AS blocked,"
                            "CASE WHEN recovery_hold THEN 'journal_capture_pending' "
                            "ELSE reason_code END AS reason_code FROM "
                            "control.membership_observations ORDER BY agent_id LIMIT 100"
                        )
                    ).mappings()
                ]
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None


class LiveAuthority:
    """Require online status for each exchange and reconcile every five seconds."""

    def __init__(
        self, state: AuthorityStore, network: NetworkClient, *, issuer: str, principal: UUID
    ) -> None:
        """Bind an operator-configured SDK; directory endpoints never select trust."""
        if str(network.network_id) != state.store.settings.network_id:
            raise ValueError("network_binding_mismatch")
        if not isinstance(network.session, ServiceTokenClient):
            raise ValueError("service_network_identity_required")
        if issuer not in {trust.issuer for trust in state.store.settings.trusts}:
            raise ValueError("configured_network_issuer_required")
        self.state, self.network = state, network
        self.session = network.session
        self.issuer, self.principal = issuer, principal
        self._after = UUID(int=0)

    def verify(self, sender: UUID, recipient: UUID) -> MembershipPermit:
        """Query both memberships afresh, persist high-water revisions, then deny nonapproval."""
        agents = list(dict.fromkeys((sender, recipient)))
        try:
            try:
                status = self._status(agents)
            except ServiceFault:
                self.unavailable(agents)
                raise
            sequences, error = self._observe_live(status, active=True)
            if error is not None:
                raise error
            permit = MembershipPermit(
                tuple((UUID(row["agentId"]), row["revision"]) for row in status.members),
                status.started,
                status.trust,
                self.principal,
                self.session.assertion_key.thumbprint(),
                tuple(sequences),
            )
            with self.state.store.pools.ordinary.begin() as connection:
                self.assert_current(connection, permit)
            return permit
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _checked_trust(self, token: str) -> VerifiedTrust:
        trust = issued_token_trust(
            token, self.issuer, self.session.client_id, self.session.proof_key.thumbprint()
        )
        with self.state.store.pools.control.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self._assert_trust(connection, trust, self.session.assertion_key.thumbprint())
        return trust

    def _assert_trust(self, connection: Connection, trust: VerifiedTrust, assertion: str) -> None:
        self.state.store.assert_trust(
            connection,
            trust.issuer,
            trust.issuer_kid,
            trust.client_id,
            trust.proof_thumbprint,
            assertion=assertion,
        )

    def _status(self, agents: list[UUID]) -> _LiveStatus:
        """Pin observation sequence before the authenticated query can race a denial."""
        started = time.monotonic()
        with self.state.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            rows = connection.execute(
                text(
                    "SELECT agent_id,recovery_sequence FROM control.membership_observations "
                    "WHERE agent_id=ANY(:ids)"
                ),
                {"ids": agents},
            )
            sequences = {row.agent_id: row.recovery_sequence for row in rows}
        checked: list[VerifiedTrust] = []

        def inspect_token(token: str) -> None:
            checked.append(self._checked_trust(token))

        result = self.network.status(agents, on_token=inspect_token)
        if not checked:
            raise ServiceFault("network_identity_binding_mismatch")
        return _LiveStatus(
            result["members"],
            sequences,
            started,
            checked[-1],
            result["queryId"],
            _utc_time(result["checkedAt"]),
        )

    def _observe_live(
        self,
        status: _LiveStatus,
        *,
        active: bool,
        custody: _CustodyWindow | None = None,
    ) -> tuple[list[int], ServiceFault | None]:
        # One malformed/stale peer must not roll back a learned valid suspension
        # of another. Each independently authenticated fact commits separately.
        first_error: ServiceFault | None = None
        sequences = []
        assertion = self.session.assertion_key.thumbprint()

        def authorize(connection: Connection) -> None:
            self._assert_trust(connection, status.trust, assertion)

        requests = []
        for row in status.members:
            agent = UUID(row["agentId"])
            requests.append(
                _ObservationInput(
                    agent,
                    "live",
                    status=row,
                    actor=self.principal,
                    expected_sequence=status.sequences.get(agent, 0),
                    started=status.started,
                    active=active,
                    query_id=status.query_id,
                    observed_at=status.observed_at,
                    custody_window=custody,
                )
            )
        self.state.hold_live_denials(requests, authorize)
        for request in requests:
            try:
                outcome = self.state._change(request, authorize)
                if outcome.conflict:
                    raise ServiceFault("membership_revision_conflict", 409)
                sequences.append(outcome.sequence)
            except ServiceFault as error:
                first_error = first_error or error
        return sequences, first_error

    def deactivate(self, agent: UUID) -> None:
        """Stop polling a peer after its last owning collaboration closes; retain history."""
        try:
            with self.state.store.pools.control.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.membership_observations SET active=false WHERE agent_id=:id"
                    ),
                    {"id": agent},
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def assert_current(self, connection: Connection, permit: MembershipPermit) -> None:
        """Recheck under the storage lock immediately before a local dispatch claim.

        A remote suspension after its response can still race the send. This
        check serializes known local events only; it never claims cross-host atomicity.
        """
        if time.monotonic() - permit.started >= 5:
            raise ServiceFault("stale_membership_authority")
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        if (
            permit.principal != self.principal
            or permit.trust.issuer != self.issuer
            or permit.trust.client_id != self.session.client_id
            or permit.trust.proof_thumbprint != self.session.proof_key.thumbprint()
            or permit.assertion_thumbprint != self.session.assertion_key.thumbprint()
        ):
            raise ServiceFault("network_identity_binding_mismatch")
        self._assert_trust(connection, permit.trust, permit.assertion_thumbprint)
        for (agent, revision), sequence in zip(
            permit.members, permit.observation_sequences, strict=True
        ):
            approved = connection.execute(
                text(
                    "SELECT recovery_sequence FROM control.membership_observations "
                    "WHERE agent_id=:id AND revision=:revision AND state='approved' "
                    "AND NOT blocked AND NOT recovery_gap AND NOT recovery_hold "
                    "AND checked_at>clock_timestamp()-interval '5 seconds'"
                ),
                {"id": agent, "revision": revision},
            ).scalar_one_or_none()
            if approved != sequence:
                raise ServiceFault("membership_not_approved", 403)
            self.state.require_published(connection, agent, sequence)

    def unavailable(self, agents: list[UUID], *, custody: _CustodyWindow | None = None) -> None:
        """Retain owner-visible uncertainty without changing authority revision or work state."""
        first_error: ServiceFault | None = None
        try:
            if not self.state.start_outage(agents):
                return
            if custody is None:
                custody = _CustodyWindow()
            for index, agent in enumerate(agents):
                if custody.exhausted():
                    self.state.finish_outage_without_custody(agents[index:])
                    first_error = first_error or ServiceFault("journal_capture_pending")
                    break
                request = _ObservationInput(agent, "unavailable", custody_window=custody)
                try:
                    self.state._change(request)
                except ServiceFault as error:
                    first_error = first_error or error
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        if first_error is not None:
            raise first_error

    def reconcile(self) -> None:
        """Poll one bounded active batch; historical event subjects never consume the poll.

        The durable active compatibility set survives restart. Task ownership will
        maintain activation/deactivation and integrated load qualification in its
        owning tickets. Polling grants no reusable exchange permit.
        """
        try:
            with self.state.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                rows = list(
                    connection.execute(
                        text(
                            "SELECT agent_id FROM control.membership_observations WHERE active "
                            "AND agent_id>:after ORDER BY agent_id LIMIT 50"
                        ),
                        {"after": self._after},
                    ).scalars()
                )
            if not rows:
                self._after = UUID(int=0)
                return
            # Advance before own-status/own-only early returns. Otherwise a local
            # UUID in the final page can pin the cursor and starve all peers.
            self._after = rows[-1] if len(rows) == 50 else UUID(int=0)
            custody = _CustodyWindow()
            try:
                own = UUID(self.state.store.settings.instance_id)
                own_status = self._status([own])
                _, error = self._observe_live(own_status, active=False, custody=custody)
                if error is not None:
                    raise error
                if own_status.members[0]["state"] != "approved":
                    return
                others = [agent for agent in rows if agent != own]
                if not others:
                    return
                result = self._status(others)
            except ServiceFault:
                self.unavailable(rows, custody=custody)
                raise
            _, error = self._observe_live(result, active=False, custody=custody)
            if error is not None:
                raise error
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
