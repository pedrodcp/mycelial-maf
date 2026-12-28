"""Capture first provider decisions before acknowledging released request capacity.

An observation is distinct from issuance and claim. Its original provider clock,
before/after record bindings and unchanged cumulative charge survive source
rollback and reply loss. Pending publication blocks both allocation use and goal
slot reuse; historical publication never grants a new request or execution.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.peer_access import require_peer
from mycelial.services.recovery_accounting import (
    AllocationCapture,
    _profile,
    allocation_ended,
    require_issued_allocation_publication,
)
from mycelial.services.recovery_accounting import _relay as issue_relay
from mycelial.services.recovery_allocation_claim import _claim as claim_relay
from mycelial.services.recovery_allocation_claim import (
    require_allocation_claim_publication,
)
from mycelial.services.recovery_allocation_limits import latest_allocation_limits
from mycelial.services.recovery_journal import (
    AllocationObservationIntentRequest,
    AllocationObservationTransactionState,
    AllocationObservedCapsule,
    AppendReceipt,
    ClientProfile,
    JournalClient,
    allocation_observation_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore

OBSERVATION_BYTES = 16384
MAX_OBSERVATIONS = 4096


@dataclass(frozen=True)
class _Observation:
    capsule: AllocationObservedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def require_observation_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Do not expose a changed decision before its exact independent terminal exists."""
    captured = _observation(connection, allocation)
    if captured is not None:
        _verify_observation(_profile(store, connection).value, captured)
    from mycelial.services.recovery_allocation_task import require_task_publication

    require_task_publication(store, connection, allocation)


def goal_observation_pending(store: ControlStore, connection: Connection, goal: UUID) -> bool:
    """Conservatively retain capacity when local publication cannot be authenticated.

    Mandatory stopping/expiry may retain capacity conservatively while committing
    its denial. It must not roll back because custody or its profile is unavailable.
    """
    try:
        require_goal_observation_publication(store, connection, goal)
    except ServiceFault:
        return True
    return False


def require_goal_observation_publication(
    store: ControlStore, connection: Connection, goal: UUID
) -> None:
    """Block reuse of locally released goal capacity until publication completes."""
    rows = list(
        connection.execute(
            text(
                "SELECT allocation_id,observation,intent_receipt,terminal_receipt "
                "FROM control.recovery_allocation_observations WHERE goal_id=:goal "
                "ORDER BY allocation_id LIMIT :limit"
            ),
            {"goal": goal, "limit": MAX_OBSERVATIONS + 1},
        ).mappings()
    )
    if len(rows) > MAX_OBSERVATIONS:
        raise ServiceFault("journal_capture_pending")
    if rows:
        profile = _profile(store, connection).value
        for row in rows:
            _verify_observation(profile, _parse_observation(row))
    from mycelial.services.recovery_allocation_task import require_goal_task_publication

    require_goal_task_publication(store, connection, goal)


def _hash(record: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(record)).hexdigest()


def _observation(connection: Connection, allocation: UUID) -> _Observation | None:
    row = (
        connection.execute(
            text(
                "SELECT allocation_id,observation,intent_receipt,terminal_receipt "
                "FROM control.recovery_allocation_observations WHERE allocation_id=:id"
            ),
            {"id": allocation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    return _parse_observation(row)


def _parse_observation(row: RowMapping) -> _Observation:
    """Check the exact plan, transaction and receipt pair for single or goal-wide use."""
    try:
        state = AllocationObservationTransactionState(
            state="pending" if row["terminal_receipt"] is None else "committed",
            observation=row["observation"],
            intentReceipt=row["intent_receipt"],
            terminalReceipt=row["terminal_receipt"],
        )
        if state.observation.allocationId != str(row["allocation_id"]):
            raise ValueError
        return _Observation(state.observation, state.intentReceipt, state.terminalReceipt)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify_observation(profile: ClientProfile, captured: _Observation) -> None:
    """Authenticate saved progress without custody RPCs while source locks are held."""
    verify_append_receipt(profile, captured.intent)
    if captured.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, captured.terminal)


def _decision(capsule: AllocationObservedCapsule) -> dict[str, Any]:
    return dict(capsule.model_dump(mode="json")["acceptanceObservation"])


def _record(record: dict[str, Any], capsule: AllocationObservedCapsule) -> dict[str, Any]:
    updated = {
        **record,
        "acceptanceObservation": _decision(capsule),
        "revision": capsule.afterAllocationRevision,
    }
    validate_record("AllocationRecord", updated)
    return updated


class AllocationObservationCapture:
    """Capture first decisions from authenticated callbacks or live provider queries."""

    def __init__(
        self,
        allocations: AllocationStore,
        *,
        reconciliation: tuple[MembershipPermit, MembershipPermit] | None = None,
    ) -> None:
        """Reuse the actual owning source, provider checks and goal authority locks."""
        self.allocations, self.store, self.goals = allocations, allocations.store, allocations.goals
        self.reconciliation = reconciliation

    def _authorize(
        self, connection: Connection, identity: AuthenticatedIdentity, allocation: UUID
    ) -> dict[str, Any]:
        self.goals.lock(connection)
        # This publisher may resolve its own observation. Every other owning
        # load retains the general observation barrier.
        row = self.allocations._load(connection, allocation, historical_observation=True)
        binding = row["record"]["binding"]
        if self.reconciliation is None:
            self.allocations._peer(
                connection, identity, "peer:budget:claim", binding["recipientAgentId"]
            )
        else:
            actor = require_peer(self.store, connection, identity, "peer:budget:allocate")
            if str(actor) not in {binding["requesterAgentId"], binding["recipientAgentId"]}:
                raise ServiceFault("not_found", 404)
            self.allocations._current(connection, self.reconciliation)
        _profile(self.store, connection)
        require_issued_allocation_publication(self.store, connection, allocation)
        require_allocation_claim_publication(self.store, connection, allocation)
        self.store.accounting.require(connection, "request_allocations", allocation)
        return row

    def _validate_decision(
        self, connection: Connection, row: dict[str, Any], observation: dict[str, Any]
    ) -> None:
        record = row["record"]
        provider = record["binding"]["recipientAgentId"]
        if observation["state"] == "unknown" or observation.get("reportedByAgentId") != provider:
            raise ServiceFault("forbidden", 403)
        if "taskRef" in observation and observation["taskRef"]["agentId"] != provider:
            raise ServiceFault("forbidden", 403)
        observed = datetime.fromisoformat(observation["observedAt"])
        if observed < datetime.fromisoformat(record["issuedAt"]) or observed > datetime.now(UTC):
            raise ServiceFault("invalid_request", 400)
        if observation["state"] == "accepted":
            root = self.goals.load(connection, row["goal_id"])
            if record["state"] != "claimed" or observed >= datetime.fromisoformat(
                record["expiresAt"]
            ):
                raise ServiceFault("conflict", 409)
            if (
                record["binding"]["scope"] == "goal_plan"
                and root["scope_closed_at"] is not None
                and observed >= root["scope_closed_at"]
            ) or (
                "claimClosedAt" in record
                and observed >= datetime.fromisoformat(record["claimClosedAt"])
            ):
                raise ServiceFault("goal_stopped", 403)

    def _spent(self, connection: Connection, capsule: AllocationObservedCapsule) -> None:
        used = self.goals.load(connection, UUID(capsule.goalId))["record"]["workBudget"][
            "requestsUsed"
        ]
        if used < capsule.minimumRequestsUsed:
            raise ServiceFault("accounting_plan_stale", 409)

    def _plan(
        self,
        connection: Connection,
        row: dict[str, Any],
        observation: dict[str, Any],
        continuation_open: bool,
    ) -> AllocationObservedCapsule:
        record = row["record"]
        allocation = row["allocation_id"]
        issue, claim = issue_relay(connection, allocation), claim_relay(connection, allocation)
        if (
            issue is None
            or issue.terminal is None
            or record["acceptanceObservation"] != {"state": "unknown"}
            or "claimClosedAt" in record
            or not row["reservation_held"]
            or row["continuation_open"]
        ):
            raise ServiceFault("accounting_observation_unavailable", 409)
        if claim is None:
            if (
                observation["state"] == "accepted"
                or record["state"] != "issued"
                or record["revision"] != 1
                or _hash(record) != issue.plan.allocationRecordSha256
            ):
                raise ServiceFault("accounting_observation_unavailable", 409)
        else:
            if claim.terminal is None or record["state"] != "claimed":
                raise ServiceFault("accounting_observation_unavailable", 409)
            limits = latest_allocation_limits(self.store, connection, allocation)
            if limits is None:
                revision, record_hash = (
                    claim.capsule.afterAllocationRevision,
                    claim.capsule.afterRecordSha256,
                )
            else:
                if (
                    limits.phase != "claimed"
                    or limits.anchorRecordHash != claim.terminal.recordHash
                ):
                    raise ServiceFault("accounting_observation_unavailable", 409)
                revision, record_hash = limits.revision, limits.recordSha256
            if (record["revision"], _hash(record)) != (revision, record_hash):
                raise ServiceFault("accounting_observation_unavailable", 409)
        after = {**record, "acceptanceObservation": observation, "revision": record["revision"] + 1}
        validate_record("AllocationRecord", after)
        capsule = AllocationObservedCapsule.model_validate(
            {
                "kind": "allocation_observed",
                "intentHash": "0" * 64,
                "goalId": str(row["goal_id"]),
                "allocationId": str(allocation),
                "requesterAgentId": record["binding"]["requesterAgentId"],
                "requestId": record["binding"]["requestId"],
                "bindingSha256": row["binding_sha256"],
                "beforeAllocationRevision": record["revision"],
                "afterAllocationRevision": after["revision"],
                "beforeRecordSha256": _hash(record),
                "afterRecordSha256": _hash(after),
                "acceptanceObservation": observation,
                "minimumRequestsUsed": issue.plan.afterRequestsUsed,
                "reservationHeld": observation["state"] == "accepted",
                "continuationOpen": observation["state"] == "accepted" and continuation_open,
                "unitsCharged": 1,
            }
        )
        self._spent(connection, capsule)
        return capsule

    def _publish(
        self, identity: AuthenticatedIdentity, client: JournalClient, captured: _Observation
    ) -> None:
        capsule = captured.capsule
        publish_storage_quota(self.store, UUID(captured.intent.transactionId))
        terminal = client.commit_intent(
            captured.intent, capsule.model_copy(update={"intentHash": captured.intent.recordHash})
        )
        with self.store.pools.control.begin() as connection:
            row = self._authorize(connection, identity, UUID(capsule.allocationId))
            self._spent(connection, capsule)
            if (
                row["binding_sha256"] != capsule.bindingSha256
                or row["record"]["revision"] < capsule.afterAllocationRevision
                or row["record"]["acceptanceObservation"] != _decision(capsule)
            ):
                raise ServiceFault("journal_capture_pending")
            connection.execute(
                text(
                    "UPDATE control.recovery_allocation_observations "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE allocation_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": UUID(capsule.allocationId), "receipt": terminal.model_dump_json()},
            )
            persisted = _observation(connection, UUID(capsule.allocationId))
            if persisted is None and allocation_ended(
                self.store, connection, UUID(capsule.allocationId)
            ):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def observe(
        self,
        identity: AuthenticatedIdentity,
        allocation: UUID,
        observation: dict[str, Any],
        *,
        continuation_open: bool = True,
    ) -> dict[str, Any]:
        """Publish one original provider decision without refunding its charged unit."""
        try:
            with self.store.pools.control.begin() as connection:
                row = self._authorize(connection, identity, allocation)
                self._validate_decision(connection, row, observation)
                profile = _profile(self.store, connection)
                AllocationCapture(self.allocations)._enroll(connection, profile)
                captured = _observation(connection, allocation)
                if captured is not None:
                    if _decision(captured.capsule) != observation:
                        raise ServiceFault("conflict", 409)
                    proposal = captured.capsule
                elif allocation_ended(self.store, connection, allocation):
                    # Its relays are gone. The record still holds the first decision.
                    if row["record"]["acceptanceObservation"] == observation:
                        return dict(row["record"])
                    raise ServiceFault("conflict", 409)
                else:
                    proposal = self._plan(connection, row, observation, continuation_open)
            with JournalClient(profile.path) as client:
                if captured is None:
                    reserved = client.reserve_allocation_observation(
                        AllocationObservationIntentRequest(
                            transactionId=allocation_observation_transaction_id(
                                profile.value.authorityRef, str(allocation)
                            ),
                            observation=proposal,
                        )
                    )
                    capsule, intent = reserved.observation, reserved.intentReceipt
                    if capsule != proposal:
                        raise ServiceFault("journal_identity_mismatch", 403)
                    with self.store.pools.control.begin() as connection:
                        row = self._authorize(connection, identity, allocation)
                        self._validate_decision(connection, row, observation)
                        captured = _observation(connection, allocation)
                        if captured is None:
                            if (
                                self._plan(connection, row, observation, continuation_open)
                                != capsule
                            ):
                                raise ServiceFault("accounting_plan_stale", 409)
                            after = _record(row["record"], capsule)
                            if _hash(after) != capsule.afterRecordSha256:
                                raise ServiceFault("journal_identity_mismatch", 403)
                            if (
                                connection.execute(
                                    text(
                                        "SELECT count(*) FROM "
                                        "control.recovery_allocation_observations"
                                    )
                                ).scalar_one()
                                >= MAX_OBSERVATIONS
                            ):
                                raise ServiceFault("journal_capacity_exceeded", 429)
                            bind_quota_owner(
                                connection, UUID(intent.transactionId), capsule.stable_binding()
                            )
                            charge(connection, OBSERVATION_BYTES, 0, safety=True, admission=False)
                            row.update(record=after, reservation_held=capsule.reservationHeld)
                            self.allocations._save(connection, row)
                            connection.execute(
                                text(
                                    "UPDATE control.request_allocations "
                                    "SET continuation_open=:open WHERE allocation_id=:id"
                                ),
                                {"id": allocation, "open": capsule.continuationOpen},
                            )
                            connection.execute(
                                text(
                                    "INSERT INTO control.recovery_allocation_observations VALUES "
                                    "(:allocation,:goal,:transaction,CAST(:observation AS jsonb),"
                                    "CAST(:intent AS jsonb),NULL)"
                                ),
                                {
                                    "allocation": allocation,
                                    "goal": row["goal_id"],
                                    "transaction": UUID(intent.transactionId),
                                    "observation": capsule.model_dump_json(),
                                    "intent": intent.model_dump_json(),
                                },
                            )
                            captured = _Observation(capsule, intent, None)
                        elif captured.capsule != capsule or captured.intent != intent:
                            raise ServiceFault("journal_capture_pending")
                self._publish(identity, client, captured)
            with self.store.pools.control.begin() as connection:
                row = self._authorize(connection, identity, allocation)
                require_observation_publication(self.store, connection, allocation)
                return dict(row["record"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_request", 400) from None
