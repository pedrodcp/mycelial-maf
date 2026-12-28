"""Reconcile accepted-task authority without refunding usage or inferring stopping.

The authenticated provider supplies current task facts. Independent custody pins
the exact source CAS before SQL and its terminal before released capacity is used.
Local progress is never substituted for signed evidence, including older history.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import MembershipPermit
from mycelial.services.peer_access import require_peer
from mycelial.services.recovery_accounting import (
    _profile,
    allocation_ended,
    require_issued_allocation_publication,
)
from mycelial.services.recovery_allocation_claim import require_allocation_claim_publication
from mycelial.services.recovery_allocation_limits import latest_allocation_limits
from mycelial.services.recovery_allocation_observation import _observation, _verify_observation
from mycelial.services.recovery_journal import (
    AllocationObservationTransactionState,
    AllocationObservedCapsule,
    AllocationTaskIntent,
    AllocationTaskReconciledCapsule,
    AllocationTaskState,
    AllocationTaskTransactionState,
    AppendReceipt,
    EntityRef,
    JournalClient,
    ProviderAcceptedObservation,
    allocation_task_transaction_id,
    validate_allocation_task_parent,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore

MAX_TRANSITIONS = 4096
RELAY_BYTES = 16384


@dataclass(frozen=True)
class _Relay:
    capsule: AllocationTaskReconciledCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _history(
    store: ControlStore,
    connection: Connection,
    identifier: UUID,
    *,
    goal: bool = False,
    allow_pending: bool = False,
) -> list[_Relay]:
    """Authenticate one bounded joined history, its parents and actual source state."""
    rows = list(
        connection.execute(
            text(
                "SELECT t.allocation_id,t.capsule,t.intent_receipt,t.terminal_receipt,"
                "o.observation,o.intent_receipt AS acceptance_intent,"
                "o.terminal_receipt AS acceptance_terminal,a.record AS source_record,"
                "a.reservation_held AS source_held,a.continuation_open AS source_open "
                "FROM control.recovery_allocation_tasks t LEFT JOIN "
                "control.recovery_allocation_observations o USING(allocation_id) "
                "JOIN control.request_allocations a USING(allocation_id) "
                "WHERE ((CAST(:goal AS boolean) AND t.goal_id=:id) OR "
                "(NOT CAST(:goal AS boolean) AND t.allocation_id=:id)) "
                "ORDER BY t.allocation_id,t.before_revision LIMIT :limit"
            ),
            {"id": identifier, "goal": goal, "limit": MAX_TRANSITIONS + 1},
        ).mappings()
    )
    if len(rows) > MAX_TRANSITIONS:
        raise ServiceFault("journal_capture_pending")
    if not rows:
        return []
    profile = _profile(store, connection).value
    parents: dict[
        str, tuple[AllocationObservedCapsule | AllocationTaskReconciledCapsule, AppendReceipt]
    ] = {}
    latest: dict[str, tuple[_Relay, RowMapping]] = {}
    pending: set[str] = set()
    result: list[_Relay] = []
    for row in rows:
        try:
            state = AllocationTaskTransactionState(
                state="pending" if row["terminal_receipt"] is None else "committed",
                reconciliation=row["capsule"],
                intentReceipt=row["intent_receipt"],
                terminalReceipt=row["terminal_receipt"],
            )
            capsule = state.reconciliation
            if capsule.allocationId != str(row["allocation_id"]):
                raise ValueError
            key = capsule.allocationId
            if key in pending:
                raise ServiceFault("journal_capture_pending")
            if key not in parents:
                accepted = AllocationObservationTransactionState(
                    state="committed",
                    observation=row["observation"],
                    intentReceipt=row["acceptance_intent"],
                    terminalReceipt=row["acceptance_terminal"],
                )
                verify_append_receipt(profile, accepted.intentReceipt)
                if accepted.terminalReceipt is None:
                    raise ServiceFault("journal_capture_pending")
                verify_append_receipt(profile, accepted.terminalReceipt)
                parents[key] = (accepted.observation, accepted.terminalReceipt)
            parent, receipt = parents[key]
            limits = None
            if isinstance(parent, AllocationObservedCapsule):
                limit_state = latest_allocation_limits(store, connection, UUID(key))
                if limit_state is not None and limit_state.anchorRecordHash == receipt.recordHash:
                    limits = limit_state
            validate_allocation_task_parent(capsule, parent, limits)
            if (capsule.previousTransactionId, capsule.previousRecordHash) != (
                receipt.transactionId,
                receipt.recordHash,
            ):
                raise ValueError
            verify_append_receipt(profile, state.intentReceipt)
            if state.terminalReceipt is None:
                if not allow_pending:
                    raise ServiceFault("journal_capture_pending")
                pending.add(key)
            else:
                verify_append_receipt(profile, state.terminalReceipt)
                parents[key] = (capsule, state.terminalReceipt)
            relay = _Relay(capsule, state.intentReceipt, state.terminalReceipt)
            result.append(relay)
            latest[key] = (relay, row)
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
    for relay, row in latest.values():
        if (
            _hash(row["source_record"]) != relay.capsule.afterRecordSha256
            or row["source_held"] != relay.capsule.reservationHeld
            or row["source_open"] != relay.capsule.continuationOpen
        ):
            raise ServiceFault("accounting_task_reconciliation_required", 409)
    return result


def require_task_publication(store: ControlStore, connection: Connection, allocation: UUID) -> None:
    """Deny allocation use while any retained task reconciliation lacks authentic custody."""
    _history(store, connection, allocation)


def require_goal_task_publication(store: ControlStore, connection: Connection, goal: UUID) -> None:
    """Deny goal slot reuse while a task release has pending or invalid retained proof."""
    _history(store, connection, goal, goal=True)


def _facts(view: dict[str, Any]) -> AllocationTaskState:
    # These two observations are calculated from separate live ledgers and may
    # advance without changing the provider's durable task revision.
    core = {key: value for key, value in view.items() if key != "externalEffectState"}
    core["cancellation"] = {
        key: value for key, value in view["cancellation"].items() if key != "childrenStopState"
    }
    return AllocationTaskState(
        revision=view["revision"],
        viewSha256=_hash(view),
        coreSha256=_hash(core),
        lifecycle=view["lifecycle"],
        cancellationState=view["cancellation"]["state"],
        executionState=view["executionObservation"]["state"],
        childrenStopState=view["cancellation"]["childrenStopState"],
        externalEffectState=view.get("externalEffectState", "unknown"),
    )


class AllocationTaskCapture:
    """Retain monotonic continuation/settlement changes from an authenticated live task."""

    def __init__(
        self, allocations: AllocationStore, permits: tuple[MembershipPermit, MembershipPermit]
    ) -> None:
        """Bind the owning source, current membership permits and existing budget checks."""
        self.allocations, self.store, self.goals = allocations, allocations.store, allocations.goals
        self.permits = permits

    def _authorize(
        self, connection: Connection, identity: AuthenticatedIdentity, allocation: UUID
    ) -> dict[str, Any]:
        self.goals.lock(connection)
        actor = require_peer(self.store, connection, identity, "peer:budget:allocate")
        row = self.allocations._load(connection, allocation, historical_observation=True)
        if str(actor) not in {
            row["record"]["binding"]["requesterAgentId"],
            row["record"]["binding"]["recipientAgentId"],
        }:
            raise ServiceFault("not_found", 404)
        self.allocations._current(connection, self.permits)
        _profile(self.store, connection)
        require_issued_allocation_publication(self.store, connection, allocation)
        require_allocation_claim_publication(self.store, connection, allocation)
        self.store.accounting.require(connection, "request_allocations", allocation)
        accepted = _observation(connection, allocation)
        if accepted is None and allocation_ended(self.store, connection, allocation):
            return row
        if accepted is None or not isinstance(
            accepted.capsule.acceptanceObservation, ProviderAcceptedObservation
        ):
            raise ServiceFault("accounting_task_reconciliation_unavailable", 409)
        _verify_observation(_profile(self.store, connection).value, accepted)
        if (
            self.goals.load(connection, row["goal_id"])["record"]["workBudget"]["requestsUsed"]
            < accepted.capsule.minimumRequestsUsed
        ):
            raise ServiceFault("accounting_plan_stale", 409)
        return row

    def _publish(
        self, identity: AuthenticatedIdentity, client: JournalClient, relay: _Relay
    ) -> None:
        publish_storage_quota(self.store, UUID(relay.intent.transactionId))
        terminal = client.commit_intent(
            relay.intent, relay.capsule.model_copy(update={"intentHash": relay.intent.recordHash})
        )
        allocation = UUID(relay.capsule.allocationId)
        with self.store.pools.control.begin() as connection:
            self._authorize(connection, identity, allocation)
            history = _history(self.store, connection, allocation, allow_pending=True)
            if not history and allocation_ended(self.store, connection, allocation):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if not history or history[-1].capsule != relay.capsule:
                raise ServiceFault("journal_capture_pending")
            connection.execute(
                text(
                    "UPDATE control.recovery_allocation_tasks "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE transaction_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": UUID(relay.intent.transactionId), "receipt": terminal.model_dump_json()},
            )
            persisted = _history(self.store, connection, allocation)
            if not persisted or persisted[-1].terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def reconcile(
        self, identity: AuthenticatedIdentity, allocation: UUID, view: dict[str, Any]
    ) -> dict[str, Any]:
        """Close at most two monotonic flags, preserving all original accounting and IDs."""
        try:
            facts = _facts(view)
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("invalid_service_response") from None
        try:
            # At most one earlier pending closure plus one newer stricter target
            # can be needed. No growing provider/journal tail is drained here.
            for _ in range(2):
                with self.store.pools.control.begin() as connection:
                    row = self._authorize(connection, identity, allocation)
                    profile = _profile(self.store, connection)
                    accepted = _observation(connection, allocation)
                    if accepted is None and allocation_ended(self.store, connection, allocation):
                        # Its relays are gone. The record still names the accepted task.
                        decision = row["record"]["acceptanceObservation"]
                        if decision.get("taskRef") != view["taskRef"]:
                            raise ServiceFault("invalid_service_response")
                        return dict(row["record"])
                    if accepted is None or accepted.terminal is None:
                        raise ServiceFault("journal_capture_pending")
                    observation = accepted.capsule.acceptanceObservation
                    if (
                        not isinstance(observation, ProviderAcceptedObservation)
                        or observation.taskRef.model_dump() != view["taskRef"]
                    ):
                        raise ServiceFault("invalid_service_response")
                    history = _history(self.store, connection, allocation, allow_pending=True)
                    relay = history[-1] if history and history[-1].terminal is None else None
                    if history:
                        try:
                            history[-1].capsule.taskState.require_successor(facts)
                        except ValueError:
                            raise ServiceFault("accounting_task_evidence_conflict", 409) from None
                    if relay is None:
                        target = (
                            row["reservation_held"] and not facts.settled(),
                            row["continuation_open"] and facts.continuation_open(),
                        )
                        if target == (row["reservation_held"], row["continuation_open"]):
                            return dict(row["record"])
                        parent = history[-1].capsule if history else accepted.capsule
                        receipt = history[-1].terminal if history else accepted.terminal
                        if receipt is None:
                            raise ServiceFault("journal_capture_pending")
                        after = {**row["record"], "revision": row["record"]["revision"] + 1}
                        proposal = AllocationTaskReconciledCapsule(
                            kind="allocation_task_reconciled",
                            intentHash="0" * 64,
                            goalId=str(row["goal_id"]),
                            allocationId=str(allocation),
                            bindingSha256=row["binding_sha256"],
                            taskRef=observation.taskRef,
                            previousTransactionId=receipt.transactionId,
                            previousRecordHash=receipt.recordHash,
                            beforeAllocationRevision=row["record"]["revision"],
                            afterAllocationRevision=after["revision"],
                            beforeRecordSha256=_hash(row["record"]),
                            afterRecordSha256=_hash(after),
                            beforeReservationHeld=row["reservation_held"],
                            beforeContinuationOpen=row["continuation_open"],
                            reservationHeld=target[0],
                            continuationOpen=target[1],
                            minimumRequestsUsed=accepted.capsule.minimumRequestsUsed,
                            unitsCharged=1,
                            taskState=facts,
                        )
                        prior_limits = latest_allocation_limits(self.store, connection, allocation)
                        limits = (
                            prior_limits
                            if prior_limits is not None
                            and prior_limits.anchorRecordHash == receipt.recordHash
                            else None
                        )
                        validate_allocation_task_parent(proposal, parent, limits)
                with JournalClient(profile.path) as client:
                    if relay is None:
                        transaction = allocation_task_transaction_id(
                            profile.value.authorityRef, proposal
                        )
                        reserved = client.reserve_task_reconciliation(
                            AllocationTaskIntent(
                                transactionId=transaction,
                                bindingSha256=proposal.transition_binding(),
                                requestBindingSha256=proposal.stable_binding(),
                                scopes=["accounting"],
                                entities=[
                                    EntityRef(family="goals", id=proposal.goalId),
                                    EntityRef(family="request_allocations", id=str(allocation)),
                                ],
                                reconciliation=proposal,
                            )
                        )
                        capsule, intent = reserved.reconciliation, reserved.intentReceipt
                        try:
                            capsule.taskState.require_successor(facts)
                        except ValueError:
                            raise ServiceFault("accounting_task_evidence_conflict", 409) from None
                        with self.store.pools.control.begin() as connection:
                            row = self._authorize(connection, identity, allocation)
                            if _profile(self.store, connection).sha256 != profile.sha256:
                                raise ServiceFault("journal_identity_mismatch", 403)
                            history = _history(
                                self.store, connection, allocation, allow_pending=True
                            )
                            existing = next(
                                (
                                    item
                                    for item in history
                                    if item.intent.transactionId == transaction
                                ),
                                None,
                            )
                            if existing is not None:
                                relay = existing
                            else:
                                if (
                                    row["record"]["revision"] != capsule.beforeAllocationRevision
                                    or _hash(row["record"]) != capsule.beforeRecordSha256
                                    or (row["reservation_held"], row["continuation_open"])
                                    != (
                                        capsule.beforeReservationHeld,
                                        capsule.beforeContinuationOpen,
                                    )
                                ):
                                    raise ServiceFault("accounting_plan_stale", 409)
                                if (
                                    connection.execute(
                                        text(
                                            "SELECT count(*) FROM control.recovery_allocation_tasks"
                                        )
                                    ).scalar_one()
                                    >= MAX_TRANSITIONS
                                ):
                                    raise ServiceFault("journal_capacity_exceeded", 429)
                                bind_quota_owner(
                                    connection, UUID(intent.transactionId), capsule.stable_binding()
                                )
                                charge(connection, RELAY_BYTES, 0, safety=True, admission=False)
                                after = {
                                    **row["record"],
                                    "revision": capsule.afterAllocationRevision,
                                }
                                if _hash(after) != capsule.afterRecordSha256:
                                    raise ServiceFault("journal_identity_mismatch", 403)
                                row.update(record=after, reservation_held=capsule.reservationHeld)
                                self.allocations._save(connection, row)
                                connection.execute(
                                    text(
                                        "UPDATE control.request_allocations "
                                        "SET continuation_open=:open "
                                        "WHERE allocation_id=:id"
                                    ),
                                    {"open": capsule.continuationOpen, "id": allocation},
                                )
                                connection.execute(
                                    text(
                                        "INSERT INTO control.recovery_allocation_tasks VALUES "
                                        "(:tx,:allocation,:goal,:before,CAST(:capsule AS jsonb),"
                                        "CAST(:intent AS jsonb),NULL)"
                                    ),
                                    {
                                        "tx": UUID(transaction),
                                        "allocation": allocation,
                                        "goal": row["goal_id"],
                                        "before": capsule.beforeAllocationRevision,
                                        "capsule": capsule.model_dump_json(),
                                        "intent": intent.model_dump_json(),
                                    },
                                )
                                relay = _Relay(capsule, intent, None)
                    self._publish(identity, client, relay)
            with self.store.pools.control.begin() as connection:
                row = self._authorize(connection, identity, allocation)
                _history(self.store, connection, allocation)
                return dict(row["record"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValueError, TypeError, ValidationError:
            raise ServiceFault("invalid_request", 400) from None
