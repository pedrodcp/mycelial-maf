"""Close proven unclaimed acceptance windows without refunding cumulative usage.

The first independently committed issuance supplies the minimum spent floor.
Closure changes only the allocation's claim window/reservation and its immutable
relay. No missing row, timeout, lease or uncertain provider effect proves closure.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.recovery_accounting import _profile, allocation_ended
from mycelial.services.recovery_accounting import _relay as issue_relay
from mycelial.services.recovery_journal import (
    AllocationClaimClosedCapsule,
    AllocationClaimCloseIntentRequest,
    AppendReceipt,
    ClientProfile,
    JournalClient,
    TransactionState,
    allocation_close_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import ParentAuthority
    from mycelial.services.recovery_accounting import AllocationCapture

MAX_BATCH = 64
MAX_CLOSURES = 4096
CLOSURE_BYTES = 16384


@dataclass(frozen=True)
class _Closure:
    capsule: AllocationClaimClosedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def require_goal_closure_publication(
    store: ControlStore, connection: Connection, goal: UUID
) -> None:
    """Do not reuse released capacity before every local closure has terminal custody."""
    rows = list(
        connection.execute(
            text(
                "SELECT allocation_id,capsule,intent_receipt,terminal_receipt "
                "FROM control.recovery_allocation_closures WHERE goal_id=:goal "
                "ORDER BY allocation_id LIMIT :limit"
            ),
            {"goal": goal, "limit": MAX_CLOSURES + 1},
        ).mappings()
    )
    if len(rows) > MAX_CLOSURES:
        raise ServiceFault("journal_capture_pending")
    if rows:
        profile = _profile(store, connection).value
        for row in rows:
            _verify_closure(profile, _parse_closure(row))


def _closure(connection: Connection, allocation: UUID) -> _Closure | None:
    row = (
        connection.execute(
            text(
                "SELECT allocation_id,capsule,intent_receipt,terminal_receipt "
                "FROM control.recovery_allocation_closures WHERE allocation_id=:id"
            ),
            {"id": allocation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    return _parse_closure(row)


def _parse_closure(row: RowMapping) -> _Closure:
    """Validate the exact retained closure and its typed receipt pair once per row."""
    try:
        capsule = AllocationClaimClosedCapsule.model_validate(row["capsule"])
        state = TransactionState(
            state="pending" if row["terminal_receipt"] is None else "committed",
            intentReceipt=row["intent_receipt"],
            terminalReceipt=row["terminal_receipt"],
        )
        intent = state.intentReceipt
        if (
            capsule.allocationId != str(row["allocation_id"])
            or capsule.intentHash != "0" * 64
            or capsule.transition_binding() != intent.bindingSha256
            or intent.transactionId
            != allocation_close_transaction_id(intent.authorityRef, capsule.allocationId)
        ):
            raise ValueError
        return _Closure(capsule, intent, state.terminalReceipt)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify_closure(profile: ClientProfile, captured: _Closure) -> None:
    """Authenticate local progress without custody I/O under source authority locks."""
    verify_append_receipt(profile, captured.intent)
    if captured.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, captured.terminal)


def _hash(record: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(record)).hexdigest()


def _closed_record(record: dict[str, Any]) -> dict[str, Any]:
    """Preserve the existing absolute window end as the immutable logical close time."""
    closed = {
        **record,
        "claimClosedAt": record["expiresAt"],
        "closeReason": "acceptance_elapsed",
        "revision": record["revision"] + 1,
    }
    validate_record("AllocationRecord", closed)
    return closed


class AllocationClosure:
    """Use source allocation authority and independent accounting custody for one batch."""

    def __init__(self, capture: AllocationCapture) -> None:
        """Share the source's exact peer checks, profile enrollment and bounded pools."""
        self.capture, self.store = capture, capture.store
        self.allocations, self.goals = capture.allocations, capture.goals

    def _authorize(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        permits: tuple[MembershipPermit, MembershipPermit],
    ) -> None:
        self.allocations._peer(
            connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
        )
        self.allocations._current(connection, permits)
        _profile(self.store, connection)

    def _spent(self, connection: Connection, capsule: AllocationClaimClosedCapsule) -> None:
        used = self.goals.load(connection, UUID(capsule.goalId))["record"]["workBudget"][
            "requestsUsed"
        ]
        if used < capsule.minimumRequestsUsed:
            raise ServiceFault("accounting_plan_stale", 409)

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        permits: tuple[MembershipPermit, MembershipPermit],
        client: JournalClient,
        closure: _Closure,
    ) -> None:
        publish_storage_quota(self.store, UUID(closure.intent.transactionId))
        terminal = client.commit_intent(
            closure.intent,
            closure.capsule.model_copy(update={"intentHash": closure.intent.recordHash}),
        )
        with self.store.pools.ordinary.begin() as connection:
            self._authorize(connection, identity, binding, permits)
            self._spent(connection, closure.capsule)
            row = self.allocations._load(connection, UUID(closure.capsule.allocationId))
            if row["reservation_held"] or _hash(row["record"]) != closure.capsule.afterRecordSha256:
                raise ServiceFault("journal_capture_pending")
            connection.execute(
                text(
                    "UPDATE control.recovery_allocation_closures "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) WHERE allocation_id=:id "
                    "AND terminal_receipt IS NULL"
                ),
                {"id": UUID(closure.capsule.allocationId), "receipt": terminal.model_dump_json()},
            )
            persisted = _closure(connection, UUID(closure.capsule.allocationId))
            if persisted is None and allocation_ended(
                self.store, connection, UUID(closure.capsule.allocationId)
            ):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def close_elapsed(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        permits: tuple[MembershipPermit, MembershipPermit],
        parent: ParentAuthority | None,
    ) -> None:
        """Resume pending facts, then close at most 64 unchanged expired issued units."""
        goal = UUID(binding["rootGoalRef"]["goalId"])
        digest = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
        with self.store.pools.ordinary.begin() as connection:
            self._authorize(connection, identity, binding, permits)
            profile = _profile(self.store, connection)
            if self.capture._existing(connection, binding, digest) is not None:
                return  # Retrying an old issuance is not a new slot-admission operation.
            row = self.goals.load(connection, goal)
            limits, _ = self.allocations._scope(
                connection, row, binding, new=True, parent_state=parent
            )
            budget = row["record"]["workBudget"]
            ceiling = budget["requestLimit"]
            if row["record"]["kind"] != "standing" or binding["scope"] != "goal_plan":
                ceiling = min(ceiling, limits["goalRequestUnits"])
            if budget["requestsUsed"] >= ceiling:
                return  # The owning admission records exhaustion without new custody.
            pending = list(
                connection.execute(
                    text(
                        "SELECT allocation_id FROM control.recovery_allocation_closures "
                        "WHERE goal_id=:goal AND terminal_receipt IS NULL "
                        "ORDER BY allocation_id LIMIT 65"
                    ),
                    {"goal": goal},
                ).scalars()
            )
        if len(pending) > MAX_BATCH:
            raise ServiceFault("journal_capture_pending")
        with JournalClient(profile.path) as client:
            for identifier in pending:
                with self.store.pools.ordinary.begin() as connection:
                    self._authorize(connection, identity, binding, permits)
                    captured = _closure(connection, identifier)
                    if captured is None and allocation_ended(self.store, connection, identifier):
                        continue
                if captured is None:
                    raise ServiceFault("journal_capture_pending")
                self._publish(identity, binding, permits, client, captured)
            with self.store.pools.ordinary.begin() as connection:
                self._authorize(connection, identity, binding, permits)
                require_goal_closure_publication(self.store, connection, goal)
                candidates = list(
                    connection.execute(
                        text(
                            "SELECT a.allocation_id FROM control.request_allocations a "
                            "JOIN control.recovery_accounting_outbox p USING(allocation_id) "
                            "WHERE a.goal_id=:goal AND a.reservation_held "
                            "AND a.record->>'state'='issued' "
                            "AND a.record->'acceptanceObservation'->>'state'='unknown' "
                            "AND NOT(a.record ? 'claimClosedAt') "
                            "AND (a.record->>'expiresAt')::timestamptz<=clock_timestamp() "
                            "AND p.terminal_receipt IS NOT NULL "
                            "ORDER BY a.allocation_id LIMIT 65"
                        ),
                        {"goal": goal},
                    ).scalars()
                )
            if len(candidates) > MAX_BATCH:
                raise ServiceFault("journal_capture_pending")
            for identifier in candidates:
                with self.store.pools.ordinary.begin() as connection:
                    self._authorize(connection, identity, binding, permits)
                    captured = _closure(connection, identifier)
                    source = self.allocations._load(connection, identifier)
                    record = source["record"]
                    issue = issue_relay(connection, identifier)
                    if captured is None:
                        if (
                            issue is None
                            or issue.terminal is None
                            or not source["reservation_held"]
                            or record["state"] != "issued"
                            or record["acceptanceObservation"] != {"state": "unknown"}
                            or "claimClosedAt" in record
                        ):
                            continue  # A concurrent claim/observation cannot prove non-execution.
                        if (
                            record["revision"] != 1
                            or _hash(record) != issue.plan.allocationRecordSha256
                        ):
                            raise ServiceFault("accounting_closure_unavailable", 409)
                        elapsed = connection.execute(
                            text("SELECT clock_timestamp()>=CAST(:expires AS timestamptz)"),
                            {"expires": record["expiresAt"]},
                        ).scalar_one()
                        if not elapsed:
                            raise ServiceFault("accounting_plan_stale", 409)
                        after = _closed_record(record)
                        capsule = AllocationClaimClosedCapsule.model_validate(
                            {
                                "kind": "allocation_claim_closed",
                                "intentHash": "0" * 64,
                                "goalId": str(goal),
                                "allocationId": str(identifier),
                                "requesterAgentId": record["binding"]["requesterAgentId"],
                                "requestId": record["binding"]["requestId"],
                                "bindingSha256": source["binding_sha256"],
                                "beforeAllocationRevision": record["revision"],
                                "afterAllocationRevision": after["revision"],
                                "beforeRecordSha256": _hash(record),
                                "afterRecordSha256": _hash(after),
                                "expiresAt": record["expiresAt"],
                                "closedAt": record["expiresAt"],
                                "minimumRequestsUsed": issue.plan.afterRequestsUsed,
                                "reason": "acceptance_elapsed",
                                "reservationHeld": False,
                                "unitsCharged": 1,
                            }
                        )
                        self._spent(connection, capsule)
                if captured is not None:
                    self._publish(identity, binding, permits, client, captured)
                    continue
                intent = client.reserve_allocation_close(
                    AllocationClaimCloseIntentRequest(
                        transactionId=allocation_close_transaction_id(
                            profile.value.authorityRef, str(identifier)
                        ),
                        capsule=capsule,
                    )
                )
                with self.store.pools.ordinary.begin() as connection:
                    self._authorize(connection, identity, binding, permits)
                    captured = _closure(connection, identifier)
                    if captured is None:
                        current = self.allocations._load(connection, identifier)
                        observed = current["record"]
                        if (
                            not current["reservation_held"]
                            or observed["state"] != "issued"
                            or observed["acceptanceObservation"] != {"state": "unknown"}
                            or "claimClosedAt" in observed
                            or observed["revision"] != capsule.beforeAllocationRevision
                            or _hash(observed) != capsule.beforeRecordSha256
                        ):
                            raise ServiceFault("accounting_plan_stale", 409)
                        if (
                            connection.execute(
                                text("SELECT clock_timestamp()>=CAST(:expires AS timestamptz)"),
                                {"expires": capsule.expiresAt},
                            ).scalar_one()
                            is not True
                        ):
                            raise ServiceFault("accounting_plan_stale", 409)
                        self._spent(connection, capsule)
                        after = _closed_record(observed)
                        if _hash(after) != capsule.afterRecordSha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        if (
                            connection.execute(
                                text("SELECT count(*) FROM control.recovery_allocation_closures")
                            ).scalar_one()
                            >= MAX_CLOSURES
                        ):
                            raise ServiceFault("journal_capacity_exceeded", 429)
                        bind_quota_owner(
                            connection, UUID(intent.transactionId), intent.bindingSha256
                        )
                        charge(connection, CLOSURE_BYTES, 0, safety=True, admission=False)
                        current.update(record=after, reservation_held=False)
                        self.allocations._save(connection, current)
                        connection.execute(
                            text(
                                "INSERT INTO control.recovery_allocation_closures "
                                "VALUES(:allocation,:goal,:transaction,CAST(:capsule AS jsonb),"
                                "CAST(:intent AS jsonb),NULL)"
                            ),
                            {
                                "allocation": identifier,
                                "goal": goal,
                                "transaction": UUID(intent.transactionId),
                                "capsule": capsule.model_dump_json(),
                                "intent": intent.model_dump_json(),
                            },
                        )
                        captured = _Closure(capsule, intent, None)
                self._publish(identity, binding, permits, client, captured)
