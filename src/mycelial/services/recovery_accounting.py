"""Pin request-unit issuance before SQL and publish its cumulative charge before ACK.

An independently retained plan survives source rollback; it is no execution grant.
Only goal-plan issuance is captured here. Claims, stopping and external acceptance
retain their owning checks, and this slice advertises no complete capture baseline.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import rfc8785
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.goals import timestamp
from mycelial.services.recovery_journal import (
    AllocationIssueInputs,
    AllocationIssuePlan,
    AllocationPlan,
    AllocationPlanRequest,
    AllocationReplayFacts,
    AppendReceipt,
    ClientProfile,
    JournalClient,
    RecoverableAllocationIssuePlan,
    allocation_capsule,
    allocation_transaction_id,
    protected_json,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore

RELAY_BYTES = 16384
MAX_RELAYS = 4096


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class _Relay:
    inputs: AllocationIssueInputs
    plan: AllocationPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        file = Path(path)
        value = ClientProfile.model_validate(protected_json(file, 65536))
        digest = hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest()
    except OSError, ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    actual = connection.execute(
        text("SELECT kind,instance_id::text,owner_id::text FROM control.instance WHERE singleton")
    ).one()
    recorded = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_accounting_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if (
        actual[0] != "agent"
        or tuple(actual)
        != (store.settings.kind, store.settings.instance_id, store.settings.owner_id)
        or (value.authorityRef.kind, value.authorityRef.id) != (actual[0], actual[1])
        or (recorded is not None and recorded != digest)
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    return _Profile(file, value, digest)


def require_accounting_profile(store: ControlStore, connection: Connection) -> None:
    """Do not let a removed configuration bypass durable source capture enrollment."""
    if (
        connection.execute(
            text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    ):
        _profile(store, connection)


def require_issued_allocation_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Require issued-unit custody and closed-slot evidence, including for claim recovery."""
    pending = connection.execute(
        text(
            "SELECT terminal_receipt IS NULL FROM control.recovery_accounting_outbox "
            "WHERE allocation_id=:id"
        ),
        {"id": allocation},
    ).scalar_one_or_none()
    from mycelial.services.recovery_allocation_closure import require_goal_closure_publication

    goal = connection.execute(
        text("SELECT goal_id FROM control.request_allocations WHERE allocation_id=:id"),
        {"id": allocation},
    ).scalar_one_or_none()
    if goal is not None:
        require_goal_closure_publication(store, connection, goal)
    if pending is None:
        return  # No retrospective proof is invented for legacy allocations.
    _profile(store, connection)
    if pending:
        raise ServiceFault("journal_capture_pending")


def require_allocation_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Gate general returned authority while allowing the claim publisher to resume itself."""
    from mycelial.services.recovery_allocation_claim import require_allocation_claim_publication
    from mycelial.services.recovery_allocation_observation import require_observation_publication

    require_issued_allocation_publication(store, connection, allocation)
    require_allocation_claim_publication(store, connection, allocation)
    require_observation_publication(store, connection, allocation)


def _relay(connection: Connection, allocation: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT inputs,issuance_plan,intent_receipt,terminal_receipt FROM "
                "control.recovery_accounting_outbox WHERE allocation_id=:id"
            ),
            {"id": allocation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        inputs = AllocationIssueInputs.model_validate(row["inputs"])
        plan = TypeAdapter(AllocationPlan).validate_python(row["issuance_plan"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if (
            plan.allocationId != str(allocation)
            or allocation_capsule(inputs, plan).transition_binding() != intent.bindingSha256
        ):
            raise ValueError
        return _Relay(inputs, plan, intent, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _revisions(connection: Connection) -> tuple[int, int]:
    rows: dict[str, int] = dict(
        connection.execute(
            text(
                "SELECT slot,revision FROM control.activation_slots "
                "WHERE slot IN ('policy','limits')"
            )
        ).all()
    )
    return int(rows.get("policy", 0)), int(rows.get("limits", 0))


def _record(
    binding: dict[str, Any], plan: AllocationIssuePlan, limits: dict[str, Any]
) -> dict[str, Any]:
    record = {
        "allocationId": plan.allocationId,
        "authorityAgentId": binding["rootGoalRef"]["agentId"],
        "binding": binding,
        "revision": 1,
        "unitsCharged": 1,
        "state": "issued",
        "issuedAt": plan.issuedAt,
        "expiresAt": plan.expiresAt,
        "acceptanceObservation": {"state": "unknown"},
        "inheritedLimits": limits,
        "depth": plan.depth,
    }
    validate_record("AllocationRecord", record)
    return record


class AllocationCapture:
    """Keep source authority, cumulative counters and custody behind the owning SDK."""

    def __init__(self, allocations: AllocationStore) -> None:
        """Use the same installed peer, membership and goal-policy checks as allocation."""
        self.allocations, self.store = allocations, allocations.store
        self.goals = allocations.goals

    def _enroll(self, connection: Connection, profile: _Profile) -> None:
        exists = connection.execute(
            text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
        ).scalar_one_or_none()
        if exists is None:
            charge(connection, 4096, 0)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_accounting_enrollment "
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

    def _existing(
        self, connection: Connection, binding: dict[str, Any], digest: str
    ) -> UUID | None:
        row = (
            connection.execute(
                text(
                    "SELECT allocation_id,binding_sha256 FROM control.request_allocations "
                    "WHERE goal_id=:goal AND requester_id=:requester AND request_id=:request"
                ),
                {
                    "goal": UUID(binding["rootGoalRef"]["goalId"]),
                    "requester": UUID(binding["requesterAgentId"]),
                    "request": UUID(binding["requestId"]),
                },
            )
            .mappings()
            .one_or_none()
        )
        if row is not None and row["binding_sha256"] != digest:
            raise ServiceFault("conflict", 409)
        return row["allocation_id"] if row is not None else None

    def _admission(
        self, connection: Connection, binding: dict[str, Any], row: dict[str, Any]
    ) -> tuple[dict[str, Any], int, ServiceFault | None]:
        from mycelial.services.recovery_allocation_closure import require_goal_closure_publication
        from mycelial.services.recovery_allocation_observation import (
            require_goal_observation_publication,
        )

        require_goal_closure_publication(self.store, connection, row["goal_id"])
        require_goal_observation_publication(self.store, connection, row["goal_id"])
        limits, depth = self.allocations._scope(connection, row, binding, new=True)
        budget = row["record"]["workBudget"]
        ceiling = budget["requestLimit"]
        if row["record"]["kind"] != "standing":
            ceiling = min(ceiling, limits["goalRequestUnits"])
        if budget["requestsUsed"] >= ceiling:
            return limits, depth, ServiceFault("request_allowance_exhausted", 409)
        outstanding = connection.execute(
            text(
                "SELECT count(*) FROM control.request_allocations "
                "WHERE goal_id=:goal AND reservation_held"
            ),
            {"goal": row["goal_id"]},
        ).scalar_one()
        if outstanding >= limits["rootOutstandingLimit"]:
            raise ServiceFault("rate_limited", 429)
        return limits, depth, None

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        profile: _Profile,
        client: JournalClient,
        relay: _Relay,
    ) -> None:
        terminal = client.commit_intent(
            relay.intent, allocation_capsule(relay.inputs, relay.plan, relay.intent.recordHash)
        )
        with self.store.pools.ordinary.begin() as connection:
            self.allocations._peer(
                connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
            )
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_accounting_outbox "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE allocation_id=:id AND terminal_receipt IS NULL"
                ),
                {"receipt": terminal.model_dump_json(), "id": UUID(relay.plan.allocationId)},
            )
            persisted = _relay(connection, UUID(relay.plan.allocationId))
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def allocate(self, identity: AuthenticatedIdentity, binding: dict[str, Any]) -> dict[str, Any]:
        """Issue one pinned unit only after its source charge and independent commit."""
        from mycelial.services.allocations import ALLOCATION_BYTES

        goal = UUID(binding["rootGoalRef"]["goalId"])
        digest = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
        inputs = AllocationIssueInputs.model_validate(
            {
                "goalId": str(goal),
                "requestId": binding["requestId"],
                "operationId": binding["operationId"],
                "requesterAgentId": binding["requesterAgentId"],
                "recipientAgentId": binding["recipientAgentId"],
                "bindingSha256": digest,
                "acceptBy": binding["acceptBy"],
            }
        )
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                profile = _profile(self.store, connection)
                if binding["scope"] != "goal_plan":
                    raise ServiceFault("accounting_scope_unavailable", 409)
                self._enroll(connection, profile)
            # Membership queries and custody calls never retain a SQL transaction.
            permits = self.allocations._members(binding)
            from mycelial.services.recovery_allocation_closure import AllocationClosure

            AllocationClosure(self).close_elapsed(identity, binding, permits)
            # Closing a bounded batch may outlive the original membership permits.
            # Requery outside SQL before considering new issuance authority.
            permits = self.allocations._members(binding)
            error = None
            proposal = None
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self.allocations._current(connection, permits)
                if _profile(self.store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                row = self.goals.load(connection, goal)
                existing_id = self._existing(connection, binding, digest)
                existing = _relay(connection, existing_id) if existing_id is not None else None
                if existing_id is None:
                    limits, depth, error = self._admission(connection, binding, row)
                    if error is not None:
                        # Preserve the existing owner-visible exhausted blocker,
                        # but never reserve an independent issuance for a denial.
                        record = row["record"]
                        record.update(
                            lifecycle="blocked"
                            if record["lifecycle"] in {"active", "blocked"}
                            else record["lifecycle"],
                            blockers=list(
                                dict.fromkeys(
                                    [*record.get("blockers", []), "request_allowance_exhausted"]
                                )
                            ),
                            revision=record["revision"] + 1,
                            updatedAt=timestamp(datetime.now(UTC)),
                        )
                        self.goals.save(connection, row)
                    else:
                        policy_revision, limits_revision = _revisions(connection)
                        # The incomplete proposal hash is replaced with the exact
                        # reconstructed initial AllocationRecord before custody.
                        proposal = RecoverableAllocationIssuePlan.model_validate(
                            {
                                "allocationId": str(uuid4()),
                                "issuedAt": timestamp(datetime.now(UTC)),
                                "expiresAt": binding["acceptBy"],
                                "beforeGoalRevision": row["record"]["revision"],
                                "afterGoalRevision": row["record"]["revision"] + 1,
                                "beforeRequestsUsed": row["record"]["workBudget"]["requestsUsed"],
                                "afterRequestsUsed": row["record"]["workBudget"]["requestsUsed"]
                                + 1,
                                "unitsCharged": 1,
                                "reservationHeld": True,
                                "inheritedLimitsSha256": hashlib.sha256(
                                    rfc8785.dumps(limits)
                                ).hexdigest(),
                                "depth": depth,
                                "allocationRecordSha256": "0" * 64,
                                "policyRevision": policy_revision,
                                "limitsRevision": limits_revision,
                                "replayFacts": AllocationReplayFacts(
                                    binding=binding,
                                    numericLimits={field: limits[field] for field in LIMITS},
                                ).model_dump(),
                            }
                        )
                        initial = _record(binding, proposal, limits)
                        proposal = proposal.model_copy(
                            update={
                                "allocationRecordSha256": hashlib.sha256(
                                    rfc8785.dumps(initial)
                                ).hexdigest()
                            }
                        )
            if error is not None:
                raise error
            if existing_id is not None and existing is None:
                # Legacy bookkeeping may be inspected/retried, but never gains a
                # fictional pre-issuance journal or refreshed counter/clock.
                with self.store.pools.ordinary.begin() as connection:
                    self.allocations._peer(
                        connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                    )
                    return dict(self.allocations._load(connection, existing_id)["record"])
            with JournalClient(profile.path) as client:
                if existing is None:
                    if proposal is None:
                        raise ServiceFault("journal_capture_pending")
                    reserved = client.reserve_allocation_plan(
                        AllocationPlanRequest(
                            transactionId=allocation_transaction_id(
                                profile.value.authorityRef,
                                str(goal),
                                binding["requesterAgentId"],
                                binding["requestId"],
                            ),
                            inputs=inputs,
                            proposal=proposal,
                        )
                    )
                    if reserved.inputs != inputs or (
                        reserved.requestBindingSha256 != inputs.stable_binding()
                    ):
                        raise ServiceFault("journal_identity_mismatch", 403)
                    plan, intent = reserved.allocationPlan, reserved.intentReceipt
                    with self.store.pools.ordinary.begin() as connection:
                        self.allocations._peer(
                            connection,
                            identity,
                            "peer:budget:allocate",
                            binding["requesterAgentId"],
                        )
                        self.allocations._current(connection, permits)
                        if _profile(self.store, connection).sha256 != profile.sha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        winner_id = self._existing(connection, binding, digest)
                        if winner_id is not None:
                            existing = _relay(connection, winner_id)
                            if existing is None:
                                raise ServiceFault("journal_capture_pending")
                        else:
                            row = self.goals.load(connection, goal)
                            if (
                                row["record"]["revision"] != plan.beforeGoalRevision
                                or row["record"]["workBudget"]["requestsUsed"]
                                != plan.beforeRequestsUsed
                                or _revisions(connection)
                                != (plan.policyRevision, plan.limitsRevision)
                            ):
                                raise ServiceFault("accounting_plan_stale", 409)
                            limits, depth, denied = self._admission(connection, binding, row)
                            if denied is not None:
                                raise denied
                            if (
                                hashlib.sha256(rfc8785.dumps(limits)).hexdigest()
                                != plan.inheritedLimitsSha256
                                or depth != plan.depth
                                or (
                                    isinstance(plan, RecoverableAllocationIssuePlan)
                                    and (
                                        plan.replayFacts.binding != binding
                                        or plan.replayFacts.numericLimits
                                        != {field: limits[field] for field in LIMITS}
                                    )
                                )
                            ):
                                raise ServiceFault("accounting_plan_stale", 409)
                            result = _record(binding, plan, limits)
                            if (
                                hashlib.sha256(rfc8785.dumps(result)).hexdigest()
                                != plan.allocationRecordSha256
                            ):
                                raise ServiceFault("journal_identity_mismatch", 403)
                            if (
                                connection.execute(
                                    text("SELECT count(*) FROM control.recovery_accounting_outbox")
                                ).scalar_one()
                                >= MAX_RELAYS
                            ):
                                raise ServiceFault("journal_capacity_exceeded", 429)
                            charge(connection, ALLOCATION_BYTES + RELAY_BYTES, 0)
                            connection.execute(
                                text(
                                    "INSERT INTO control.request_allocations(allocation_id,goal_id,"
                                    "requester_id,request_id,binding_sha256,record) "
                                    "VALUES(:id,:goal,:requester,:request,:digest,"
                                    "CAST(:record AS jsonb))"
                                ),
                                {
                                    "id": UUID(plan.allocationId),
                                    "goal": goal,
                                    "requester": UUID(binding["requesterAgentId"]),
                                    "request": UUID(binding["requestId"]),
                                    "digest": digest,
                                    "record": rfc8785.dumps(result).decode(),
                                },
                            )
                            row["record"]["workBudget"]["requestsUsed"] = plan.afterRequestsUsed
                            row["record"].update(
                                revision=plan.afterGoalRevision,
                                # This is the first logical transition clock,
                                # not a claim about PostgreSQL's commit time.
                                updatedAt=plan.issuedAt
                                if isinstance(plan, RecoverableAllocationIssuePlan)
                                else timestamp(datetime.now(UTC)),
                            )
                            self.goals.save(connection, row)
                            connection.execute(
                                text(
                                    "INSERT INTO control.recovery_accounting_outbox "
                                    "VALUES(:id,:transaction,CAST(:inputs AS jsonb),"
                                    "CAST(:plan AS jsonb),CAST(:intent AS jsonb),NULL)"
                                ),
                                {
                                    "id": UUID(plan.allocationId),
                                    "transaction": UUID(intent.transactionId),
                                    "inputs": inputs.model_dump_json(),
                                    "plan": plan.model_dump_json(),
                                    "intent": intent.model_dump_json(),
                                },
                            )
                            existing = _Relay(inputs, plan, intent, None)
                if existing.inputs != inputs:
                    raise ServiceFault("conflict", 409)
                self._publish(identity, binding, profile, client, existing)
            fresh = self.allocations._members(binding)
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self.allocations._current(connection, fresh)
                identifier = UUID(existing.plan.allocationId)
                require_allocation_publication(self.store, connection, identifier)
                return dict(self.allocations._load(connection, identifier)["record"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_request", 400) from None
