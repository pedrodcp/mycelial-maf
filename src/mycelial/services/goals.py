"""Own durable root goals and cumulative allowances independently of task execution.

All mutations serialize under the shared storage/authority lock. New unit issuance
is distinct from online provider claim and from provider acceptance. No path in
this module launches a worker or refunds an issued request unit.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget, command_digest
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.goal_client import strict_integers
from mycelial.services.pagination import PageQuery
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_accounting_changes import (
    AccountingCapture,
    AggregateProof,
    AuthenticatedRelay,
)
from mycelial.services.recovery_goal_accounting_types import (
    GoalAccountingState,
    GoalRenewalFacts,
    PlanAccountingState,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

GOAL_CONTROL_BYTES = 16384
# Initial definitions leave space for later evidence/status growth within the
# existing 16 KiB reservation. Fixed row metadata remains below the final 1 KiB.
GOAL_INITIAL_BYTES = 12288
GOAL_RECORD_BYTES = 15360
GOAL_EXPIRY_BATCH = 16
TERMINAL_GOALS = frozenset({"achieved", "failed", "cancelled", "expired"})
_PURSUED_GOALS = frozenset({"active", "blocked"})
_GOAL_RELEASES = frozenset({"goal_change", "goal_expire", "goal_outcome"})
_RELEASED_GOAL_SELECTION = """
    SELECT c.*,g.record->>'lifecycle' AS source_lifecycle,
        (g.record->>'revision')::bigint AS source_revision
    FROM control.recovery_accounting_changes c
    JOIN control.goals g ON g.goal_id=c.subject
    WHERE c.family='goals'
    AND g.record->>'lifecycle' IN ('suspended','achieved','failed','cancelled','expired')
    AND NOT EXISTS(SELECT 1 FROM control.recovery_accounting_gaps a
                   WHERE a.family='goals' AND a.subject=c.subject)
    AND NOT EXISTS(SELECT 1 FROM control.recovery_accounting_changes p
                   WHERE p.family='goals' AND p.subject=c.subject
                   AND p.terminal_receipt IS NULL)
    ORDER BY c.ordinal LIMIT :limit
"""


def timestamp(value: datetime) -> str:
    """Format trusted UTC instants without business deadline leeway."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def goal_accounting_state(
    row: dict[str, Any], renewal: GoalRenewalFacts | None = None
) -> GoalAccountingState:
    """Take only the closed control facts needed for future budget reconciliation."""
    record = row["record"]
    deadline = record.get("deadline")
    closed = row.get("scope_closed_at")
    return GoalAccountingState.model_validate(
        {
            "goalId": str(row["goal_id"]),
            "goalKind": record["kind"],
            "goalRevision": record["revision"],
            "lifecycle": record["lifecycle"],
            "satisfactionState": record["satisfaction"]["state"],
            "updatedAt": record["updatedAt"],
            "deadline": timestamp(datetime.fromisoformat(deadline)) if deadline else None,
            "scopeClosedAt": timestamp(closed) if closed is not None else None,
            "budget": record["workBudget"],
            "inheritedLimits": row["inherited_limits"],
            "renewal": renewal,
        }
    )


class GoalStore:
    """Keep goal lifecycle, cumulative work and future scheduling capacity separate."""

    def __init__(self, store: ControlStore) -> None:
        """Bind to exactly one provisioned root authority and owner."""
        self.store = store
        self.policy = PolicyStore(store)
        self.accounting = AccountingCapture(store)
        self.agent = UUID(store.settings.instance_id)
        self.base = f"/v1/owner/agents/{self.agent}/goals"

    def lock(self, connection: Connection) -> None:
        """Use the common authority fence before checking any stored permissions."""
        require_schema(connection, runtime=True)
        self.store.check_clock(connection)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def load(self, connection: Connection, goal: UUID) -> dict[str, Any]:
        """Read safe retained authority; opaque/missing goal input never grants access."""
        row = (
            connection.execute(
                text("SELECT * FROM control.goals WHERE goal_id=:goal"), {"goal": goal}
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        result = dict(row)
        record = dict(row["record"])
        validate_record("GoalRecord", record)
        if (
            record["goalRef"] != {"agentId": str(self.agent), "goalId": str(goal)}
            or record["ownerId"] != self.store.settings.owner_id
        ):
            raise ServiceFault("goal_unavailable")
        result["record"] = record
        return result

    def require_standing_work(self, connection: Connection, row: dict[str, Any]) -> None:
        """Standing pursuit needs a fresh trusted rejection of its satisfaction criteria.

        A satisfied goal stays active for observation. Unknown, errored or expired
        checks cannot authorise new tasks; accepted tasks retain their own limits.
        """
        record = row["record"]
        if record["kind"] != "standing":
            return
        satisfaction = record["satisfaction"]
        checked = satisfaction.get("checkedAt")
        if (
            satisfaction["state"] != "unsatisfied"
            or checked is None
            or "goal_no_progress" in record.get("blockers", [])
            or (
                "deadline" in record
                and datetime.now(UTC) >= datetime.fromisoformat(record["deadline"])
            )
        ):
            raise ServiceFault("standing_work_not_required", 409)
        valid = connection.execute(
            text(
                "SELECT 1 FROM control.goal_check_runs WHERE goal_id=:goal "
                "AND state='complete' AND checked_at=:checked AND valid_until>clock_timestamp() "
                "LIMIT 1"
            ),
            {"goal": row["goal_id"], "checked": datetime.fromisoformat(checked)},
        ).scalar_one_or_none()
        if valid is None:
            raise ServiceFault("standing_work_not_required", 409)
        for reference in record["satisfactionCheckRefs"] + record.get(
            "terminalFailureCheckRefs", []
        ):
            self.policy.require_definition(connection, "custom_handler", reference, pinned=True)

    def require_accounting(self, connection: Connection, goal: UUID) -> None:
        """Fence fresh pursuit on the owning goal budget and reservation evidence."""
        self.accounting.require(connection, "goals", goal)

    def block_exhausted_request_allowance(
        self, connection: Connection, row: dict[str, Any]
    ) -> UUID | None:
        """Record an exhausted budget denial once without changing cumulative use."""
        record = row["record"]
        blocker = "request_allowance_exhausted"
        blockers = record.get("blockers", [])
        if blocker in blockers and record["lifecycle"] != "active":
            return None
        updated = {
            **record,
            "lifecycle": "blocked" if record["lifecycle"] == "active" else record["lifecycle"],
            "blockers": list(dict.fromkeys([*blockers, blocker])),
            "revision": record["revision"] + 1,
            "updatedAt": timestamp(
                max(datetime.now(UTC), datetime.fromisoformat(record["updatedAt"]))
            ),
        }
        key = uuid5(row["goal_id"], f"goal_request_exhausted:{record['revision']}")
        prepared = None
        if self.accounting.active(connection):
            before = goal_accounting_state(row)
            proposal = goal_accounting_state({**row, "record": updated})
            prepared = self.accounting.prepare(
                connection,
                "goal_request_exhausted",
                row["goal_id"],
                key,
                before,
                mandatory=True,
                proposal=proposal,
            )
            if prepared is not None and isinstance(prepared.plan.proposal, GoalAccountingState):
                updated["updatedAt"] = prepared.plan.proposal.updatedAt
        row["record"] = updated
        self.save(connection, row)
        if prepared is None:
            return None
        self.accounting.save(connection, prepared, goal_accounting_state(row))
        return key

    def save(
        self,
        connection: Connection,
        row: dict[str, Any],
        *,
        unexpired: bool = False,
    ) -> bool:
        """Retain bounded records; optionally fence the final outcome write against expiry."""
        record = row["record"]
        validate_record("GoalRecord", record)
        if len(rfc8785.dumps(record)) > GOAL_RECORD_BYTES:
            raise ServiceFault("payload_too_large", 413)
        saved = connection.execute(
            text(
                "UPDATE control.goals SET record=CAST(:record AS jsonb) WHERE goal_id=:goal "
                "AND (NOT :unexpired OR NOT (record ? 'deadline') OR "
                "(record->>'deadline')::timestamptz>clock_timestamp()) RETURNING goal_id"
            ),
            {
                "goal": row["goal_id"],
                "record": rfc8785.dumps(record).decode(),
                "unexpired": unexpired,
            },
        ).scalar_one_or_none()
        return saved is not None

    def close_unanswered(
        self,
        connection: Connection,
        goal: UUID,
        *,
        root_only: bool,
        closed_at: datetime | None = None,
    ) -> None:
        """Irreversibly withdraw unanswered claims without inventing non-execution.

        Unclaimed units never admitted work and can release their reservation.
        Claimed units remain uncertain until the provider's durable decision is
        reconciled. Resume never erases this per-request stop boundary.
        """
        from mycelial.services.goal_work import GoalWorkStore

        GoalWorkStore(self).close(connection, goal, cancel=not root_only)
        now = closed_at or datetime.now(UTC)
        rows = connection.execute(
            text(
                "SELECT allocation_id,record,reservation_held FROM control.request_allocations "
                "WHERE goal_id=:goal AND record->'acceptanceObservation'->>'state'='unknown'"
            ),
            {"goal": goal},
        ).mappings()
        for row in rows:
            record = dict(row["record"])
            if "claimClosedAt" in record or (
                root_only and record["binding"]["scope"] != "goal_plan"
            ):
                continue
            record.update(
                claimClosedAt=timestamp(now),
                closeReason="goal_stopped",
                revision=record["revision"] + 1,
            )
            validate_record("AllocationRecord", record)
            encoded = rfc8785.dumps(record)
            if len(encoded) > 7168:
                raise ServiceFault("payload_too_large", 413)
            connection.execute(
                text(
                    "UPDATE control.request_allocations SET record=CAST(:record AS jsonb),"
                    "reservation_held=:held WHERE allocation_id=:id"
                ),
                {
                    "id": row["allocation_id"],
                    "record": encoded.decode(),
                    "held": row["reservation_held"] and record["state"] == "claimed",
                },
            )

    @staticmethod
    def _expiry_key(row: dict[str, Any]) -> UUID:
        return uuid5(row["goal_id"], f"goal_expire:{row['record']['deadline']}")

    def advance(self, connection: Connection, row: dict[str, Any]) -> UUID | None:
        """Project deadline expiry without claiming any accepted tasks have stopped."""
        record = row["record"]
        if (
            record["kind"] == "finite"
            and record["lifecycle"] not in TERMINAL_GOALS
            and "deadline" in record
            and datetime.now(UTC) >= datetime.fromisoformat(record["deadline"])
        ):
            key = self._expiry_key(row)
            prepared = self.accounting.prepare(
                connection,
                "goal_expire",
                row["goal_id"],
                key,
                goal_accounting_state(row) if self.accounting.active(connection) else None,
                mandatory=True,
            )
            record.update(
                lifecycle="expired",
                outcomeReason="deadline_reached",
                revision=record["revision"] + 1,
                updatedAt=timestamp(datetime.now(UTC)),
            )
            self.save(connection, row)
            deadline = datetime.fromisoformat(record["deadline"])
            self.close_unanswered(connection, row["goal_id"], root_only=False, closed_at=deadline)
            connection.execute(
                text(
                    "UPDATE control.goals SET scope_closed_at=coalesce(scope_closed_at,:at) "
                    "WHERE goal_id=:id"
                ),
                {"id": row["goal_id"], "at": deadline},
            )
            row["scope_closed_at"] = row.get("scope_closed_at") or deadline
            if prepared is not None:
                self.accounting.save(connection, prepared, goal_accounting_state(row))
                self.accounting.publish_after_commit(connection, key)
                return key
        if (
            record["lifecycle"] == "expired"
            and "deadline" in record
            and self.accounting.active(connection)
        ):
            return self._expiry_key(row)
        return None

    def expire_due(self, connection: Connection, *, limit: int | None = None) -> None:
        """Retire elapsed pursuit before admitting another goal; retained tasks stay separate."""
        identifiers = list(
            connection.execute(
                text(
                    "SELECT goal_id FROM control.goals WHERE record->>'kind'='finite' "
                    "AND record->>'lifecycle' IN ('active','blocked','suspended') "
                    "AND (record->>'deadline')::timestamptz<=clock_timestamp() "
                    "ORDER BY (record->>'deadline')::timestamptz,goal_id LIMIT :limit"
                ),
                {"limit": limit},
            ).scalars()
        )
        for identifier in identifiers:
            self.advance(connection, self.load(connection, identifier))

    def _prepare_capacity(
        self, identity: AuthenticatedIdentity, command_id: UUID, *, goal: UUID | None = None
    ) -> tuple[bool, AggregateProof | ServiceFault | None]:
        """Finish due expiry before a new control command can reuse an occupied goal slot."""
        with self.store.pools.control.begin() as connection:
            if not self.accounting.active(connection):
                return False, None
            self.lock(connection)
            if identity.receiver_id != self.agent:
                raise ServiceFault("not_found", 404)
            self.store.authorize(connection, identity.principal_id, "owner:goal:manage", self.agent)
            self.store.assert_identity_current(connection, identity)
            committed_command = connection.execute(
                text("""
                SELECT 1 FROM control.commands WHERE principal_id=:principal AND command_id=:id
            """),
                {"principal": identity.principal_id, "id": command_id},
            ).scalar_one_or_none()
            if committed_command is not None:
                # The command ledger checks the exact retry before allowing an ACK.
                return True, None
            if goal is not None:
                keys = [self.advance(connection, self.load(connection, goal))]
            else:
                self.expire_due(connection, limit=GOAL_EXPIRY_BATCH)
                expired = connection.execute(
                    text("""
                SELECT goal_id, record FROM control.goals g WHERE record->>'lifecycle'='expired'
                AND (EXISTS(SELECT 1 FROM control.recovery_accounting_changes c
                        WHERE c.family='goals' AND c.subject=g.goal_id
                        AND c.terminal_receipt IS NULL)
                     OR EXISTS(SELECT 1 FROM control.recovery_accounting_gaps a
                        WHERE a.family='goals' AND a.subject=g.goal_id))
                ORDER BY goal_id LIMIT :limit
            """),
                    {"limit": GOAL_EXPIRY_BATCH},
                ).mappings()
                keys = [self._expiry_key(dict(row)) for row in expired]
        deadline = time.monotonic() + 3
        for key in keys:
            if key is not None:
                self.accounting.publish(key, deadline=deadline)
        proof = None
        if goal is None:
            proof = self.accounting.prepare_aggregate(
                _RELEASED_GOAL_SELECTION, self._verify_released_goal_slots
            )
        return True, proof

    def _pursued_count(
        self, connection: Connection, proof: AggregateProof | ServiceFault | None
    ) -> int:
        """Keep pending slots occupied and authenticate releases before excluding them."""
        used = int(
            connection.execute(
                text("""
            SELECT count(*) FROM control.goals g WHERE record->>'lifecycle' IN ('active','blocked')
            OR (record->>'lifecycle' IN ('suspended','achieved','failed','cancelled','expired')
                AND (
                EXISTS(SELECT 1 FROM control.recovery_accounting_changes c
                       WHERE c.family='goals' AND c.subject=g.goal_id
                       AND c.terminal_receipt IS NULL)
                OR EXISTS(SELECT 1 FROM control.recovery_accounting_gaps a
                          WHERE a.family='goals' AND a.subject=g.goal_id)))
        """)
            ).scalar_one()
        )
        # A terminal can arrive without the storage lock. Count first so a
        # newly published release can only make this count more conservative.
        self.accounting.require_aggregate(connection, _RELEASED_GOAL_SELECTION, proof)
        return used

    @staticmethod
    def _verify_released_goal_slots(rows: Iterable[AuthenticatedRelay]) -> None:
        """Check the history of each inactive captured goal excluded by the capacity count."""
        held: set[UUID] = set()
        heads: dict[UUID, tuple[str, str]] = {}
        for source, capsule in rows:
            before, after = capsule.plan.before, capsule.after
            if isinstance(before, PlanAccountingState):
                before = before.goal
            if isinstance(after, PlanAccountingState):
                after = after.goal
            if not isinstance(after, GoalAccountingState) or (
                after.goalRevision > source["source_revision"]
            ):
                raise ServiceFault("journal_capture_pending")
            goal = source["subject"]
            if after.lifecycle in _PURSUED_GOALS:
                held.add(goal)
            elif isinstance(before, GoalAccountingState) and before.lifecycle in _PURSUED_GOALS:
                if (
                    capsule.plan.operation not in _GOAL_RELEASES
                    or after.goalRevision != before.goalRevision + 1
                ):
                    raise ServiceFault("journal_capture_pending")
                held.discard(goal)
            heads[goal] = (after.lifecycle, source["source_lifecycle"])
        if held or any(retained != source for retained, source in heads.values()):
            raise ServiceFault("journal_capture_pending")

    def submit(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Admit one owner-approved goal type, without starting a planner or fetching input."""
        body = decode_body(content)
        validate_record("GoalSubmission", body)
        strict_integers(body, ("requestLimit", "revisionLimit", "priority"))
        goal = UUID(body["goalId"])
        target = CommandTarget("POST", self.base, "owner:goal:manage", self.agent, {})
        key = uuid5(self.agent, f"goal_submit:{identity.principal_id}:{body['commandId']}")
        captured, capacity_proof = self._prepare_capacity(identity, UUID(body["commandId"]))

        def revision(connection: Connection) -> int:
            if connection.execute(
                text("SELECT 1 FROM control.goals WHERE goal_id=:goal"), {"goal": goal}
            ).scalar_one_or_none():
                raise ServiceFault("conflict", 409)
            return 0

        def mutate(connection: Connection) -> dict[str, Any]:
            definition = self.policy.require_definition(
                connection, "goal_type", body["goalTypeRef"]
            )
            limits = self.policy.limits(connection)
            if "deadline" in body and datetime.now(UTC) >= datetime.fromisoformat(body["deadline"]):
                raise ServiceFault("invalid_request", 400)
            if not captured and not self.accounting.active(connection):
                self.expire_due(connection)
            used = self._pursued_count(connection, capacity_proof)
            if used >= limits["pursuedGoalLimit"]:
                raise ServiceFault("rate_limited", 429)
            budget = {
                "requestLimit": body.get("requestLimit", limits["goalRequestUnits"]),
                "requestsUsed": 0,
                "revisionLimit": body.get("revisionLimit", limits["goalRevisionUnits"]),
                "revisionsUsed": 0,
            }
            if (
                budget["requestLimit"] > limits["goalRequestUnits"]
                or budget["revisionLimit"] > limits["goalRevisionUnits"]
                or body.get("priority", limits["priorityDefault"]) > limits["priorityCeiling"]
            ):
                raise ServiceFault("forbidden", 403)
            record = {
                "goalRef": {"agentId": str(self.agent), "goalId": str(goal)},
                "ownerId": self.store.settings.owner_id,
                "goalTypeRef": body["goalTypeRef"],
                "kind": definition["kind"],
                "revision": 1,
                "updatedAt": timestamp(datetime.now(UTC)),
                "lifecycle": "active",
                "satisfaction": {"state": "unknown"},
                "workBudget": budget,
                "priority": body.get("priority", limits["priorityDefault"]),
                "satisfactionCheckRefs": definition["satisfactionCheckRefs"],
                "terminalFailureCheckRefs": definition.get("terminalFailureCheckRefs", []),
            }
            if "deadline" in body:
                record["deadline"] = body["deadline"]
            validate_record("GoalRecord", record)
            if len(rfc8785.dumps(record)) > GOAL_INITIAL_BYTES:
                raise ServiceFault("payload_too_large", 413)
            inherited = {
                name: limits[name]
                for name in (
                    "rootOutstandingLimit",
                    "completionSeconds",
                    "acceptanceSeconds",
                    "inputDeliverySeconds",
                    "delegationDepth",
                    "methodDepth",
                    "expandedPlanSteps",
                    "plannerSeconds",
                    "runningTaskLimit",
                )
            }
            created = {"goal_id": goal, "record": record, "inherited_limits": inherited}
            prepared = self.accounting.prepare(
                connection,
                "goal_submit",
                goal,
                key,
                None,
                request_sha256=command_digest(target, body),
                proposal=goal_accounting_state(created) if captured else None,
            )
            if prepared is not None:
                pinned = prepared.plan.proposal
                if not isinstance(pinned, GoalAccountingState):
                    raise ServiceFault("journal_capture_pending")
                record["updatedAt"] = pinned.updatedAt
                if goal_accounting_state(created) != pinned:
                    raise ServiceFault("journal_conflict", 409)
            input_id = uuid4() if "inputRef" in body else None
            input_size = len(rfc8785.dumps(body["inputRef"])) if input_id else 0
            charge(connection, GOAL_CONTROL_BYTES, input_size)
            if input_id:
                connection.execute(
                    text("INSERT INTO payload.goal_inputs VALUES (:id,CAST(:ref AS jsonb))"),
                    {"id": input_id, "ref": rfc8785.dumps(body["inputRef"]).decode()},
                )
            connection.execute(
                text(
                    "INSERT INTO control.goals(goal_id,record,inherited_limits,input_id) VALUES "
                    "(:goal,CAST(:record AS jsonb),CAST(:limits AS jsonb),:input)"
                ),
                {
                    "goal": goal,
                    "record": rfc8785.dumps(record).decode(),
                    "limits": rfc8785.dumps(inherited).decode(),
                    "input": input_id,
                },
            )
            if prepared is not None:
                self.accounting.save(
                    connection,
                    prepared,
                    goal_accounting_state(created),
                )
            if input_id:
                record["inputRef"] = body["inputRef"]
            return record

        return CommandLedger(self.store).execute(
            identity,
            target,
            content,
            lock_revision=revision,
            mutate=mutate,
            creation=True,
            after_commit=lambda: self.accounting.publish(key),
        )

    def _owner(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        self.lock(connection)
        self.store.authorize(
            connection, identity.principal_id, "owner:records:read", identity.receiver_id
        )
        self.store.assert_identity_current(connection, identity)

    def _view(
        self, connection: Connection, row: dict[str, Any], *, advance: bool = True
    ) -> dict[str, Any]:
        if advance:
            self.advance(connection, row)
        record = dict(row["record"])
        if row["input_id"] is not None:
            value = connection.execute(
                text("SELECT input_ref FROM payload.goal_inputs WHERE input_id=:id"),
                {"id": row["input_id"]},
            ).scalar_one_or_none()
            if value is None:
                raise ServiceFault("content_expired", 410)
            record["inputRef"] = value
        validate_record("GoalRecord", record)
        return record

    def plan(self, identity: AuthenticatedIdentity, goal: UUID) -> dict[str, Any]:
        """Inspect the current proposal without constructing execution adapters."""
        from mycelial.services.planning import PlanningStore

        return PlanningStore(self).read(identity, goal)

    def read(self, identity: AuthenticatedIdentity, goal: UUID) -> dict[str, Any]:
        """Inspect current lifecycle and retained cumulative allowances."""
        try:
            with self.store.pools.control.begin() as connection:
                self._owner(connection, identity)
                row = self.load(connection, goal)
                key = self.advance(connection, row)
                if key is None:
                    self.require_accounting(connection, goal)
                    return self._view(connection, row, advance=False)
            self.accounting.publish(key)
            with self.store.pools.control.begin() as connection:
                self._owner(connection, identity)
                self.require_accounting(connection, goal)
                return self._view(connection, self.load(connection, goal), advance=False)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def goals(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Expose bounded owner notifications through durable blocked goal records."""
        try:
            with self.store.pools.control.begin() as connection:
                self._owner(connection, identity)
                after = query.after(
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    f"goals:{self.agent}",
                )
                ids = list(
                    connection.execute(
                        text(
                            "SELECT goal_id FROM control.goals WHERE goal_id>:after "
                            "ORDER BY goal_id LIMIT :limit"
                        ),
                        {"after": after, "limit": query.page.limit + 1},
                    ).scalars()
                )
                visible = ids[: query.page.limit]
                if not self.accounting.active(connection):
                    items = [
                        self._view(connection, self.load(connection, goal)) for goal in visible
                    ]
                else:
                    items = None
                expiry_keys = (
                    [self.advance(connection, self.load(connection, goal)) for goal in visible]
                    if items is None
                    else []
                )
            deadline = time.monotonic() + 3
            for key in expiry_keys:
                if key is not None:
                    self.accounting.publish(key, deadline=deadline)
            if items is None:
                with self.store.pools.control.begin() as connection:
                    self._owner(connection, identity)
                    items = []
                    for goal in visible:
                        row = self.load(connection, goal)
                        self.require_accounting(connection, goal)
                        items.append(self._view(connection, row, advance=False))
            result: dict[str, Any] = {"items": items}
            if len(ids) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    ids[query.page.limit - 1],
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    f"goals:{self.agent}",
                )
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def change(self, identity: AuthenticatedIdentity, goal: UUID, content: bytes) -> dict[str, Any]:
        """Apply CAS owner controls without resetting usage or inferring task stopping."""
        body = decode_body(content)
        validate_record("GoalCommand", body)
        strict_integers(body, ("expectedRevision", "newRequestLimit"))
        if body["goalId"] != str(goal):
            raise ServiceFault("invalid_request", 400)
        retained: dict[str, Any] = {}
        target = CommandTarget(
            "POST",
            f"{self.base}/{goal}/commands",
            "owner:goal:manage",
            self.agent,
            {"goalId": goal},
        )
        key = uuid5(self.agent, f"goal_change:{identity.principal_id}:{body['commandId']}")
        command = body["command"]
        restrictive = command in {"suspend", "cancel"}
        captured_capacity, capacity_proof = self._prepare_capacity(
            identity, UUID(body["commandId"]), goal=None if command == "resume" else goal
        )

        def revision(connection: Connection) -> int:
            retained.update(self.load(connection, goal))
            if not restrictive:
                self.require_accounting(connection, goal)
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            self.advance(connection, retained)
            record = retained["record"]
            if not restrictive:
                self.accounting.require(connection, "goals", goal)
            before = goal_accounting_state(retained) if self.accounting.active(connection) else None
            if command == "increase_request_limit":
                ceiling = body["newRequestLimit"]
                if ceiling <= record["workBudget"]["requestLimit"] or (
                    record["kind"] != "standing"
                    and ceiling > self.policy.limits(connection)["goalRequestUnits"]
                ):
                    raise ServiceFault("conflict", 409)
                record["workBudget"]["requestLimit"] = ceiling
                # Reassessment/automatic resumption belongs to the goal controller.
                if "blockers" in record:
                    record["blockers"] = [
                        b for b in record["blockers"] if b != "request_allowance_exhausted"
                    ]
                    if record["lifecycle"] == "blocked" and not record["blockers"]:
                        record["lifecycle"] = "active"
            elif record["lifecycle"] in TERMINAL_GOALS:
                raise ServiceFault("conflict", 409)
            elif command == "resume":
                if record["lifecycle"] != "suspended":
                    raise ServiceFault("conflict", 409)
                self.policy.require_definition(
                    connection, "goal_type", record["goalTypeRef"], pinned=True
                )
                if not captured_capacity and not self.accounting.active(connection):
                    self.expire_due(connection)
                count = self._pursued_count(connection, capacity_proof)
                if count >= self.policy.limits(connection)["pursuedGoalLimit"]:
                    raise ServiceFault("rate_limited", 429)
                record["lifecycle"] = "blocked" if record.get("blockers") else "active"
            else:
                record["lifecycle"] = "suspended" if command == "suspend" else "cancelled"
            now = datetime.now(UTC)
            record.update(revision=record["revision"] + 1, updatedAt=timestamp(now))
            previous_cutoff = retained["scope_closed_at"]
            changes_scope = command in {"suspend", "cancel", "resume"}
            if changes_scope:
                retained["scope_closed_at"] = (
                    None if command == "resume" else previous_cutoff or now
                )
            prepared = self.accounting.prepare(
                connection,
                "goal_change",
                goal,
                key,
                before,
                request_sha256=command_digest(target, body),
                mandatory=restrictive,
                proposal=goal_accounting_state(retained) if before is not None else None,
            )
            if prepared is not None:
                pinned = prepared.plan.proposal
                if not isinstance(pinned, GoalAccountingState):
                    raise ServiceFault("journal_capture_pending")
                now = datetime.fromisoformat(pinned.updatedAt)
                record["updatedAt"] = pinned.updatedAt
                if changes_scope:
                    retained["scope_closed_at"] = (
                        None if command == "resume" else previous_cutoff or now
                    )
                if goal_accounting_state(retained) != pinned:
                    raise ServiceFault("journal_conflict", 409)
            if command in {"suspend", "cancel"}:
                self.close_unanswered(
                    connection, goal, root_only=command == "suspend", closed_at=now
                )
            if changes_scope:
                connection.execute(
                    text(
                        "UPDATE control.goals SET scope_closed_at="
                        "CASE WHEN :resume THEN NULL ELSE coalesce(scope_closed_at,:at) END "
                        "WHERE goal_id=:id"
                    ),
                    {"id": goal, "resume": command == "resume", "at": now},
                )
            self.save(connection, retained)
            if prepared is not None:
                self.accounting.save(connection, prepared, goal_accounting_state(retained))
            return self._view(connection, retained)

        return CommandLedger(self.store, safety=restrictive).execute(
            identity,
            target,
            content,
            lock_revision=revision,
            mutate=mutate,
            after_commit=lambda: self.accounting.publish(key),
        )

    def faults(self) -> list[str]:
        """Expose a safe durable exhaustion notification in owner diagnostics."""
        try:
            with self.store.pools.control.begin() as connection:
                self.lock(connection)
                exhausted = connection.execute(
                    text(
                        "SELECT 1 FROM control.goals WHERE record->>'lifecycle' "
                        "IN ('active','blocked','suspended') AND record->'blockers' "
                        "? 'request_allowance_exhausted' LIMIT 1"
                    )
                ).scalar_one_or_none()
                return ["request_allowance_exhausted"] if exhausted else []
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
