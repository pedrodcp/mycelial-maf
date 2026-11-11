"""Own durable root goals and cumulative allowances independently of task execution.

All mutations serialize under the shared storage/authority lock. New unit issuance
is distinct from online provider claim and from provider acceptance. No path in
this module launches a worker or refunds an issued request unit.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.goal_client import strict_integers
from mycelial.services.pagination import PageQuery
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

GOAL_CONTROL_BYTES = 16384
# Initial definitions leave space for later evidence/status growth within the
# existing 16 KiB reservation. Fixed row metadata remains below the final 1 KiB.
GOAL_INITIAL_BYTES = 12288
GOAL_RECORD_BYTES = 15360
TERMINAL_GOALS = frozenset({"achieved", "failed", "cancelled", "expired"})


def timestamp(value: datetime) -> str:
    """Format trusted UTC instants without business deadline leeway."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class GoalStore:
    """Keep goal lifecycle, cumulative work and future scheduling capacity separate."""

    def __init__(self, store: ControlStore) -> None:
        """Bind to exactly one provisioned root authority and owner."""
        self.store = store
        self.policy = PolicyStore(store)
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

    def advance(self, connection: Connection, row: dict[str, Any]) -> None:
        """Project deadline expiry without claiming any accepted tasks have stopped."""
        record = row["record"]
        if (
            record["kind"] == "finite"
            and record["lifecycle"] not in TERMINAL_GOALS
            and "deadline" in record
            and datetime.now(UTC) >= datetime.fromisoformat(record["deadline"])
        ):
            record.update(
                lifecycle="expired",
                outcomeReason="deadline_reached",
                revision=record["revision"] + 1,
                updatedAt=timestamp(datetime.now(UTC)),
            )
            self.save(connection, row)
            self.close_unanswered(
                connection,
                row["goal_id"],
                root_only=False,
                closed_at=datetime.fromisoformat(record["deadline"]),
            )
            connection.execute(
                text(
                    "UPDATE control.goals SET scope_closed_at=coalesce(scope_closed_at,:at) "
                    "WHERE goal_id=:id"
                ),
                {"id": row["goal_id"], "at": datetime.fromisoformat(record["deadline"])},
            )

    def expire_due(self, connection: Connection) -> None:
        """Retire elapsed pursuit before admitting another goal; retained tasks stay separate."""
        identifiers = list(
            connection.execute(
                text(
                    "SELECT goal_id FROM control.goals WHERE record->>'kind'='finite' "
                    "AND record->>'lifecycle' IN ('active','blocked','suspended') "
                    "AND (record->>'deadline')::timestamptz<=clock_timestamp()"
                )
            ).scalars()
        )
        for identifier in identifiers:
            self.advance(connection, self.load(connection, identifier))

    def submit(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Admit one owner-approved goal type, without starting a planner or fetching input."""
        body = decode_body(content)
        validate_record("GoalSubmission", body)
        strict_integers(body, ("requestLimit", "revisionLimit", "priority"))
        goal = UUID(body["goalId"])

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
            self.expire_due(connection)
            used = connection.execute(
                text(
                    "SELECT count(*) FROM control.goals WHERE "
                    "record->>'lifecycle' IN ('active','blocked')"
                )
            ).scalar_one()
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
            input_id = uuid4() if "inputRef" in body else None
            input_size = len(rfc8785.dumps(body["inputRef"])) if input_id else 0
            charge(connection, GOAL_CONTROL_BYTES, input_size)
            if input_id:
                connection.execute(
                    text("INSERT INTO payload.goal_inputs VALUES (:id,CAST(:ref AS jsonb))"),
                    {"id": input_id, "ref": rfc8785.dumps(body["inputRef"]).decode()},
                )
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
            if input_id:
                record["inputRef"] = body["inputRef"]
            return record

        return CommandLedger(self.store).execute(
            identity,
            CommandTarget("POST", self.base, "owner:goal:manage", self.agent, {}),
            content,
            lock_revision=revision,
            mutate=mutate,
            creation=True,
        )

    def _owner(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        self.lock(connection)
        self.store.authorize(
            connection, identity.principal_id, "owner:records:read", identity.receiver_id
        )
        self.store.assert_identity_current(connection, identity)

    def _view(self, connection: Connection, row: dict[str, Any]) -> dict[str, Any]:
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
                return self._view(connection, self.load(connection, goal))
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
                result: dict[str, Any] = {
                    "items": [
                        self._view(connection, self.load(connection, goal))
                        for goal in ids[: query.page.limit]
                    ]
                }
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
        retained: dict[str, Any] = {}

        def revision(connection: Connection) -> int:
            retained.update(self.load(connection, goal))
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            self.advance(connection, retained)
            record = retained["record"]
            command = body["command"]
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
                self.expire_due(connection)
                count = connection.execute(
                    text(
                        "SELECT count(*) FROM control.goals WHERE "
                        "record->>'lifecycle' IN ('active','blocked')"
                    )
                ).scalar_one()
                if count >= self.policy.limits(connection)["pursuedGoalLimit"]:
                    raise ServiceFault("rate_limited", 429)
                record["lifecycle"] = "blocked" if record.get("blockers") else "active"
            else:
                record["lifecycle"] = "suspended" if command == "suspend" else "cancelled"
            record.update(revision=record["revision"] + 1, updatedAt=timestamp(datetime.now(UTC)))
            if command in {"suspend", "cancel"}:
                self.close_unanswered(connection, goal, root_only=command == "suspend")
            if command in {"suspend", "cancel", "resume"}:
                connection.execute(
                    text(
                        "UPDATE control.goals SET scope_closed_at="
                        "CASE WHEN :resume THEN NULL ELSE coalesce(scope_closed_at,:at) END "
                        "WHERE goal_id=:id"
                    ),
                    {"id": goal, "resume": command == "resume", "at": datetime.now(UTC)},
                )
            self.save(connection, retained)
            return self._view(connection, retained)

        return CommandLedger(self.store, safety=body["command"] in {"suspend", "cancel"}).execute(
            identity,
            CommandTarget(
                "POST",
                f"{self.base}/{goal}/commands",
                "owner:goal:manage",
                self.agent,
                {"goalId": goal},
            ),
            content,
            lock_revision=revision,
            mutate=mutate,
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
