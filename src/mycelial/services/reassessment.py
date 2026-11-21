"""Drive durable local goal checks; event content never carries management authority.

Installed controllers call tick at least once a second and after reconnect. The
SQL-only assessment adapter reads trusted local facts; it must not do I/O, execute
peer code or treat an event payload as permission. Planning and remote work run
outside these transactions. This is an explicit compatibility seam, not a default
production controller or an externally configurable callback.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.planning import PlanningStore
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import local_record_deadline, require_record
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge
from mycelial.services.work import digest

if TYPE_CHECKING:
    from mycelial.services.goal_outcomes import GoalOutcomeStore


class GoalController:
    """Coalesce scheduling only, retaining every event and charged attempt durably."""

    def __init__(
        self,
        planner: PlanningStore,
        identity: AuthenticatedIdentity,
        *,
        needs_revision: Callable[[Connection, UUID, dict[str, Any] | None], bool] | None = None,
        outcomes: GoalOutcomeStore | None = None,
    ) -> None:
        """Install owner authority and an optional SQL-only current-facts assessment."""
        self.planner, self.identity = planner, identity
        self.store, self.goals = planner.store, planner.goals
        if outcomes is not None and outcomes.planner is not planner:
            raise ValueError("outcome_planner_binding_required")
        self.needs_revision, self.outcomes = needs_revision, outcomes

    def watch(self, goal: UUID, *, interval_seconds: int = 60) -> None:
        """Install bounded periodic checks without granting permission to pursue a goal."""
        if type(interval_seconds) is not int or not 1 <= interval_seconds <= 86400:
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            exists = connection.execute(
                text("SELECT 1 FROM control.goal_watches WHERE goal_id=:goal"), {"goal": goal}
            ).scalar_one_or_none()
            if exists is None:
                bind_quota_owner(connection, uuid5(goal, "goal-watch"), digest(interval_seconds))
                charge(connection, 1024, 0)
            connection.execute(
                text(
                    "INSERT INTO control.goal_watches VALUES "
                    "(:goal,:seconds,clock_timestamp()+make_interval(secs=>:seconds)) "
                    "ON CONFLICT(goal_id) DO UPDATE SET interval_seconds=:seconds"
                ),
                {"goal": goal, "seconds": interval_seconds},
            )

    def subscribe(self, goal: UUID, principal: UUID, source: str, type_ref: dict[str, str]) -> None:
        """Bind relevance to an exact registered publisher, never a payload-selected goal."""
        if (
            not source
            or len(source) > 256
            or set(type_ref) != {"name", "version"}
            or any(not value or len(value) > 256 for value in type_ref.values())
        ):
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            params = dict(goal=goal, principal=principal, source=source, **type_ref)
            grant = connection.execute(
                text(
                    "SELECT 1 FROM control.event_sources WHERE principal_id=:principal "
                    "AND source_id=:source AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one_or_none()
            if grant is None:
                raise ServiceFault("forbidden", 403)
            count = connection.execute(
                text("SELECT count(*) FROM control.goal_event_sources WHERE goal_id=:goal"), params
            ).scalar_one()
            if count >= 64:
                raise ServiceFault("subscription_limit", 429)
            fanout = connection.execute(
                text(
                    "SELECT count(*) FROM control.goal_event_sources WHERE principal_id=:principal "
                    "AND source_id=:source AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one()
            if fanout >= 64:
                raise ServiceFault("subscription_limit", 429)
            exists = connection.execute(
                text(
                    "SELECT 1 FROM control.goal_event_sources WHERE goal_id=:goal "
                    "AND principal_id=:principal AND source_id=:source "
                    "AND type_name=:name AND type_version=:version"
                ),
                params,
            ).scalar_one_or_none()
            if exists is not None:
                return
            binding = digest([str(principal), source, type_ref])
            bind_quota_owner(connection, uuid5(goal, f"goal-subscribe:{binding}"), binding)
            charge(connection, 2048, 0)
            connection.execute(
                text(
                    "INSERT INTO control.goal_event_sources VALUES "
                    "(:goal,:principal,:source,:name,:version)"
                ),
                params,
            )

    def _wake(self, connection: Connection, goal: UUID) -> UUID:
        latest = connection.execute(
            text(
                "SELECT evaluation_id,state FROM control.goal_evaluations WHERE goal_id=:goal "
                "ORDER BY (state='pending') DESC,created_at DESC,evaluation_id DESC LIMIT 1"
            ),
            {"goal": goal},
        ).one_or_none()
        if latest is not None and latest.state == "pending":
            return UUID(str(latest.evaluation_id))
        predecessor = latest.evaluation_id if latest is not None else "first"
        bind_quota_owner(connection, uuid5(goal, f"goal-wake:{predecessor}"))
        identifier = uuid4()
        charge(connection, 1024, 0)
        connection.execute(
            text(
                "INSERT INTO control.goal_evaluations(evaluation_id,goal_id,state) "
                "VALUES (:id,:goal,'pending')"
            ),
            {"id": identifier, "goal": goal},
        )
        return identifier

    def wake(self, goal: UUID) -> UUID:
        """Schedule a trusted local hint; this consumes no revision or request allowance."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            return self._wake(connection, goal)

    def ingest(self) -> bool:
        """Route one retained event in receipt order and commit its processing marker."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            row = (
                connection.execute(
                    text(
                        "SELECT i.receipt_id,i.principal_id,i.source_id,i.receipt,"
                        "i.history_delete_by,p.body "
                        "FROM control.inbox i LEFT JOIN payload.deliveries p "
                        "ON p.id=i.receipt_id WHERE i.channel='event' AND i.state='pending' "
                        "ORDER BY i.sequence LIMIT 1 FOR UPDATE OF i SKIP LOCKED"
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return False
            body = row["body"]
            from mycelial.services.history_retention import history_available

            expired = (
                body is None
                or not history_available(
                    connection,
                    datetime.fromisoformat(row["receipt"]["receivedAt"]),
                    pinned=row["history_delete_by"],
                    local_seconds=self.store.settings.history_retention_seconds,
                )
                or (
                    "expiresAt" in body
                    and datetime.fromisoformat(body["expiresAt"]) <= datetime.now(UTC)
                )
            )
            first_until = local_record_deadline(
                self.store, connection, "inbox", str(row["receipt_id"])
            )
            expired = expired or (first_until is not None and datetime.now(UTC) >= first_until)
            if not expired:
                require_record(self.store, connection, "inbox", str(row["receipt_id"]))
                bind_quota_owner(
                    connection, uuid5(row["receipt_id"], "goal-event-ingest"), digest(body)
                )
                targets = list(
                    connection.execute(
                        text(
                            "SELECT goal_id FROM control.goal_event_sources WHERE "
                            "principal_id=:principal AND source_id=:source AND type_name=:name "
                            "AND type_version=:version ORDER BY goal_id LIMIT 65"
                        ),
                        dict(
                            principal=row["principal_id"],
                            source=row["source_id"],
                            name=body["typeRef"]["name"],
                            version=body["typeRef"]["version"],
                        ),
                    ).scalars()
                )
                if len(targets) > 64:
                    raise ServiceFault("subscription_limit", 429)
                for goal in targets:
                    evaluation = self._wake(connection, goal)
                    charge(connection, 128, 0)
                    connection.execute(
                        text("INSERT INTO control.goal_events VALUES (:receipt,:goal,:evaluation)"),
                        dict(receipt=row["receipt_id"], goal=goal, evaluation=evaluation),
                    )
            connection.execute(
                text(
                    "UPDATE control.inbox SET state='processed',disposition="
                    "CASE WHEN :expired THEN 'expired_content' ELSE disposition END "
                    "WHERE receipt_id=:id AND state='pending'"
                ),
                {"id": row["receipt_id"], "expired": expired},
            )
            DeliveryCoordinator._release(connection, row["principal_id"], "inbox")
            return True

    def _schedule(self, connection: Connection) -> None:
        """Coalesce missed periodic wakeups without fabricating repeated intervals."""
        due = list(
            connection.execute(
                text(
                    "SELECT goal_id,due_at FROM control.goal_watches "
                    "WHERE due_at<=clock_timestamp() ORDER BY due_at,goal_id LIMIT 25"
                )
            )
        )
        if due:
            first = due[0]
            bind_quota_owner(
                connection, uuid5(first.goal_id, f"goal-watch-due:{first.due_at.isoformat()}")
            )
        for goal, _ in due:
            self._wake(connection, goal)
            connection.execute(
                text(
                    "UPDATE control.goal_watches SET due_at=clock_timestamp()+"
                    "make_interval(secs=>interval_seconds) WHERE goal_id=:goal"
                ),
                {"goal": goal},
            )

    def tick(self, goal_id: UUID | None = None) -> bool:
        """Evaluate root criteria before planning when the trusted outcome adapter is installed."""
        if self.outcomes is None:
            return self._tick(goal_id)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self._schedule(connection)
            due = (
                connection.execute(
                    text(
                        "SELECT evaluation_id,goal_id FROM control.goal_evaluations WHERE "
                        "(CAST(:goal AS uuid) IS NULL OR goal_id=:goal) AND "
                        "(state='pending' OR (state='evaluating' "
                        "AND claim_until<=clock_timestamp())) "
                        "ORDER BY created_at,evaluation_id LIMIT 1"
                    ),
                    {"goal": goal_id},
                )
                .mappings()
                .one_or_none()
            )
            if due is None:
                return False
        from mycelial.services.renewal import RenewalStore

        RenewalStore(self.goals).process(self.identity, due["goal_id"])
        try:
            self.outcomes.evaluate(self.identity, due["goal_id"], evaluation=due["evaluation_id"])
        except ServiceFault as error:
            if error.code == "goal_check_in_progress":
                return False
            raise
        return self._tick(due["goal_id"])

    def _tick(self, goal_id: UUID | None = None) -> bool:
        """Recover durable checks, evaluate once, then invoke charged planning outside SQL."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self._schedule(connection)
            evaluation = (
                connection.execute(
                    text(
                        "SELECT * FROM control.goal_evaluations e WHERE "
                        "(CAST(:goal AS uuid) IS NULL OR e.goal_id=:goal) AND ("
                        "(state='evaluating' AND claim_until<=clock_timestamp()) OR "
                        "(state='pending' AND NOT EXISTS (SELECT 1 FROM control.goal_evaluations r "
                        "WHERE r.goal_id=e.goal_id AND r.state='evaluating'))) "
                        "ORDER BY created_at,evaluation_id LIMIT 1"
                    ),
                    {"goal": goal_id},
                )
                .mappings()
                .one_or_none()
            )
            if evaluation is None:
                return False
            identifier, goal = evaluation["evaluation_id"], evaluation["goal_id"]
            connection.execute(
                text("UPDATE control.goal_evaluations SET holder=:holder WHERE evaluation_id=:id"),
                {"id": identifier, "holder": self.planner.holder},
            )
            row = self.goals.load(connection, goal)
            self.goals.advance(connection, row)
            active = self.planner._run(connection, goal, "active")
            plan = self.planner._body(connection, active)[0] if active else None
            interrupted = self.planner._run(connection, goal, "planning")
            if interrupted and interrupted["complete_by"] <= datetime.now(UTC):
                key = self.planner.close_attempt(connection, interrupted, "planning_interrupted")
                self.goals.accounting.publish_after_commit(connection, key)
            outcome = None
            prior = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE evaluation_id=:id"),
                    {"id": identifier},
                )
                .mappings()
                .one_or_none()
            )
            if prior and prior["state"] == "planning":
                if prior["complete_by"] > datetime.now(UTC):
                    return False
                key = self.planner.close_attempt(connection, dict(prior), "planning_interrupted")
                self.goals.accounting.publish_after_commit(connection, key)
                self._done(connection, identifier, "planning_interrupted")
                return True
            if prior:
                self._done(
                    connection,
                    identifier,
                    "revised" if prior["state"] == "active" else "planning_unavailable",
                )
                return True
            if row["record"]["lifecycle"] not in {"active", "blocked"}:
                outcome = "goal_stopped"
            elif (
                row["record"]["kind"] == "standing"
                and row["record"]["satisfaction"]["state"] != "unsatisfied"
            ):
                outcome = "unchanged"
            else:
                required = (
                    self.needs_revision(connection, goal, plan)
                    if self.needs_revision
                    else plan is None
                )
                if type(required) is not bool:
                    raise ServiceFault("invalid_assessment", 403)
                if not required:
                    outcome = "unchanged"
            if outcome:
                self._done(connection, identifier, outcome)
                return True
            limits = self.planner.policy.limits(connection, [row["inherited_limits"]])
            connection.execute(
                text(
                    "UPDATE control.goal_evaluations SET state='evaluating', "
                    "claim_until=clock_timestamp()+make_interval(secs=>:seconds) "
                    "WHERE evaluation_id=:id"
                ),
                {"id": identifier, "seconds": limits["plannerSeconds"] + 5},
            )
        try:
            self.planner.plan(self.identity, goal, revise=True, evaluation=identifier)
            outcome = "revised"
        except ServiceFault as error:
            if error.code == "planning_in_progress":
                # Keep the event pending for reassessment after the other attempt settles.
                return True
            outcome = (
                error.code
                if error.code
                in {
                    "revision_allowance_exhausted",
                    "goal_stopped",
                    "planning_in_progress",
                    "retained_step_conflict",
                    "planning_authority_unavailable",
                }
                else "planning_unavailable"
            )
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self._done(connection, identifier, outcome)
        return True

    def _done(self, connection: Connection, identifier: UUID, outcome: str) -> None:
        connection.execute(
            text(
                "UPDATE control.goal_evaluations SET state='done',outcome=:outcome "
                "WHERE evaluation_id=:id AND holder=:holder"
            ),
            {"id": identifier, "outcome": outcome, "holder": self.planner.holder},
        )
