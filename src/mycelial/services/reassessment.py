"""Drive durable local goal checks; event content never carries management authority.

Installed controllers call tick at least once a second and after reconnect. The
SQL-only assessment adapter reads trusted local facts; it must not do I/O, execute
peer code or treat an event payload as permission. Planning and remote work run
outside these transactions. This is an explicit compatibility seam, not a default
production controller or an externally configurable callback.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.planning import PlanningStore
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota_after_commit,
    quota_change_id,
    require_storage_quota,
)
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
            retained = connection.execute(
                text("SELECT interval_seconds FROM control.goal_watches WHERE goal_id=:goal"),
                {"goal": goal},
            ).scalar_one_or_none()
            operation = uuid5(goal, "goal-watch")
            if retained is None:
                bind_quota_owner(connection, operation, digest(interval_seconds))
                charge(connection, 1024, 0)
            elif retained == interval_seconds:
                publish_storage_quota_after_commit(self.store, connection, operation)
                return
            else:
                require_storage_quota(self.store, connection, operation)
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
            binding = digest([str(principal), source, type_ref])
            operation = uuid5(goal, f"goal-subscribe:{binding}")
            if exists is not None:
                publish_storage_quota_after_commit(self.store, connection, operation)
                return
            bind_quota_owner(connection, operation, binding)
            charge(connection, 2048, 0)
            connection.execute(
                text(
                    "INSERT INTO control.goal_event_sources VALUES "
                    "(:goal,:principal,:source,:name,:version)"
                ),
                params,
            )

    def _evaluation_quota(
        self,
        connection: Connection,
        creation: UUID | None,
        event: UUID | None,
        *,
        publish: bool = False,
    ) -> None:
        if not self.store.accounting.active(connection):
            return
        if creation is None and event is None:
            # Older evaluations have no owner link. Keep pending storage proof
            # from supplying authority through that legacy row.
            self.store.require_quota_publication(connection)
            return
        instance = UUID(self.store.settings.instance_id)
        for operation in dict.fromkeys((creation, event)):
            if operation is None:
                continue
            key = quota_change_id(operation, instance, "storage", instance)
            if (
                connection.execute(
                    text("SELECT 1 FROM control.recovery_accounting_changes WHERE change_id=:id"),
                    {"id": key},
                ).scalar_one_or_none()
                is None
            ):
                raise ServiceFault("journal_capture_pending")
            if publish:
                publish_storage_quota_after_commit(self.store, connection, operation)
            else:
                self.store.accounting.require_change(connection, key)

    def _wake(
        self,
        connection: Connection,
        goal: UUID,
        *,
        operation: UUID | None = None,
        publish_existing: bool = False,
    ) -> UUID:
        latest = connection.execute(
            text(
                "SELECT evaluation_id,state,quota_operation_id,quota_event_operation_id "
                "FROM control.goal_evaluations "
                "WHERE goal_id=:goal "
                "ORDER BY (state='pending') DESC,created_at DESC,evaluation_id DESC LIMIT 1"
            ),
            {"goal": goal},
        ).one_or_none()
        if latest is not None and latest.state == "pending":
            self._evaluation_quota(
                connection,
                latest.quota_operation_id,
                latest.quota_event_operation_id,
                publish=publish_existing,
            )
            return UUID(str(latest.evaluation_id))
        predecessor = latest.evaluation_id if latest is not None else "first"
        owner = operation or uuid5(goal, f"goal-wake:{predecessor}")
        bind_quota_owner(connection, owner)
        captured = self.store.accounting.active(connection)
        identifier = (
            UUID(bytes=uuid5(goal, f"goal-evaluation:{owner}").bytes, version=4)
            if captured
            else uuid4()
        )
        charge(connection, 1024, 0)
        connection.execute(
            text(
                "INSERT INTO control.goal_evaluations"
                "(evaluation_id,goal_id,state,quota_operation_id) "
                "VALUES (:id,:goal,'pending',:operation)"
            ),
            {"id": identifier, "goal": goal, "operation": owner if captured else None},
        )
        return identifier

    def wake(self, goal: UUID) -> UUID:
        """Schedule a trusted local hint; this consumes no revision or request allowance."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            self.goals.load(connection, goal)
            return self._wake(connection, goal, publish_existing=True)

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
                operation = uuid5(row["receipt_id"], "goal-event-ingest")
                targets = list(
                    connection.execute(
                        text(
                            "SELECT s.goal_id,e.evaluation_id FROM control.goal_event_sources s "
                            "LEFT JOIN control.goal_evaluations e ON e.goal_id=s.goal_id "
                            "AND e.state='pending' WHERE "
                            "principal_id=:principal AND source_id=:source AND type_name=:name "
                            "AND type_version=:version ORDER BY s.goal_id LIMIT 65"
                        ),
                        dict(
                            principal=row["principal_id"],
                            source=row["source_id"],
                            name=body["typeRef"]["name"],
                            version=body["typeRef"]["version"],
                        ),
                    )
                )
                if len(targets) > 64:
                    raise ServiceFault("subscription_limit", 429)
                # A new target or a consumed pending evaluation changes the
                # eligible charge. Never attach that shape to an earlier intent.
                binding = digest(
                    [
                        digest(body),
                        [
                            [str(goal), None if pending is None else str(pending)]
                            for goal, pending in targets
                        ],
                    ]
                )
                bind_quota_owner(connection, operation, binding)
                captured = self.store.accounting.active(connection)
                for goal, _ in targets:
                    evaluation = self._wake(connection, goal, operation=operation)
                    charge(connection, 128, 0)
                    connection.execute(
                        text("INSERT INTO control.goal_events VALUES (:receipt,:goal,:evaluation)"),
                        dict(receipt=row["receipt_id"], goal=goal, evaluation=evaluation),
                    )
                    if captured:
                        connection.execute(
                            text(
                                "UPDATE control.goal_evaluations "
                                "SET quota_event_operation_id=:owner "
                                "WHERE evaluation_id=:id"
                            ),
                            {"owner": operation, "id": evaluation},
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

    def _schedule(self) -> None:
        """Coalesce missed periodic wakeups without fabricating repeated intervals."""
        deadline = time.monotonic() + 1.5
        cutoff = None
        for _ in range(25):
            if time.monotonic() >= deadline:
                return
            with self.store.pools.ordinary.begin() as connection:
                self.planner._manage(connection, self.identity)
                if cutoff is None:
                    cutoff = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
                due = connection.execute(
                    text(
                        "SELECT goal_id,due_at FROM control.goal_watches "
                        "WHERE due_at<=:cutoff ORDER BY due_at,goal_id LIMIT 1"
                    ),
                    {"cutoff": cutoff},
                ).one_or_none()
                if due is None:
                    return
                require_storage_quota(self.store, connection, uuid5(due.goal_id, "goal-watch"))
                operation = uuid5(due.goal_id, f"goal-watch-due:{due.due_at.isoformat()}")
                self._wake(connection, due.goal_id, operation=operation)
                connection.execute(
                    text(
                        "UPDATE control.goal_watches SET due_at=clock_timestamp()+"
                        "make_interval(secs=>interval_seconds) WHERE goal_id=:goal"
                    ),
                    {"goal": due.goal_id},
                )

    def tick(self, goal_id: UUID | None = None) -> bool:
        """Evaluate root criteria before planning when the trusted outcome adapter is installed."""
        if self._retry_planning(goal_id):
            return True
        self._schedule()
        if self.outcomes is None:
            return self._tick(goal_id)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            due = (
                connection.execute(
                    text(
                        "SELECT evaluation_id,goal_id,quota_operation_id,quota_event_operation_id "
                        "FROM control.goal_evaluations WHERE "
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
            self._evaluation_quota(
                connection, due["quota_operation_id"], due["quota_event_operation_id"]
            )
        from mycelial.services.renewal import RenewalStore

        RenewalStore(self.goals).process(self.identity, due["goal_id"])
        try:
            self.outcomes.evaluate(self.identity, due["goal_id"], evaluation=due["evaluation_id"])
        except ServiceFault as error:
            if error.code == "goal_check_in_progress":
                return False
            raise
        return self._tick(due["goal_id"])

    def _retry_planning(self, goal_id: UUID | None) -> bool:
        pending = self.planner.retryable_evaluations(self.identity, goal_id)
        if not pending:
            return False
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
            retained = connection.execute(
                text("""
                    SELECT e.evaluation_id,e.goal_id,e.quota_operation_id,e.quota_event_operation_id
                    FROM control.goal_evaluations e
                    LEFT JOIN control.plan_runs r USING(evaluation_id)
                    WHERE e.evaluation_id=ANY(CAST(:ids AS uuid[]))
                        AND e.holder=:holder
                        AND e.claim_until>clock_timestamp()
                        AND ((r.attempt_id IS NULL AND e.state='evaluating') OR (
                            r.holder=:holder AND r.goal_id=e.goal_id
                            AND r.complete_by>clock_timestamp()
                            AND ((r.state='planning' AND e.state='evaluating') OR (
                                r.state='active' AND e.state='done' AND e.outcome='revised'))))
                    ORDER BY e.created_at,e.evaluation_id LIMIT 1
                """),
                {"ids": pending, "holder": self.planner.holder},
            ).one_or_none()
            if retained is None:
                return False
            self._evaluation_quota(
                connection, retained.quota_operation_id, retained.quota_event_operation_id
            )
        return self._plan_evaluation(retained.goal_id, retained.evaluation_id)

    def _tick(self, goal_id: UUID | None = None) -> bool:
        """Recover durable checks, evaluate once, then invoke charged planning outside SQL."""
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, self.identity)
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
            self._evaluation_quota(
                connection, evaluation["quota_operation_id"], evaluation["quota_event_operation_id"]
            )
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
        return self._plan_evaluation(goal, identifier)

    def _plan_evaluation(self, goal: UUID, identifier: UUID) -> bool:
        try:
            self.planner.plan(self.identity, goal, revise=True, evaluation=identifier)
            outcome = "revised"
        except ServiceFault as error:
            if (
                error.code == "planning_in_progress"
                or identifier in self.planner.retryable_evaluations(self.identity, goal)
            ):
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
