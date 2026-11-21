"""Renew only explicitly activated standing budgets at the original root authority.

The installed controller calls this compatibility seam; no wire caller supplies
usage, time or a proposed top-up. Allocation, revision spending, manual increases
and renewal share the storage authority lock and a single database transaction.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, goal_accounting_state, timestamp
from mycelial.services.recovery_goal_accounting_types import GoalAccountingState, GoalRenewalFacts
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge
from mycelial.services.work import digest


def interval_index(policy: dict[str, Any], now: datetime) -> int:
    """Use integer microseconds so rounding cannot process a future interval."""
    elapsed = now - datetime.fromisoformat(policy["anchorAt"])
    microseconds = (elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
    return max(0, microseconds // (int(policy["intervalSeconds"]) * 1_000_000))


class RenewalStore:
    """Expose authenticated renewal and bounded owner accounting to installed controllers."""

    def __init__(self, goals: GoalStore) -> None:
        """Bind accounting to one provisioned original root authority."""
        self.goals, self.store, self.policy = goals, goals.store, goals.policy

    def activate(
        self,
        connection: Connection,
        body: dict[str, Any],
        reference: dict[str, str],
        accounting_key: UUID,
    ) -> None:
        """Bind an owner policy to one standing goal, skipping pre-activation intervals."""
        if body["goalRef"]["agentId"] != str(self.goals.agent):
            raise ServiceFault("forbidden", 403)
        row = self.goals.load(connection, UUID(body["goalRef"]["goalId"]))
        if row["record"]["kind"] != "standing":
            raise ServiceFault("renewal_requires_standing_goal", 409)
        now = datetime.now(UTC)
        floor = interval_index(body, now) if body["enabled"] else 0
        if floor > 9223372036854775807:
            raise ServiceFault("invalid_request", 400)
        previous = (
            connection.execute(
                text("SELECT * FROM control.goal_renewal_policies WHERE goal_id=:goal"),
                {"goal": row["goal_id"]},
            )
            .mappings()
            .one_or_none()
        )
        capture = self.goals.accounting
        prepared = None
        pinned = None
        if capture.active(connection):
            proposal = goal_accounting_state(
                row,
                GoalRenewalFacts(
                    policySha256=reference["sha256"],
                    intervalIndex=floor,
                    recordedAt=timestamp(now),
                    targetRequestRemaining=body.get("targetRequestRemaining"),
                    targetRevisionRemaining=body.get("targetRevisionRemaining"),
                ),
            )
            prepared = capture.prepare(
                connection,
                "goal_renewal_policy",
                row["goal_id"],
                accounting_key,
                goal_accounting_state(row, self._floor(previous)),
                request_sha256=digest(reference),
                proposal=proposal,
            )
            pinned = prepared.plan.proposal if prepared is not None else None
            if not isinstance(pinned, GoalAccountingState) or pinned.renewal is None:
                raise ServiceFault("journal_capture_pending")
            now = datetime.fromisoformat(pinned.renewal.recordedAt)
            floor = pinned.renewal.intervalIndex
        if previous is None:
            charge(connection, 2048, 0)
        connection.execute(
            text(
                "INSERT INTO control.goal_renewal_policies VALUES (:goal,CAST(:ref AS jsonb),"
                ":now,:floor) ON CONFLICT(goal_id) DO UPDATE SET policy_ref=EXCLUDED.policy_ref,"
                "activated_at=EXCLUDED.activated_at,interval_floor=EXCLUDED.interval_floor"
            ),
            dict(goal=row["goal_id"], ref=rfc8785.dumps(reference).decode(), now=now, floor=floor),
        )
        if isinstance(pinned, GoalAccountingState):
            capture.save(connection, prepared, pinned)

    @staticmethod
    def _floor(cursor: Any) -> GoalRenewalFacts | None:
        if cursor is None:
            return None
        return GoalRenewalFacts(
            policySha256=cursor["policy_ref"]["sha256"],
            intervalIndex=cursor["interval_floor"],
            recordedAt=timestamp(cursor["activated_at"]),
        )

    def _manage(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        self.goals._owner(connection, identity)
        self.store.authorize(
            connection, identity.principal_id, "owner:goal:manage", identity.receiver_id
        )

    def _publish_pending(
        self, identity: AuthenticatedIdentity, goal: UUID
    ) -> dict[str, Any] | None:
        """Finish only this operation's original committed interval before opening a new one."""
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            if not capture.active(connection):
                return None
            self._manage(connection, identity)
            change = connection.execute(
                text("""
                SELECT change_id, (capsule->'after'->'renewal'->>'renewalId')::uuid AS id
                FROM control.recovery_accounting_changes WHERE family='goals' AND subject=:goal
                AND terminal_receipt IS NULL AND capsule->'plan'->>'operation'='goal_renewal'
            """),
                {"goal": goal},
            ).one_or_none()
        if change is None:
            return None
        capture.publish(change.change_id)
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            self.goals.require_accounting(connection, goal)
            record = connection.execute(
                text("""
                SELECT record FROM control.goal_renewals WHERE goal_id=:goal AND renewal_id=:id
            """),
                {"goal": goal, "id": change.id},
            ).scalar_one()
            return dict(record)

    def process(self, identity: AuthenticatedIdentity, goal: UUID) -> dict[str, Any] | None:
        """Process only the latest due interval; retry returns its immutable original record."""
        retry = self._publish_pending(identity, goal)
        if retry is not None:
            return retry
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            row = self.goals.load(connection, goal)
            self.goals.advance(connection, row)
            record = row["record"]
            if record["kind"] != "standing" or record["lifecycle"] not in {"active", "blocked"}:
                return None
            self.goals.require_accounting(connection, goal)
            cursor = (
                connection.execute(
                    text("SELECT * FROM control.goal_renewal_policies WHERE goal_id=:goal"),
                    {"goal": goal},
                )
                .mappings()
                .one_or_none()
            )
            if cursor is None:
                return None
            try:
                policy = self.policy.require_definition(
                    connection, "renewal_policy", cursor["policy_ref"]
                )
                self.policy.require_definition(
                    connection, "goal_type", record["goalTypeRef"], pinned=True
                )
            except ServiceFault as error:
                if error.code == "definition_unavailable":
                    return None
                raise
            if not policy["enabled"]:
                return None
            now = datetime.now(UTC)
            if "deadline" in record and now >= datetime.fromisoformat(record["deadline"]):
                return None
            index = interval_index(policy, now)
            if index <= cursor["interval_floor"]:
                return None
            prior = connection.execute(
                text(
                    "SELECT record FROM control.goal_renewals WHERE goal_id=:goal "
                    "AND policy_digest=:sha AND interval_index=:index"
                ),
                dict(goal=goal, sha=cursor["policy_ref"]["sha256"], index=index),
            ).scalar_one_or_none()
            if prior is not None:
                return dict(prior)
            key = uuid5(goal, f"goal_renewal:{cursor['policy_ref']['sha256']}:{index}")
            before = (
                goal_accounting_state(row, self._floor(cursor))
                if capture.active(connection)
                else None
            )
            budget = record["workBudget"]
            renewal: dict[str, Any] = dict(
                renewalId=str(uuid4()),
                goalRef=record["goalRef"],
                policyRef=cursor["policy_ref"],
                intervalIndex=index,
                renewedAt=timestamp(now),
                targetRequestRemaining=policy["targetRequestRemaining"],
                targetRevisionRemaining=policy["targetRevisionRemaining"],
            )
            for prefix, ceiling, used, target in (
                ("requests", "requestLimit", "requestsUsed", "targetRequestRemaining"),
                ("revisions", "revisionLimit", "revisionsUsed", "targetRevisionRemaining"),
            ):
                renewal[prefix + "Before"] = dict(ceiling=budget[ceiling], used=budget[used])
                budget[ceiling] = max(budget[ceiling], budget[used] + policy[target])
                renewal[prefix + "After"] = dict(ceiling=budget[ceiling], used=budget[used])
            # Only allowance blockers may clear. Renewal cannot restore execution,
            # disclosure, membership or an explicit suspension's authority.
            blockers = list(record.get("blockers", []))
            for reason, ceiling, used in (
                ("request_allowance_exhausted", "requestLimit", "requestsUsed"),
                ("revision_allowance_exhausted", "revisionLimit", "revisionsUsed"),
            ):
                if budget[ceiling] > budget[used]:
                    blockers = [item for item in blockers if item != reason]
            record["blockers"] = blockers
            if record["lifecycle"] == "blocked" and not blockers:
                record["lifecycle"] = "active"
            record.update(revision=record["revision"] + 1, updatedAt=timestamp(now))
            prepared = None
            pinned = None
            if before is not None:
                proposal = goal_accounting_state(
                    row,
                    GoalRenewalFacts(
                        policySha256=cursor["policy_ref"]["sha256"],
                        intervalIndex=index,
                        renewalId=renewal["renewalId"],
                        recordedAt=renewal["renewedAt"],
                        targetRequestRemaining=renewal["targetRequestRemaining"],
                        targetRevisionRemaining=renewal["targetRevisionRemaining"],
                    ),
                )
                prepared = capture.prepare(
                    connection,
                    "goal_renewal",
                    goal,
                    key,
                    before,
                    request_sha256=digest(
                        {"index": index, "policy": cursor["policy_ref"]["sha256"]}
                    ),
                    proposal=proposal,
                )
                pinned = prepared.plan.proposal if prepared is not None else None
                if (
                    not isinstance(pinned, GoalAccountingState)
                    or pinned.renewal is None
                    or pinned.renewal.renewalId is None
                ):
                    raise ServiceFault("journal_capture_pending")
                renewal["renewalId"] = pinned.renewal.renewalId
                renewal["renewedAt"] = pinned.renewal.recordedAt
                record["updatedAt"] = pinned.updatedAt
            validate_record("RenewalRecord", renewal)
            encoded = rfc8785.dumps(renewal)
            charge(connection, 1024 + len(encoded), 0)
            connection.execute(
                text(
                    "INSERT INTO control.goal_renewals VALUES "
                    "(:id,:goal,:sha,:index,CAST(:record AS jsonb))"
                ),
                dict(
                    id=UUID(renewal["renewalId"]),
                    goal=goal,
                    sha=cursor["policy_ref"]["sha256"],
                    index=index,
                    record=encoded.decode(),
                ),
            )
            if not self.goals.save(connection, row, unexpired=True):
                raise ServiceFault("goal_stopped", 409)
            if isinstance(pinned, GoalAccountingState):
                capture.save(
                    connection,
                    prepared,
                    goal_accounting_state(row, pinned.renewal),
                )
        capture.publish(key)
        return renewal

    def history(self, identity: AuthenticatedIdentity, goal: UUID) -> list[dict[str, Any]]:
        """Inspect the latest 100 safe accounting records without reading policy payloads."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            self.goals.load(connection, goal)
            self.goals.require_accounting(connection, goal)
            records = connection.execute(
                text(
                    "SELECT record FROM control.goal_renewals WHERE goal_id=:goal "
                    "ORDER BY (record->>'renewedAt')::timestamptz DESC,renewal_id DESC LIMIT 100"
                ),
                {"goal": goal},
            ).scalars()
            return [dict(record) for record in records]
