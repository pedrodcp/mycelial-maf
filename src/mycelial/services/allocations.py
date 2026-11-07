"""Issue charged root request units and require the addressed provider's online claim.

An allocation record is bookkeeping, never a portable execution permission. The
provider must claim at the original configured authority before independently
admitting work. Unknown acceptance keeps its outstanding reservation held.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge
from mycelial.services.wire import decode_body

ALLOCATION_BYTES = 8192


class AllocationStore:
    """Serialize shared counters, identity bindings, claims and conservative reservations."""

    def __init__(self, goals: GoalStore, authority: LiveAuthority | None) -> None:
        """Use installed membership transport; no body can select an authority endpoint."""
        self.goals, self.authority = goals, authority
        self.store = goals.store

    def _peer(
        self, connection: Connection, identity: AuthenticatedIdentity, scope: str, agent: str
    ) -> None:
        self.goals.lock(connection)
        self.store.assert_identity_current(connection, identity)
        row = (
            connection.execute(
                text("SELECT * FROM control.principals WHERE principal_id=:id"),
                {"id": identity.principal_id},
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or not row["enabled"]
            or row["kind"] != "agent"
            or scope not in row["scopes"]
            or str(row["agent_id"]) != agent
            or str(row["network_id"]) != self.store.settings.network_id
            or str(identity.receiver_id) != self.store.settings.instance_id
        ):
            raise ServiceFault("forbidden", 403)

    def _members(self, binding: dict[str, Any]) -> tuple[MembershipPermit, MembershipPermit]:
        if self.authority is None:
            raise ServiceFault("allocation_authority_unavailable")
        local = self.goals.agent
        return (
            self.authority.verify(UUID(binding["requesterAgentId"]), local),
            self.authority.verify(UUID(binding["recipientAgentId"]), local),
        )

    def _current(
        self, connection: Connection, permits: tuple[MembershipPermit, MembershipPermit]
    ) -> None:
        if self.authority is None:
            raise ServiceFault("allocation_authority_unavailable")
        for permit in permits:
            self.authority.assert_current(connection, permit)

    def _binding(self, binding: dict[str, Any]) -> None:
        validate_record("AllocationBinding", binding)
        if len(rfc8785.dumps(binding)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        if (
            binding["networkId"] != self.store.settings.network_id
            or binding["rootGoalRef"]["agentId"] != self.store.settings.instance_id
            or binding["capabilityRef"]["providerAgentId"] != binding["recipientAgentId"]
        ):
            raise ServiceFault("forbidden", 403)
        accept = datetime.fromisoformat(binding["acceptBy"])
        complete = datetime.fromisoformat(binding["completeBy"])
        if accept > complete or (
            "inputDueBy" in binding
            and not accept <= datetime.fromisoformat(binding["inputDueBy"]) <= complete
        ):
            raise ServiceFault("invalid_request", 400)

    def _scope(
        self, connection: Connection, row: dict[str, Any], binding: dict[str, Any], *, new: bool
    ) -> None:
        record = row["record"]
        self.goals.policy.require_definition(
            connection, "goal_type", record["goalTypeRef"], pinned=True
        )
        if binding["scope"] == "goal_plan":
            if binding["requesterAgentId"] != self.store.settings.instance_id:
                raise ServiceFault("forbidden", 403)
            if record["lifecycle"] not in {"active", "blocked"}:
                raise ServiceFault("goal_stopped", 403)
        else:
            if record["lifecycle"] in {"failed", "cancelled", "expired"}:
                raise ServiceFault("goal_stopped", 403)
            parent = connection.execute(
                text(
                    "SELECT record FROM control.request_allocations WHERE goal_id=:goal "
                    "AND continuation_open AND record->'acceptanceObservation'->'taskRef'="
                    "CAST(:task AS jsonb) AND record->'binding'->>'recipientAgentId'=:requester"
                ),
                {
                    "goal": row["goal_id"],
                    "task": rfc8785.dumps(binding["parentTaskRef"]).decode(),
                    "requester": binding["requesterAgentId"],
                },
            ).scalar_one_or_none()
            if parent is None or datetime.fromisoformat(
                binding["completeBy"]
            ) > datetime.fromisoformat(parent["binding"]["completeBy"]):
                raise ServiceFault("parent_task_authority_unavailable", 403)
        now = datetime.now(UTC)
        if now >= datetime.fromisoformat(binding["acceptBy"]):
            raise ServiceFault("acceptance_elapsed", 409)
        if "deadline" in record and datetime.fromisoformat(
            binding["completeBy"]
        ) > datetime.fromisoformat(record["deadline"]):
            raise ServiceFault("forbidden", 403)
        if new:
            limits = self.goals.policy.limits(connection, [row["inherited_limits"]])
            if datetime.fromisoformat(binding["completeBy"]) > now + timedelta(
                seconds=limits["completionSeconds"]
            ) or datetime.fromisoformat(binding["acceptBy"]) > now + timedelta(
                seconds=limits["acceptanceSeconds"]
            ):
                raise ServiceFault("forbidden", 403)
            if "inputDueBy" in binding and datetime.fromisoformat(
                binding["inputDueBy"]
            ) > now + timedelta(seconds=limits["inputDeliverySeconds"]):
                raise ServiceFault("forbidden", 403)

    def _load(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.request_allocations WHERE allocation_id=:id"),
                {"id": identifier},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        record = dict(row["record"])
        validate_record("AllocationRecord", record)
        if (
            hashlib.sha256(rfc8785.dumps(record["binding"])).hexdigest() != row["binding_sha256"]
            or record["authorityAgentId"] != self.store.settings.instance_id
        ):
            raise ServiceFault("allocation_unavailable")
        return {**dict(row), "record": record}

    def _save(self, connection: Connection, row: dict[str, Any]) -> None:
        validate_record("AllocationRecord", row["record"])
        encoded = rfc8785.dumps(row["record"])
        if len(encoded) > ALLOCATION_BYTES - 1024:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.request_allocations SET record=CAST(:record AS "
                "jsonb), reservation_held=:held WHERE allocation_id=:id"
            ),
            {
                "id": row["allocation_id"],
                "record": encoded.decode(),
                "held": row["reservation_held"],
            },
        )

    def _close_elapsed(self, connection: Connection, goal: UUID) -> None:
        ids = list(
            connection.execute(
                text(
                    "SELECT allocation_id FROM control.request_allocations "
                    "WHERE goal_id=:goal AND reservation_held AND "
                    "record->>'state'='issued'"
                ),
                {"goal": goal},
            ).scalars()
        )
        now = datetime.now(UTC)
        for identifier in ids:
            row = self._load(connection, identifier)
            record = row["record"]
            if now >= datetime.fromisoformat(record["expiresAt"]):
                record.update(
                    claimClosedAt=timestamp(now),
                    closeReason="acceptance_elapsed",
                    revision=record["revision"] + 1,
                )
                row["reservation_held"] = False
                self._save(connection, row)

    def allocate(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Charge one exact unit before dispatch; lost replies return the same record."""
        body = decode_body(content)
        validate_record("AllocationRequest", body)
        binding = body["binding"]
        self._binding(binding)
        permits = self._members(binding)
        goal = UUID(binding["rootGoalRef"]["goalId"])
        error: ServiceFault | None = None
        result: dict[str, Any] = {}
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self._current(connection, permits)
                row = self.goals.load(connection, goal)
                self.goals.advance(connection, row)
                digest = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
                existing = (
                    connection.execute(
                        text(
                            "SELECT allocation_id,binding_sha256 FROM "
                            "control.request_allocations WHERE goal_id=:goal "
                            "AND requester_id=:requester AND "
                            "request_id=:request"
                        ),
                        {
                            "goal": goal,
                            "requester": UUID(binding["requesterAgentId"]),
                            "request": UUID(binding["requestId"]),
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["binding_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    return dict(self._load(connection, existing["allocation_id"])["record"])
                self._scope(connection, row, binding, new=True)
                limits = self.goals.policy.limits(connection, [row["inherited_limits"]])
                budget = row["record"]["workBudget"]
                if budget["requestsUsed"] >= min(
                    budget["requestLimit"], limits["goalRequestUnits"]
                ):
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
                    # Commit this blocker/owner notification before returning denial.
                    error = ServiceFault("request_allowance_exhausted", 409)
                else:
                    self._close_elapsed(connection, goal)
                    outstanding = connection.execute(
                        text(
                            "SELECT count(*) FROM control.request_allocations "
                            "WHERE goal_id=:goal AND reservation_held"
                        ),
                        {"goal": goal},
                    ).scalar_one()
                    if outstanding >= limits["rootOutstandingLimit"]:
                        raise ServiceFault("rate_limited", 429)
                    identifier = uuid4()
                    result = {
                        "allocationId": str(identifier),
                        "authorityAgentId": str(self.goals.agent),
                        "binding": binding,
                        "revision": 1,
                        "unitsCharged": 1,
                        "state": "issued",
                        "issuedAt": timestamp(datetime.now(UTC)),
                        "expiresAt": binding["acceptBy"],
                        "acceptanceObservation": {"state": "unknown"},
                    }
                    validate_record("AllocationRecord", result)
                    charge(connection, ALLOCATION_BYTES, 0)
                    connection.execute(
                        text(
                            "INSERT INTO "
                            "control.request_allocations(allocation_id,goal_id,"
                            "requester_id,request_id,binding_sha256,record) "
                            "VALUES "
                            "(:id,:goal,:requester,:request,:digest,CAST(:recor"
                            "d AS jsonb))"
                        ),
                        {
                            "id": identifier,
                            "goal": goal,
                            "requester": UUID(binding["requesterAgentId"]),
                            "request": UUID(binding["requestId"]),
                            "digest": digest,
                            "record": rfc8785.dumps(result).decode(),
                        },
                    )
                    budget["requestsUsed"] += 1
                    row["record"].update(
                        revision=row["record"]["revision"] + 1,
                        updatedAt=timestamp(datetime.now(UTC)),
                    )
                    self.goals.save(connection, row)
            if error is not None:
                raise error
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def claim(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Claim at the original authority without fabricating provider acceptance."""
        body = decode_body(content)
        validate_record("AllocationClaim", body)
        binding = body["binding"]
        self._binding(binding)
        permits = self._members(binding)
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._peer(connection, identity, "peer:budget:claim", binding["recipientAgentId"])
                self._current(connection, permits)
                row = self._load(connection, UUID(body["allocationId"]))
                record = row["record"]
                if record["binding"] != binding:
                    raise ServiceFault("conflict", 409)
                goal = self.goals.load(connection, row["goal_id"])
                self.goals.advance(connection, goal)
                self._scope(connection, goal, binding, new=False)
                if "claimClosedAt" in record or record["acceptanceObservation"]["state"] in {
                    "declined",
                    "withdrawn",
                    "expired",
                }:
                    raise ServiceFault("conflict", 409)
                if record["state"] == "issued":
                    record.update(
                        state="claimed",
                        claimedByAgentId=binding["recipientAgentId"],
                        claimedAt=timestamp(datetime.now(UTC)),
                        revision=record["revision"] + 1,
                    )
                    self._save(connection, row)
                return dict(record)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def observe_acceptance(
        self, identity: AuthenticatedIdentity, allocation: UUID, observation: dict[str, Any]
    ) -> dict[str, Any]:
        """Record the addressed provider's durable decision separately from its claim.

        Installed compatibility/runtime seam; it is not a caller assertion accepted
        over owner HTTP. Ticket 13's authenticated admission/report adapter calls it
        only after the provider commits its decision. Unknown remains conservative.
        """
        validate_record("AcceptanceObservation", observation)
        try:
            with self.store.pools.control.begin() as connection:
                self.goals.lock(connection)
                row = self._load(connection, allocation)
                record = row["record"]
                provider = record["binding"]["recipientAgentId"]
                self._peer(connection, identity, "peer:budget:claim", provider)
                if (
                    observation["state"] == "unknown"
                    or observation.get("reportedByAgentId") != provider
                ):
                    raise ServiceFault("forbidden", 403)
                if "taskRef" in observation and observation["taskRef"]["agentId"] != provider:
                    raise ServiceFault("forbidden", 403)
                root = self.goals.load(connection, row["goal_id"])
                if (
                    observation["state"] == "accepted"
                    and record["binding"]["scope"] == "goal_plan"
                    and root["scope_closed_at"] is not None
                    and datetime.fromisoformat(observation["observedAt"]) >= root["scope_closed_at"]
                ):
                    raise ServiceFault("goal_stopped", 403)
                if (
                    observation["state"] == "accepted"
                    and "claimClosedAt" in record
                    and datetime.fromisoformat(observation["observedAt"])
                    >= datetime.fromisoformat(record["claimClosedAt"])
                ):
                    raise ServiceFault("goal_stopped", 403)
                prior = record["acceptanceObservation"]
                if prior["state"] != "unknown":
                    if prior != observation:
                        raise ServiceFault("conflict", 409)
                    return dict(record)
                if observation["state"] == "accepted" and record["state"] != "claimed":
                    raise ServiceFault("conflict", 409)
                observed = datetime.fromisoformat(observation["observedAt"])
                if (
                    observed < datetime.fromisoformat(record["issuedAt"])
                    or observed > datetime.now(UTC)
                    or (
                        observation["state"] == "accepted"
                        and observed >= datetime.fromisoformat(record["expiresAt"])
                    )
                ):
                    raise ServiceFault("invalid_request", 400)
                record.update(acceptanceObservation=observation, revision=record["revision"] + 1)
                if observation["state"] != "accepted":
                    row["reservation_held"] = False
                self._save(connection, row)
                connection.execute(
                    text(
                        "UPDATE control.request_allocations SET continuation_open=:open "
                        "WHERE allocation_id=:id"
                    ),
                    {"id": allocation, "open": observation["state"] == "accepted"},
                )
                return dict(record)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
