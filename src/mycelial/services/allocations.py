"""Issue charged root request units and require the addressed provider's online claim.

An allocation record is bookkeeping, never a portable execution permission. The
provider must claim at the original configured authority before independently
admitting work. Unknown acceptance keeps its outstanding reservation held.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.delegation import DelegationBounds, task_settled
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.peer_access import require_peer
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge
from mycelial.services.wire import decode_body
from mycelial.services.work_client import WorkClient

ALLOCATION_BYTES = 8192
ParentAuthority = tuple[dict[str, Any], float]


def accepted_binding(terms: dict[str, Any], allocation: UUID, binding: dict[str, Any]) -> bool:
    """Tell whether accepted terms name exactly this unit and its original request."""
    return terms["requestUnitRef"]["allocationId"] == str(allocation) and all(
        terms.get(key) == binding.get(key)
        for key in (
            "requestId",
            "operationId",
            "rootGoalRef",
            "parentTaskRef",
            "capabilityRef",
            "acceptBy",
            "completeBy",
            "inputDueBy",
        )
    )


class AllocationStore:
    """Serialize shared counters, identity bindings, claims and conservative reservations."""

    def __init__(
        self,
        goals: GoalStore,
        authority: LiveAuthority | None,
        *,
        parents: Mapping[UUID, WorkClient] | None = None,
    ) -> None:
        """Use installed membership transport; no body can select an authority endpoint."""
        self.goals, self.authority = goals, authority
        self.store = goals.store
        self.parents = dict(parents or {})
        if len(self.parents) > 64 or any(
            client.provider != agent or client.requester != goals.agent
            for agent, client in self.parents.items()
        ):
            raise ValueError("invalid_parent_authorities")

    def _parent(self, binding: dict[str, Any]) -> ParentAuthority | None:
        """Query the configured parent provider online, outside all mutation locks."""
        if binding["scope"] == "goal_plan":
            return None
        ref = binding["parentTaskRef"]
        if ref["agentId"] != binding["requesterAgentId"]:
            raise ServiceFault("parent_task_authority_unavailable", 403)
        client = self.parents.get(UUID(ref["agentId"]))
        if client is None:
            raise ServiceFault("parent_task_authority_unavailable", 403)
        started = time.monotonic()
        deadline = started + 5
        state = client.delegation_authority(UUID(ref["taskId"]), deadline=deadline)
        ancestors = []
        current = state
        visited = {rfc8785.dumps(ref)}
        while (previous := current["task"]["acceptedTerms"].get("parentTaskRef")) is not None:
            key = rfc8785.dumps(previous)
            if key in visited or len(visited) >= 64:
                raise ServiceFault("delegation_cycle", 403)
            visited.add(key)
            parent_client = self.parents.get(UUID(previous["agentId"]))
            if parent_client is None:
                raise ServiceFault("parent_task_authority_unavailable", 403)
            if time.monotonic() >= deadline:
                raise ServiceFault("parent_task_authority_unavailable", 403)
            current = parent_client.delegation_authority(
                UUID(previous["taskId"]), deadline=deadline
            )
            if (
                current["task"]["acceptedTerms"]["rootGoalRef"] != binding["rootGoalRef"]
                or current["task"]["lifecycle"] != "open"
                or current["task"]["cancellation"]["state"] != "none"
            ):
                raise ServiceFault("parent_task_authority_unavailable", 403)
            ancestors.append(current)
        state["ancestors"] = ancestors
        return state, started

    def _peer(
        self, connection: Connection, identity: AuthenticatedIdentity, scope: str, agent: str
    ) -> None:
        require_peer(self.store, connection, identity, scope, agent=agent)

    def outstanding(self, identity: AuthenticatedIdentity, goal: UUID) -> int:
        """Inspect held root capacity at the installed owner compatibility boundary.

        This is bookkeeping, never a free-slot or dispatch permit. Mutations still
        serialise admission independently; unknown peers remain counted.
        """
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            self.goals.load(connection, goal)
            from mycelial.services.recovery_allocation_observation import (
                require_goal_observation_publication,
            )

            require_goal_observation_publication(self.store, connection, goal)
            return int(
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.request_allocations WHERE goal_id=:goal "
                        "AND reservation_held"
                    ),
                    {"goal": goal},
                ).scalar_one()
            )

    def _members(self, binding: dict[str, Any]) -> tuple[MembershipPermit, ...]:
        if self.authority is None:
            raise ServiceFault("allocation_authority_unavailable")
        local = self.goals.agent
        # One fresh query for all participants. The permit holds only if each is approved.
        requester, recipient = UUID(binding["requesterAgentId"]), UUID(binding["recipientAgentId"])
        return (self.authority.verify(requester, recipient, local),)

    def _current(self, connection: Connection, permits: tuple[MembershipPermit, ...]) -> None:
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
        self,
        connection: Connection,
        row: dict[str, Any],
        binding: dict[str, Any],
        *,
        new: bool,
        parent_state: ParentAuthority | None = None,
    ) -> tuple[dict[str, Any], int]:
        from mycelial.services.recovery_allocation_observation import (
            require_goal_observation_publication,
        )

        require_goal_observation_publication(self.store, connection, row["goal_id"])
        self.goals.accounting.require(connection, "goals", row["goal_id"])
        record = row["record"]
        depth = 1
        inherited = [row["inherited_limits"]]
        self.goals.policy.require_definition(
            connection, "goal_type", record["goalTypeRef"], pinned=True
        )
        if binding["scope"] == "goal_plan":
            if new:
                self.goals.require_standing_work(connection, row)
            if binding["requesterAgentId"] != self.store.settings.instance_id:
                raise ServiceFault("forbidden", 403)
            if record["lifecycle"] not in {"active", "blocked"}:
                raise ServiceFault("goal_stopped", 403)
            if (
                new
                and connection.execute(
                    text(
                        "SELECT 1 FROM control.goal_work w "
                        "JOIN control.work_attempts a USING(action_id) "
                        "WHERE a.goal_id=:goal AND a.request_id=:request AND "
                        "(w.record->>'withdrawalState'<>'none' "
                        "OR w.record->>'cancelRequested'='true')"
                    ),
                    {"goal": row["goal_id"], "request": UUID(binding["requestId"])},
                ).scalar_one_or_none()
            ):
                raise ServiceFault("goal_request_closed", 403)
        else:
            if record["lifecycle"] in {"failed", "cancelled", "expired"}:
                raise ServiceFault("goal_stopped", 403)
            parent, state = self._bound_parent(connection, row, binding, parent_state)
            view = state["task"]
            terms = view["acceptedTerms"]
            parent_record = parent["record"]
            if self.store.settings.recovery_journal_profile is not None:
                from mycelial.services.recovery_accounting import require_allocation_publication

                require_allocation_publication(self.store, connection, parent["allocation_id"])
                if not parent["reservation_held"] or not parent["continuation_open"]:
                    raise ServiceFault("parent_task_authority_unavailable", 403)
            inherited.extend(
                [
                    {key: value for key, value in profile.items() if type(value) is int}
                    for profile in (parent_record.get("inheritedLimits", {}), state["limits"])
                ]
            )
            inherited.extend(
                {key: value for key, value in ancestor["limits"].items() if type(value) is int}
                for ancestor in state["ancestors"]
            )
            providers: list[UUID] = []
            ancestor = parent_record
            visited: set[str] = set()
            while True:
                if ancestor["allocationId"] in visited or len(visited) >= 64:
                    raise ServiceFault("delegation_cycle", 403)
                visited.add(ancestor["allocationId"])
                providers.append(UUID(ancestor["binding"]["recipientAgentId"]))
                ref = ancestor["binding"].get("parentTaskRef")
                if ref is None:
                    break
                previous = connection.execute(
                    text(
                        "SELECT allocation_id FROM control.request_allocations WHERE goal_id=:goal "
                        "AND record->'acceptanceObservation'->'taskRef'=CAST(:ref AS jsonb)"
                    ),
                    {"goal": row["goal_id"], "ref": rfc8785.dumps(ref).decode()},
                ).scalar_one_or_none()
                if previous is None:
                    raise ServiceFault("parent_task_authority_unavailable", 403)
                previous_row = self._load(connection, previous)
                ancestor = previous_row["record"]
                if self.store.settings.recovery_journal_profile is not None:
                    require_allocation_publication(self.store, connection, previous)
                    if (
                        not previous_row["reservation_held"]
                        or not previous_row["continuation_open"]
                    ):
                        raise ServiceFault("parent_task_authority_unavailable", 403)
                    inherited.append(
                        {
                            key: value
                            for key, value in ancestor.get("inheritedLimits", {}).items()
                            if type(value) is int
                        }
                    )
            limits = self.goals.policy.limits(connection, inherited)
            depth = len(providers) + 1
            DelegationBounds(
                tuple(providers),
                datetime.fromisoformat(terms["completeBy"]),
                limits["delegationDepth"],
            ).check(
                UUID(binding["recipientAgentId"]), datetime.fromisoformat(binding["completeBy"])
            )
            prior = parent_record["acceptanceObservation"]
            if prior["state"] == "unknown":
                if self.store.settings.recovery_journal_profile is not None:
                    raise ServiceFault("journal_capture_pending")
                parent_record.update(
                    acceptanceObservation={
                        "state": "accepted",
                        "reportedByAgentId": binding["requesterAgentId"],
                        "observedAt": state["acceptedAt"],
                        "taskRef": view["taskRef"],
                    },
                    revision=parent_record["revision"] + 1,
                )
                self._save(connection, parent)
            elif prior["state"] != "accepted" or prior["taskRef"] != view["taskRef"]:
                raise ServiceFault("parent_task_authority_unavailable", 403)
        now = datetime.now(UTC)
        if now >= datetime.fromisoformat(binding["acceptBy"]):
            raise ServiceFault("acceptance_elapsed", 409)
        if "deadline" in record and datetime.fromisoformat(
            binding["completeBy"]
        ) > datetime.fromisoformat(record["deadline"]):
            raise ServiceFault("forbidden", 403)
        limits = self.goals.policy.limits(connection, inherited)
        if new:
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
        return limits, depth

    def _bound_parent(
        self,
        connection: Connection,
        row: dict[str, Any],
        binding: dict[str, Any],
        parent_state: ParentAuthority | None,
        *,
        publish_observation: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Join the live provider's exact accepted task to the original charged allocation."""
        if parent_state is None or time.monotonic() - parent_state[1] >= 5:
            raise ServiceFault("parent_task_authority_unavailable", 403)
        state, _ = parent_state
        view = state["task"]
        terms = view["acceptedTerms"]
        if (
            view["taskRef"] != binding["parentTaskRef"]
            or terms["rootGoalRef"] != binding["rootGoalRef"]
            or view["lifecycle"] != "open"
            or view["cancellation"]["state"] != "none"
        ):
            raise ServiceFault("parent_task_authority_unavailable", 403)
        parent = self._load(
            connection,
            UUID(terms["requestUnitRef"]["allocationId"]),
            historical_observation=publish_observation,
        )
        parent_record = parent["record"]
        parent_binding = parent_record["binding"]
        observed = datetime.fromisoformat(state["acceptedAt"])
        if (
            parent["goal_id"] != row["goal_id"]
            or parent_record["state"] != "claimed"
            or parent_binding["recipientAgentId"] != binding["requesterAgentId"]
            or view["requesterAgentId"] != parent_binding["requesterAgentId"]
            or terms["requestUnitRef"]["authorityAgentId"] != self.store.settings.instance_id
            or terms["requestUnitRef"]["goalId"] != str(row["goal_id"])
            or not datetime.fromisoformat(parent_record["issuedAt"])
            <= observed
            < min(datetime.fromisoformat(parent_record["expiresAt"]), datetime.now(UTC))
            or any(
                terms.get(key) != parent_binding.get(key)
                for key in (
                    "requestId",
                    "operationId",
                    "rootGoalRef",
                    "parentTaskRef",
                    "capabilityRef",
                    "acceptBy",
                    "completeBy",
                    "inputDueBy",
                )
            )
            or (
                "claimClosedAt" in parent_record
                and observed >= datetime.fromisoformat(parent_record["claimClosedAt"])
            )
        ):
            raise ServiceFault("parent_task_authority_unavailable", 403)
        return parent, state

    def _load(
        self, connection: Connection, identifier: UUID, *, historical_observation: bool = False
    ) -> dict[str, Any]:
        if not historical_observation:
            from mycelial.services.recovery_allocation_observation import (
                require_observation_publication,
            )

            require_observation_publication(self.store, connection, identifier)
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
        from mycelial.services.recovery_accounting import (
            AllocationCapture,
            require_accounting_profile,
        )

        if self.store.settings.recovery_journal_profile is not None:
            return AllocationCapture(self).allocate(identity, binding)
        with self.store.pools.ordinary.begin() as connection:
            self._peer(connection, identity, "peer:budget:allocate", binding["requesterAgentId"])
            require_accounting_profile(self.store, connection)
        permits = self._members(binding)
        parent_state = self._parent(binding)
        goal = UUID(binding["rootGoalRef"]["goalId"])
        error: ServiceFault | None = None
        exhaustion: UUID | None = None
        result: dict[str, Any] = {}
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self._current(connection, permits)
                require_accounting_profile(self.store, connection)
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
                limits, depth = self._scope(
                    connection, row, binding, new=True, parent_state=parent_state
                )
                budget = row["record"]["workBudget"]
                ceiling = budget["requestLimit"]
                # Explicit renewal grows only the original standing root ceiling.
                # Accepted descendants retain their own tighter inherited bound.
                if row["record"]["kind"] != "standing" or binding["scope"] != "goal_plan":
                    ceiling = min(ceiling, limits["goalRequestUnits"])
                if budget["requestsUsed"] >= ceiling:
                    exhaustion = self.goals.block_exhausted_request_allowance(connection, row)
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
                        "inheritedLimits": limits,
                        "depth": depth,
                    }
                    validate_record("AllocationRecord", result)
                    operation = uuid5(
                        goal, f"allocation:{binding['requesterAgentId']}:{binding['requestId']}"
                    )
                    bind_quota_owner(connection, operation, digest)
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
                if exhaustion is not None:
                    self.goals.accounting.publish(exhaustion)
                raise error
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def claim(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Claim at the original authority without fabricating provider acceptance."""
        from mycelial.services.recovery_accounting import (
            require_accounting_profile,
            require_allocation_publication,
        )

        body = decode_body(content)
        validate_record("AllocationClaim", body)
        binding = body["binding"]
        self._binding(binding)
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_allocation_claim import AllocationClaimCapture

            return AllocationClaimCapture(self).claim(identity, UUID(body["allocationId"]), binding)
        with self.store.pools.ordinary.begin() as connection:
            self._peer(connection, identity, "peer:budget:claim", binding["recipientAgentId"])
            require_accounting_profile(self.store, connection)
            require_allocation_publication(self.store, connection, UUID(body["allocationId"]))
            existing = self._load(connection, UUID(body["allocationId"]))
            if existing["record"]["binding"] != binding:
                raise ServiceFault("conflict", 409)
        permits = self._members(binding)
        parent_state = self._parent(binding)
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._peer(connection, identity, "peer:budget:claim", binding["recipientAgentId"])
                self._current(connection, permits)
                require_accounting_profile(self.store, connection)
                require_allocation_publication(self.store, connection, UUID(body["allocationId"]))
                row = self._load(connection, UUID(body["allocationId"]))
                record = row["record"]
                if record["binding"] != binding:
                    raise ServiceFault("conflict", 409)
                goal = self.goals.load(connection, row["goal_id"])
                self.goals.advance(connection, goal)
                limits, depth = self._scope(
                    connection, goal, binding, new=False, parent_state=parent_state
                )
                if record.get("depth", depth) != depth:
                    raise ServiceFault("allocation_unavailable")
                inherited = [
                    {key: value for key, value in profile.items() if type(value) is int}
                    for profile in (limits, record.get("inheritedLimits", {}))
                ]
                limits = self.goals.policy.limits(connection, inherited)
                if "claimClosedAt" in record or record["acceptanceObservation"]["state"] in {
                    "declined",
                    "withdrawn",
                    "expired",
                }:
                    raise ServiceFault("conflict", 409)
                if record["state"] == "issued":
                    if binding["scope"] == "goal_plan":
                        self.goals.require_standing_work(connection, goal)
                    record.update(
                        state="claimed",
                        claimedByAgentId=binding["recipientAgentId"],
                        claimedAt=timestamp(datetime.now(UTC)),
                        revision=record["revision"] + 1,
                        inheritedLimits=limits,
                    )
                    self._save(connection, row)
                elif record.get("inheritedLimits") != limits:
                    record.update(inheritedLimits=limits, revision=record["revision"] + 1)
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
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_allocation_observation import (
                AllocationObservationCapture,
            )

            return AllocationObservationCapture(self).observe(identity, allocation, observation)
        try:
            with self.store.pools.control.begin() as connection:
                self.goals.lock(connection)
                row = self._load(connection, allocation)
                record = row["record"]
                provider = record["binding"]["recipientAgentId"]
                self._peer(connection, identity, "peer:budget:claim", provider)
                from mycelial.services.recovery_accounting import require_accounting_profile

                require_accounting_profile(self.store, connection)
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

    def reconcile(self, identity: AuthenticatedIdentity, allocation: UUID) -> dict[str, Any]:
        """Query the configured provider; an unavailable peer never releases its reservation."""
        with self.store.pools.ordinary.begin() as connection:
            actor = require_peer(self.store, connection, identity, "peer:budget:allocate")
            from mycelial.services.recovery_accounting import (
                require_accounting_profile,
                require_issued_allocation_publication,
            )
            from mycelial.services.recovery_allocation_claim import (
                require_allocation_claim_publication,
            )

            require_accounting_profile(self.store, connection)
            row = self._load(connection, allocation, historical_observation=True)
            binding = row["record"]["binding"]
            if str(actor) not in {binding["requesterAgentId"], binding["recipientAgentId"]}:
                raise ServiceFault("not_found", 404)
            require_issued_allocation_publication(self.store, connection, allocation)
            require_allocation_claim_publication(self.store, connection, allocation)
            self.store.accounting.require(connection, "request_allocations", allocation)
        permits = self._members(binding)
        client = self.parents.get(UUID(binding["recipientAgentId"]))
        if client is None:
            raise ServiceFault("allocation_authority_unavailable")
        decision = client.request(
            UUID(binding["requestId"]), requester=UUID(binding["requesterAgentId"])
        )
        view = None
        if decision["decision"] == "accepted":
            view = client.task(UUID(decision["taskRef"]["taskId"]))
            terms = view["acceptedTerms"]
            if terms != decision["acceptedTerms"] or not accepted_binding(
                terms, allocation, binding
            ):
                raise ServiceFault("invalid_service_response")
        if view is not None and binding["recipientAgentId"] == self.store.settings.instance_id:
            # S3: a stopped/settled view never releases the hold before its
            # settlement is published. A remote provider enforces the same
            # barrier before its task read returns the view.
            with self.store.pools.control.begin() as connection:
                self.store.child.require(connection, "work_tasks", UUID(view["taskRef"]["taskId"]))
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_allocation_observation import (
                AllocationObservationCapture,
                _observation,
                require_observation_publication,
            )

            if decision["decision"] == "pending":
                with self.store.pools.control.begin() as connection:
                    require_peer(
                        self.store, connection, identity, "peer:budget:allocate", agent=str(actor)
                    )
                    self._current(connection, permits)
                    require_observation_publication(self.store, connection, allocation)
                    return dict(self._load(connection, allocation)["record"])
            observation = {
                "state": decision["decision"],
                "reportedByAgentId": binding["recipientAgentId"],
                "observedAt": decision["decidedAt"],
            }
            if view is not None:
                observation["taskRef"] = view["taskRef"]
            validate_record("AcceptanceObservation", observation)
            capture = AllocationObservationCapture(self, reconciliation=permits)
            if view is None or (
                view["lifecycle"] == "open" and view["cancellation"]["state"] == "none"
            ):
                return capture.observe(identity, allocation, observation)

            # An already stopped or stopping task never opens continuation.
            # Its original acceptance stays distinct from settled work evidence.
            from mycelial.services.recovery_allocation_task import AllocationTaskCapture

            with self.store.pools.control.begin() as connection:
                require_peer(
                    self.store, connection, identity, "peer:budget:allocate", agent=str(actor)
                )
                self._current(connection, permits)
                captured = _observation(connection, allocation)
            if captured is None or captured.terminal is None:
                capture.observe(identity, allocation, observation, continuation_open=False)
            return AllocationTaskCapture(self, permits).reconcile(identity, allocation, view)
        with self.store.pools.ordinary.begin() as connection:
            require_peer(self.store, connection, identity, "peer:budget:allocate", agent=str(actor))
            self._current(connection, permits)
            row = self._load(connection, allocation)
            record = row["record"]
            state = decision["decision"]
            if state == "pending":
                return dict(record)
            observation = {
                "state": state,
                "reportedByAgentId": binding["recipientAgentId"],
                "observedAt": decision["decidedAt"],
            }
            if view is not None:
                observation["taskRef"] = view["taskRef"]
            prior = record["acceptanceObservation"]
            if prior["state"] != "unknown" and prior != observation:
                raise ServiceFault("conflict", 409)
            if view is not None and record["state"] != "claimed":
                raise ServiceFault("conflict", 409)
            record.update(acceptanceObservation=observation, revision=record["revision"] + 1)
            if view is None or task_settled(view):
                row["reservation_held"] = False
            self._save(connection, row)
            connection.execute(
                text(
                    "UPDATE control.request_allocations SET continuation_open=:open "
                    "WHERE allocation_id=:id"
                ),
                {
                    "id": allocation,
                    "open": view is not None
                    and view["lifecycle"] == "open"
                    and view["cancellation"]["state"] == "none",
                },
            )
            return dict(record)
