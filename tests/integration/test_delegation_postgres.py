"""Qualify online accepted-parent delegation and conservative shared reservations."""

from __future__ import annotations

import dataclasses
import os
import platform
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from mycelial.services.allocation_client import AllocationClient
from mycelial.services.settings import ServiceFault
from tests.integration.test_goals_postgres import AllocationCase
from tests.integration.test_scheduling_postgres import task
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_workers_postgres import allocation_case as _allocation_case
from tests.integration.test_workers_postgres import authority_environment as _authority_environment
from tests.integration.test_workers_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_workers_postgres import work_environment as _work_environment

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A09", "A29", "A48", "A54", "A56", "A57", "A73"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DELEGATION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real delegation qualification",
    ),
]


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "outstanding": 8}], indirect=True
)
def test_online_parent_inherits_bounds_and_descendants_race_for_last_unit(
    work_environment: WorkEnvironment,
) -> None:
    from mycelial.services.worker_client import WorkerClient

    e = work_environment
    base, goals, owner, _, _, goal = e.disclosure.case
    parent_id = task(e)
    parent = e.client.task(parent_id)
    terms = parent["acceptedTerms"]
    import rfc8785

    goal_id = UUID(goal["goalRef"]["goalId"])
    current_goal = goals.read(owner, goal_id)
    goals.change(
        owner,
        goal_id,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(goal_id),
                "expectedRevision": current_goal["revision"],
                "command": "suspend",
            }
        ),
    )
    child = {
        "networkId": e.settings.network_id,
        "rootGoalRef": terms["rootGoalRef"],
        "operationId": str(uuid4()),
        "requestId": str(uuid4()),
        "requesterAgentId": e.settings.instance_id,
        "recipientAgentId": base.agent_settings.instance_id,
        "scope": "accepted_task",
        "parentTaskRef": parent["taskRef"],
        "capabilityRef": {
            **terms["capabilityRef"],
            "providerAgentId": base.agent_settings.instance_id,
        },
        "acceptBy": (datetime.now(UTC) + timedelta(seconds=45)).isoformat().replace("+00:00", "Z"),
        "completeBy": terms["completeBy"],
        "intentSha256": "a" * 64,
    }
    client = AllocationClient(
        base.agent_settings.public_origin,
        UUID(base.agent_settings.instance_id),
        e.provider,
        tls=base.fixture.tls,
    )
    owner_client = WorkerClient(
        e.settings.control_origin,
        UUID(e.settings.instance_id),
        e.policies.session,
        tls=base.fixture.tls,
    )
    try:
        unit = client.allocate(child)
        assert unit["inheritedLimits"]["delegationDepth"] == 3
        assert unit["depth"] == 2
        assert client.allocate(child) == unit
        goal_id = UUID(goal["goalRef"]["goalId"])
        assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 2
        with pytest.raises(ServiceFault):
            client.allocate(
                {
                    **child,
                    "requestId": str(uuid4()),
                    "recipientAgentId": e.settings.instance_id,
                    "capabilityRef": terms["capabilityRef"],
                }
            )
        with pytest.raises(ServiceFault):
            client.allocate(
                {
                    **child,
                    "requestId": str(uuid4()),
                    "completeBy": (
                        datetime.fromisoformat(terms["completeBy"]) + timedelta(seconds=1)
                    )
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
            )
        for _ in range(2):
            client.allocate({**child, "requestId": str(uuid4())})

        def allocate_last(_: int) -> str:
            try:
                client.allocate({**child, "requestId": str(uuid4())})
                return "issued"
            except ServiceFault as error:
                return error.code

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(allocate_last, range(2)))
        assert sorted(outcomes) == ["conflict", "issued"]
        assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 5
        assert goals.read(owner, goal_id)["lifecycle"] == "suspended"
        owner_client.cancel(parent_id, owner_client.task(parent_id)["revision"], command_id=uuid4())
        with pytest.raises(ServiceFault):
            client.allocate({**child, "requestId": str(uuid4())})
    finally:
        client.close()
        owner_client.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 120, "candidates": 3, "outstanding": 8}], indirect=True
)
@pytest.mark.parametrize("stop_trigger", ["owner", "security", "expiry", "retry"])
def test_delegated_disclosure_restart_and_stop_propagation_keep_unknown_children_reserved(
    work_environment: WorkEnvironment,
    stop_trigger: str,
) -> None:
    import json
    import time
    from typing import Any

    import rfc8785
    from sqlalchemy import text

    from mycelial.capabilities import CapabilityDefinition
    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.policy import definition_reference
    from mycelial.services.allocations import AllocationStore
    from mycelial.services.authority import AuthorityStore, LiveAuthority
    from mycelial.services.database import DatabasePools
    from mycelial.services.disclosure_client import DisclosureClient
    from mycelial.services.disclosure_offers import DisclosureInbox
    from mycelial.services.origins import OriginStore
    from mycelial.services.pagination import DirectoryFilters
    from mycelial.services.peer_configuration import PeerAuthorityClients
    from mycelial.services.requester import WorkPeer, WorkRequester, WorkSearchScope
    from mycelial.services.store import ControlStore
    from mycelial.services.work import WorkStore
    from mycelial.services.work_client import WorkClient
    from mycelial.services.work_contracts import WorkContracts
    from mycelial.services.worker_client import WorkerClient
    from tests.integration.test_scheduling_postgres import owner
    from tools.identity_fixture import write_private
    from tools.service_fixture import start_service

    e = work_environment
    base, goals, root_owner, _, _, goal = e.disclosure.case
    fixture = base.fixture
    try:
        from tests.integration.test_work_postgres import (
            decided,
            input_with_disclosure,
            request_with_disclosure,
        )

        expiring = stop_trigger == "expiry"
        request, permission = request_with_disclosure(
            e,
            accept_seconds=60 if expiring else 120,
            input_seconds=90 if expiring else 150,
            complete_seconds=90 if expiring else 240,
        )
        e.client.deliver(request, disclosure_receipt=permission)
        parent_id = UUID(decided(e, UUID(request["payload"]["requestId"]))["taskRef"]["taskId"])
        # Content derived from a task inherits the clock of its received input, so
        # the expiring parent also receives input and then passes its deadline.
        delivery, permission = input_with_disclosure(e, e.client.task(parent_id))
        e.client.deliver(delivery, disclosure_receipt=permission)
    except ServiceFault as error:
        from pathlib import Path

        status = {}
        for label, container in (("root", base.service_container), ("provider", e.container)):
            state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", container))
            status[label] = {key: state[key] for key in ("Running", "OOMKilled", "ExitCode")}
        Path("build/19-parent-setup-diagnostic.json").write_text(
            json.dumps({"error": error.code, "state": status})
        )
        raise
    parent = e.client.task(parent_id)
    body: dict[str, Any] = dict(e.contract.publication()["body"])
    body["providerAgentId"] = base.agent_settings.instance_id
    contract = CapabilityDefinition.from_body(rfc8785.dumps(body))
    manifest = fixture.directory / ("delegation-contract-" + uuid4().hex + ".json")
    write_private(
        manifest,
        json.dumps(
            {
                "version": 1,
                "capabilities": [
                    {
                        "publication": contract.publication(),
                        "availability": "available",
                        "suspended": False,
                    }
                ],
            }
        ),
    )
    root_settings = e.root_settings.model_copy(update={"work_contract_profile": str(manifest)})
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture, root_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    # The child provider preserves this case's exact version and registers its
    # own canonical content before the network requests a permitted copy.
    local_body: dict[str, Any] = dict(contract.publication()["body"])
    e.disclosure.policies.register("capability", local_body, command_id=uuid4())
    base.agent.publish_capability(contract, command_id=uuid4())
    advertised = base.agent.directory(
        filters=DirectoryFilters(agent_id=UUID(root_settings.instance_id))
    )["entries"][0]
    base.agent.publish_endpoint(
        UUID(root_settings.instance_id),
        root_settings.public_origin,
        [contract.publication()["contractRef"]],
        advertised["revision"],
        reported_at=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        command_id=uuid4(),
    )

    def policy(
        policies: Any, engine: Any, operations: list[str], *, restrict_share: bool = False
    ) -> None:
        with engine.begin() as connection:
            current = connection.execute(
                text(
                    "SELECT a.record FROM control.activation_slots s "
                    "JOIN control.definition_activations a USING(activation_id) "
                    "WHERE s.slot='policy'"
                )
            ).scalar_one()
        body = policies.read(current["definitionRef"])["body"]
        body.update(name="delegation-" + uuid4().hex)
        body["rules"] = [
            {
                "ruleId": "permit",
                "operations": operations,
                "when": {
                    "fact": "/contract/name",
                    "op": "eq",
                    "valueType": "string",
                    "value": "echo",
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            },
            {
                "ruleId": "share",
                "operations": ["share.input"],
                "when": {
                    "fact": "/recipient/agentId" if restrict_share else "/data/classification",
                    "op": "eq",
                    "valueType": "string",
                    "value": e.settings.instance_id if restrict_share else "internal",
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            },
        ]
        policies.register("policy", body, command_id=uuid4())
        policies.change(
            "policy", definition_reference(body), current["revision"], command_id=uuid4()
        )

    policy(e.policies, e.operator, ["work.accept", "work.request"])
    policy(e.disclosure.policies, base.operator, ["work.accept"], restrict_share=True)
    local_owner = owner(e)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": local_owner.principal_id},
        )
    pools = DatabasePools(e.settings.database, "agent")
    store = ControlStore(pools, e.settings)
    peers = PeerAuthorityClients(store)
    authority = LiveAuthority(
        AuthorityStore(store),
        e.network,
        issuer=fixture.issuer,
        principal=UUID(fixture.second_principal_id),
    )

    def unavailable_fence(connection: Any, generation: int | None) -> int:
        raise ServiceFault("execution_boundary_unavailable", 403)

    work = WorkStore(
        store,
        WorkContracts(e.settings.instance_id, e.settings.work_contract_profile),
        DisclosureInbox(store, peers.clients, authority, outgoing_guard=peers.assert_current),
        peers,
        authority,
        fence=unavailable_fence,
    )
    origins = OriginStore(store)
    content_bytes = rfc8785.dumps(
        {
            "decisionMetadata": {"format": "json", "size": 10},
            "inputDelivery": {"mode": "deferred", "inputRequired": True},
            "constraints": {},
        }
    )
    forged = origins.register_original(
        local_owner,
        uuid4(),
        content_bytes,
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    content = origins.register_task_derivation(
        local_owner,
        parent_id,
        uuid4(),
        content_bytes,
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    peer_identity = AuthenticatedIdentity(
        UUID(fixture.second_principal_id), UUID(e.settings.instance_id), "harness", "fresh"
    )
    now = datetime.now(UTC)
    scope = WorkSearchScope(
        uuid4(),
        peer_identity,
        UUID(goal["goalRef"]["goalId"]),
        uuid4(),
        frozenset({content.artifact_id, forged.artifact_id}),
        now,
        min(
            now + timedelta(seconds=60),
            datetime.fromisoformat(parent["acceptedTerms"]["completeBy"]),
        ),
        min(
            now + timedelta(seconds=90),
            datetime.fromisoformat(parent["acceptedTerms"]["completeBy"]),
        ),
        datetime.fromisoformat(parent["acceptedTerms"]["completeBy"]),
        parent_task_id=parent_id,
    )
    opaque = object()

    def context(connection: Any, session: object) -> WorkSearchScope:
        if session is not opaque:
            raise ServiceFault("context_unavailable", 403)
        return scope

    class LostReply(WorkClient):
        lost = False
        attempted = False
        error_code = "none"

        def deliver(
            self, message: dict[str, Any], *, disclosure_receipt: UUID | None = None
        ) -> dict[str, Any]:
            self.attempted = True
            try:
                receipt = super().deliver(message, disclosure_receipt=disclosure_receipt)
            except ServiceFault as error:
                self.error_code = error.code
                raise
            if not self.lost and message["kind"] == "work.request":
                self.lost = True
                raise ServiceFault("injected_response_loss")
            return receipt

    outgoing = LostReply(
        root_settings.public_origin,
        UUID(root_settings.instance_id),
        UUID(e.settings.instance_id),
        e.provider,
        tls=fixture.tls,
    )
    root_disclosure = DisclosureClient(
        root_settings.public_origin, UUID(root_settings.instance_id), e.provider, tls=fixture.tls
    )
    local_disclosure = DisclosureClient(
        e.settings.public_origin, UUID(e.settings.instance_id), e.provider, tls=fixture.tls
    )
    units = AllocationClient(
        root_settings.public_origin, UUID(root_settings.instance_id), e.provider, tls=fixture.tls
    )
    owner_client = WorkerClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.policies.session, tls=fixture.tls
    )

    def restore() -> WorkRequester:
        return WorkRequester(
            store,
            network=e.network,
            peers={UUID(root_settings.instance_id): WorkPeer(outgoing, root_disclosure)},
            units={UUID(root_settings.instance_id): units},
            originals={
                UUID(root_settings.instance_id): root_disclosure,
                UUID(e.settings.instance_id): local_disclosure,
            },
            authority=authority,
            context_authority=context,
            compatibility_only=True,
            parent_work=work,
        )

    try:
        with pytest.raises(ServiceFault, match="delegation_origins_missing"):
            restore().start(opaque, forged.artifact_id, "echo")
        with pytest.raises(ServiceFault):
            restore().start(opaque, content.artifact_id, "echo")
        goal_id = UUID(goal["goalRef"]["goalId"])
        assert goals.read(root_owner, goal_id)["workBudget"]["requestsUsed"] == 1
        policy(e.disclosure.policies, base.operator, ["work.accept"])
        # A replay keeps its request identity, so the retained denial stays final
        # after the policy changes. Only a new operation asks the owner again.
        with pytest.raises(ServiceFault, match="disclosure_unavailable"):
            restore().start(opaque, content.artifact_id, "echo")
        assert goals.read(root_owner, goal_id)["workBudget"]["requestsUsed"] == 1
        scope = dataclasses.replace(scope, scope_id=uuid4(), operation_id=uuid4())
        restore().start(opaque, content.artifact_id, "echo")
        # The broker absorbs transport failures as uncertainty. This assertion
        # proves the addressed service received the request before its reply was lost.
        assert outgoing.lost, (outgoing.attempted, outgoing.error_code)
        until = time.monotonic() + 35
        while True:
            result = restore().advance(opaque)
            if result["state"] == "accepted" or time.monotonic() >= until:
                break
            time.sleep(0.2)
        assert result["state"] == "accepted", result
        units_used = 2
        if stop_trigger == "retry":
            first = outgoing.task(UUID(result["taskRef"]["taskId"]))
            while datetime.now(UTC) <= scope.accept_by:
                time.sleep(0.2)
            restore().retry(
                opaque,
                UUID(first["acceptedTerms"]["requestId"]),
                provider=UUID(root_settings.instance_id),
            )
            until = time.monotonic() + 35
            while True:
                result = restore().advance(opaque)
                if result["state"] == "accepted" or time.monotonic() >= until:
                    break
                time.sleep(0.2)
            assert result["state"] == "accepted" and result["requestCount"] == 2, result
            units_used = 3
        assert goals.read(root_owner, goal_id)["workBudget"]["requestsUsed"] == units_used
        # The recorded root reads the parent's current authority and limits.
        parent_view = e.client.delegation_authority(parent_id)
        assert parent_view["task"]["lifecycle"] == "open"
        children = owner_client.children(parent_id, limit=1)
        assert len(children["children"]) == 1
        if stop_trigger == "retry":
            following = owner_client.children(parent_id, limit=1, cursor=children["nextCursor"])
            assert len(following["children"]) == 1
            assert following["children"][0]["requestId"] != children["children"][0]["requestId"]
        with pytest.raises(ServiceFault):
            owner_client.children(parent_id, limit=101)
        assert e.client.task(parent_id)["cancellation"]["childrenStopState"] == "unconfirmed"
        fixture.docker("stop", "--time", "1", base.service_container)
        held_while_offline = AllocationStore(goals, base.gate).outstanding(root_owner, goal_id)
        # An earlier retry attempt may already be authoritatively finished. The
        # parent and newly accepted child must still be held across this outage.
        assert 2 <= held_while_offline <= units_used

        if stop_trigger in {"owner", "retry"}:
            owner_client.cancel(
                parent_id, owner_client.task(parent_id)["revision"], command_id=uuid4()
            )
        elif stop_trigger == "security":
            policy(e.policies, e.operator, ["work.request"])
        until = time.monotonic() + max(
            8,
            (scope.complete_by - datetime.now(UTC)).total_seconds() + 5
            if stop_trigger == "expiry"
            else 8,
        )
        while time.monotonic() < until:
            observed = owner_client.task(parent_id)
            if observed["cancellation"]["state"] == "unconfirmed":
                break
            time.sleep(0.1)
        assert observed["cancellation"]["state"] == "unconfirmed"
        assert observed["cancellation"]["childrenStopState"] == "unconfirmed"
        assert (
            AllocationStore(goals, base.gate).outstanding(root_owner, goal_id) == held_while_offline
        )
        with pytest.raises(ServiceFault):
            restore().start(opaque, content.artifact_id, "echo")
        # Restart the delegating service while its child is unreachable. No new
        # allocation, execution attempt or stopping fact may be invented.
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        assert owner_client.task(parent_id)["cancellation"]["childrenStopState"] == "unconfirmed"
        base.service_container = start_service(
            fixture, root_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        until = time.monotonic() + 25
        while True:
            observed = owner_client.task(parent_id)
            if observed["cancellation"]["state"] == "confirmed" or time.monotonic() >= until:
                break
            time.sleep(0.2)
        diagnostic = {}
        if observed["cancellation"]["state"] != "confirmed":
            diagnostic["parent"] = observed["cancellation"]
            diagnostic["children"] = owner_client.children(parent_id)
            try:
                child = outgoing.task(UUID(result["taskRef"]["taskId"]))
                diagnostic["child"] = {
                    "lifecycle": child["lifecycle"],
                    "cancellation": child["cancellation"],
                    "execution": child["executionObservation"]["state"],
                }
            except ServiceFault as error:
                diagnostic["childFault"] = error.code
        assert observed["lifecycle"] == ("expired" if stop_trigger == "expiry" else "cancelled"), (
            json.dumps(diagnostic)
        )
        assert observed["cancellation"]["childrenStopState"] == "confirmed"
        assert owner_client.children(parent_id)["children"][0]["state"] == "finished"
        e.units.reconcile(UUID(parent["acceptedTerms"]["requestUnitRef"]["allocationId"]))
        until = time.monotonic() + 5
        while AllocationStore(goals, base.gate).outstanding(root_owner, goal_id) != 0:
            assert time.monotonic() < until, "root_reservations_not_reconciled"
            time.sleep(0.2)
        assert goals.read(root_owner, goal_id)["workBudget"]["requestsUsed"] == units_used
    finally:
        # Restore a deliberately stopped fixture service even when an assertion
        # fails, so outer owner-limit cleanup cannot obscure the original failure.
        fixture.docker("start", base.service_container)
        for resource in (
            owner_client,
            units,
            outgoing,
            root_disclosure,
            local_disclosure,
            work,
            peers,
            pools,
        ):
            resource.close()


def test_spoofed_allocation_relationships_never_query_parent_authorities(
    allocation_case: AllocationCase,
) -> None:
    from typing import Any

    import rfc8785

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.allocations import AllocationStore
    from mycelial.services.work_client import WorkClient
    from tests.integration.test_goals_postgres import request_binding

    e, goals, owner, requester, provider, goal = allocation_case
    assert isinstance(e.agent.session, ServiceTokenClient)

    class Parent(WorkClient):
        def delegation_authority(
            self, task_id: UUID, *, deadline: float | None = None
        ) -> dict[str, Any]:
            raise AssertionError("parent_query_before_relationship_authorization")

    peers = {
        UUID(agent): Parent(
            "https://parent.example.test/", UUID(agent), goals.agent, e.agent.session
        )
        for agent in (e.fixture.agent_id, e.fixture.second_agent_id)
    }
    allocations = AllocationStore(goals, e.gate, parents=peers)
    binding = request_binding(e, goal)
    try:
        spoofed = {
            **binding,
            "scope": "accepted_task",
            "requesterAgentId": e.fixture.second_agent_id,
            "recipientAgentId": e.fixture.agent_id,
            "capabilityRef": {**binding["capabilityRef"], "providerAgentId": e.fixture.agent_id},
            "parentTaskRef": {"agentId": e.fixture.second_agent_id, "taskId": str(uuid4())},
        }
        with pytest.raises(ServiceFault, match="forbidden"):
            allocations.allocate(requester, rfc8785.dumps({"binding": spoofed}))
        with pytest.raises(ServiceFault, match="not_found"):
            allocations.claim(
                provider,
                rfc8785.dumps(
                    {
                        "allocationId": str(uuid4()),
                        "binding": {
                            **binding,
                            "scope": "accepted_task",
                            "parentTaskRef": {
                                "agentId": e.fixture.agent_id,
                                "taskId": str(uuid4()),
                            },
                        },
                    }
                ),
            )
        assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 0
    finally:
        for client in peers.values():
            client.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "outstanding": 8}], indirect=True
)
def test_withdrawal_fences_a_delayed_original_request_across_restart(
    work_environment: WorkEnvironment,
) -> None:
    from mycelial.services.allocations import AllocationStore
    from tests.integration.test_work_postgres import request_with_disclosure
    from tools.service_fixture import start_service

    e = work_environment
    base, goals, owner, _, _, goal = e.disclosure.case
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    request_id = UUID(message["payload"]["requestId"])
    withdrawal = {
        "protocolVersion": "1",
        "kind": "work.withdraw",
        "messageId": str(uuid4()),
        "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "networkId": e.settings.network_id,
        "senderAgentId": base.agent_settings.instance_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": {"requestId": str(request_id)},
    }
    receipt = e.client.deliver(withdrawal)
    assert e.client.deliver(withdrawal) == receipt
    assert e.client.request(request_id)["decision"] == "withdrawn"
    e.client.deliver(message, disclosure_receipt=permission)
    decision = e.client.request(request_id)
    assert decision["decision"] == "withdrawn" and "taskRef" not in decision
    e.units.reconcile(UUID(message["payload"]["requestUnitRef"]["allocationId"]))
    goal_id = UUID(goal["goalRef"]["goalId"])
    assert AllocationStore(goals, base.gate).outstanding(owner, goal_id) == 0
    assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
    base.fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(base.fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    assert e.client.request(request_id)["decision"] == "withdrawn"


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "outstanding": 8}], indirect=True
)
def test_withdrawal_preserves_accepted_work_until_explicit_task_cancellation(
    work_environment: WorkEnvironment,
) -> None:
    import time

    e = work_environment
    base = e.disclosure.case[0]
    task_id = task(e, ready=False)
    original = e.client.task(task_id)
    withdrawal = {
        "protocolVersion": "1",
        "kind": "work.withdraw",
        "messageId": str(uuid4()),
        "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "networkId": e.settings.network_id,
        "senderAgentId": base.agent_settings.instance_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": {"requestId": original["acceptedTerms"]["requestId"]},
    }
    e.client.deliver(withdrawal)
    decision = e.client.request(UUID(original["acceptedTerms"]["requestId"]))
    assert decision["decision"] == "accepted" and decision["taskRef"] == original["taskRef"]
    continued = e.client.task(task_id)
    assert continued["lifecycle"] == "open" and continued["cancellation"]["state"] == "none"
    e.client.deliver(
        {
            **withdrawal,
            "kind": "task.cancel",
            "messageId": str(uuid4()),
            "payload": {"taskRef": original["taskRef"]},
        }
    )
    until = time.monotonic() + 8
    while True:
        stopped = e.client.task(task_id)
        if stopped["lifecycle"] == "cancelled" or time.monotonic() >= until:
            break
        time.sleep(0.2)
    assert stopped["lifecycle"] == "cancelled" and stopped["cancellation"]["state"] == "confirmed"
