"""Qualify durable owner goals and exact request allocations on real PostgreSQL."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from joserfc.jwk import ECKey
from sqlalchemy import Engine, text

from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.goal_client import GoalClient
from mycelial.services.goals import GoalStore
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault
from tests.integration.pages import every_page
from tests.integration.test_live_authority import Environment as AuthorityEnvironment
from tests.integration.test_live_authority import environment as _authority_environment
from tools.goal_fixture import GoalFixture
from tools.human_fixture import AUTOMATION_SUBJECT, HUMAN_SUBJECT
from tools.service_fixture import start_service

type GoalEnvironment = tuple[GoalFixture, GoalClient, PolicyClient, Engine]
type AllocationCase = tuple[
    AuthorityEnvironment,
    GoalStore,
    AuthenticatedIdentity,
    AuthenticatedIdentity,
    AuthenticatedIdentity,
    dict[str, Any],
]

authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A29", "A46", "A47", "A48", "A56", "A67", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_GOAL_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real goal allocation compatibility qualification",
    ),
]


@pytest.fixture(scope="module")
def environment() -> Iterator[GoalEnvironment]:
    fixture = GoalFixture.start()
    assert isinstance(fixture, GoalFixture)
    pools = operator = session = client = policies = None
    try:
        settings, migrator = fixture.provision(
            "goals", owner=uuid4().int, agent=uuid4().int, network=uuid4().int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            for old, new in ((301, HUMAN_SUBJECT), (304, AUTOMATION_SUBJECT)):
                connection.execute(
                    text(
                        "UPDATE control.principals SET principal_id=:new, "
                        "scopes=array_cat(scopes,ARRAY['owner:policy:manage',"
                        "'owner:goal:manage']) WHERE principal_id=:old"
                    ),
                    {"new": UUID(new), "old": UUID(int=old)},
                )
        pools = DatabasePools(settings.database, "agent")
        session = ServiceTokenClient(
            "owner-automation",
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        client = GoalClient(
            settings.control_origin, UUID(settings.instance_id), session, tls=fixture.tls
        )
        policies = PolicyClient(
            settings.control_origin, UUID(settings.instance_id), session, tls=fixture.tls
        )
        start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        yield fixture, client, policies, operator
    finally:
        for resource in (client, policies, session, pools):
            if resource is not None:
                resource.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def submission(policies: PolicyClient, *, units: int = 5) -> dict[str, Any]:
    reference = {"name": "check", "version": "1", "sha256": "a" * 64}
    body: dict[str, Any] = {
        "definitionRef": {"name": "goal-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "kind": "finite",
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [reference],
    }
    body["definitionRef"] = definition_reference(body)
    policies.register("goal_type", body, command_id=uuid4())
    policies.change("goal_type", body["definitionRef"], 0, command_id=uuid4())
    return {
        "commandId": str(uuid4()),
        "goalId": str(uuid4()),
        "goalTypeRef": body["definitionRef"],
        "requestLimit": units,
        "deadline": (datetime.now(UTC) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
    }


def test_owner_submission_is_durable_deduplicated_and_budget_controls_preserve_usage(
    environment: GoalEnvironment,
) -> None:
    _, client, policies, _ = environment
    body = submission(policies)
    record = client.submit(body)
    assert record["workBudget"] == {
        "requestLimit": 5,
        "requestsUsed": 0,
        "revisionLimit": 5,
        "revisionsUsed": 0,
    }
    assert record["lifecycle"] == "active" and record["satisfaction"] == {"state": "unknown"}
    assert client.submit(body) == record
    assert client.read(UUID(body["goalId"])) == record
    assert any(r["goalRef"] == record["goalRef"] for r in client.goals()["items"])
    second = client.submit(submission(policies))
    listed = [row["goalRef"]["goalId"] for row in every_page(client.goals)]
    assert len(listed) == len(set(listed))
    assert {record["goalRef"]["goalId"], second["goalRef"]["goalId"]} <= set(listed)
    suspended = client.change(
        UUID(body["goalId"]), record["revision"], command="suspend", command_id=uuid4()
    )
    increased = client.change(
        UUID(body["goalId"]),
        suspended["revision"],
        command="increase_request_limit",
        command_id=uuid4(),
        new_request_limit=8,
    )
    assert increased["lifecycle"] == "suspended" and increased["deadline"] == body["deadline"]
    assert increased["workBudget"]["requestLimit"] == 8


# This installed harness supplies authenticated identities, while actual network
# membership still comes from the real authority service. No caller can install it.


def prepare_allocation_case(
    e: AuthorityEnvironment, *, acceptance_seconds: int | None = None
) -> AllocationCase:
    """Set up a finite root and its original authenticated claimant."""
    import rfc8785

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.limits import reference_limits
    from mycelial.services.goals import GoalStore
    from mycelial.services.policy import PolicyStore

    units = 5
    store = e.authority.store
    goals = GoalStore(store)
    owner_principal = UUID(str(getattr(e.fixture, "goal_owner_principal_id", UUID(int=301))))
    owner = AuthenticatedIdentity(
        owner_principal, UUID(e.agent_settings.instance_id), "harness", "fresh"
    )
    peer = AuthenticatedIdentity(
        UUID(e.fixture.agent_principal_id), UUID(e.agent_settings.instance_id), "harness", "fresh"
    )
    with e.operator.begin() as connection:
        if owner_principal != UUID(int=301):
            # The public reference harness uses UUIDv4 principals throughout.
            # Provision this identity before creating any goal/activation record;
            # never rewrite already-retained historical attribution.
            connection.execute(
                text("UPDATE control.principals SET principal_id=:id WHERE principal_id=:legacy"),
                {"id": owner_principal, "legacy": UUID(int=301)},
            )
        connection.execute(
            text(
                "UPDATE control.principals SET "
                "scopes=array_cat(scopes,ARRAY['owner:goal:manage','owner:polic"
                "y:manage']) WHERE principal_id=:id"
            ),
            {"id": owner.principal_id},
        )
        connection.execute(
            text(
                "INSERT INTO "
                "control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,agent_id,network_id) VALUES "
                "(:id,:issuer,'goal-peer','goal-peer','agent',ARRAY['peer:budge"
                "t:allocate','peer:budget:claim'],true,:agent,:network) "
                "ON CONFLICT(principal_id) DO NOTHING"
            ),
            {
                "id": peer.principal_id,
                "issuer": e.fixture.issuer,
                "agent": UUID(e.fixture.agent_id),
                "network": UUID(e.agent_settings.network_id),
            },
        )
    policies = PolicyStore(store)
    if acceptance_seconds is not None:
        limits = reference_limits()
        limits.update(
            name="claim-capture-window", version="1", acceptanceSeconds=acceptance_seconds
        )
        policies.register(
            owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "limits", "body": limits})
        )
        policies.change(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "limits",
                    "definitionRef": definition_reference(limits),
                    "expectedRevision": 0,
                    "command": "activate",
                }
            ),
        )
    check = {"name": "check", "version": "1", "sha256": "a" * 64}
    definition: dict[str, Any] = {
        "definitionRef": {"name": "root-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "kind": "finite",
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [check],
    }
    definition["definitionRef"] = definition_reference(definition)
    policies.register(
        owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "goal_type", "body": definition})
    )
    policies.change(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "kind": "goal_type",
                "definitionRef": definition["definitionRef"],
                "expectedRevision": 0,
                "command": "activate",
            }
        ),
    )
    goal = goals.submit(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(uuid4()),
                "goalTypeRef": definition["definitionRef"],
                "requestLimit": units,
            }
        ),
    )
    provider = AuthenticatedIdentity(
        UUID(e.fixture.second_principal_id), UUID(e.agent_settings.instance_id), "harness", "fresh"
    )
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,agent_id,network_id) VALUES (:id,:issuer,:subject,:subject,"
                "'agent',ARRAY['peer:budget:allocate','peer:budget:claim'],true,:agent,:network) "
                "ON CONFLICT(principal_id) DO NOTHING"
            ),
            {
                "id": provider.principal_id,
                "issuer": e.fixture.issuer,
                "subject": str(provider.principal_id),
                "agent": UUID(e.fixture.second_agent_id),
                "network": UUID(e.agent_settings.network_id),
            },
        )
    return e, goals, owner, peer, provider, goal


@pytest.fixture
def allocation_case(authority_environment: AuthorityEnvironment) -> Iterator[AllocationCase]:
    import rfc8785

    e, goals, owner, peer, provider, goal = prepare_allocation_case(authority_environment)
    yield e, goals, owner, peer, provider, goal
    if getattr(e.fixture, "_database_volume_destroyed", False):
        return  # The owning drill verifies actual container and anonymous-volume destruction.
    goal_id = UUID(goal["goalRef"]["goalId"])
    # A fixture that enables capture already cancels through its installed source.
    # Inspect its durable lifecycle before using a host actor without that profile.
    with e.operator.begin() as connection:
        lifecycle = connection.execute(
            text("SELECT record->>'lifecycle' FROM control.goals WHERE goal_id=:goal"),
            {"goal": goal_id},
        ).scalar_one()
    if lifecycle in {"cancelled", "expired", "failed", "achieved"}:
        return
    current = goals.read(owner, goal_id)
    if current["lifecycle"] not in {"cancelled", "expired", "failed", "achieved"}:
        try:
            goals.change(
                owner,
                goal_id,
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "goalId": goal["goalRef"]["goalId"],
                        "expectedRevision": current["revision"],
                        "command": "cancel",
                    }
                ),
            )
        except ServiceFault as error:
            # A test that enrolled this source has already closed its custody. The
            # host actor then cannot cancel, and this database is not used again.
            if error.code != "journal_capture_pending":
                raise


def request_binding(e: AuthorityEnvironment, goal: dict[str, Any]) -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "networkId": e.agent_settings.network_id,
        "rootGoalRef": goal["goalRef"],
        "requesterAgentId": e.fixture.agent_id,
        "recipientAgentId": e.fixture.second_agent_id,
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "scope": "goal_plan",
        "capabilityRef": {
            "providerAgentId": e.fixture.second_agent_id,
            "name": "echo",
            "version": "1",
            "sha256": "b" * 64,
        },
        "intentSha256": "c" * 64,
        "acceptBy": (now + timedelta(seconds=15)).isoformat().replace("+00:00", "Z"),
        "completeBy": (now + timedelta(minutes=2)).isoformat().replace("+00:00", "Z"),
    }


def test_final_request_unit_race_and_retransmission_do_not_refund_or_repurpose(
    allocation_case: AllocationCase,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    # Spend four units through explicit provider declines; these release capacity,
    # while cumulative usage remains charged before the final-unit race.
    allocations = AllocationStore(goals, e.gate)
    for _ in range(4):
        unit = allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
        allocations.observe_acceptance(
            provider,
            UUID(unit["allocationId"]),
            {
                "state": "declined",
                "reportedByAgentId": e.fixture.second_agent_id,
                "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            },
        )
    binding = request_binding(e, goal)
    allocations = AllocationStore(goals, e.gate)
    ready = Barrier(2)

    def attempt(value: dict[str, Any]) -> dict[str, Any] | str:
        ready.wait(timeout=5)
        try:
            return allocations.allocate(peer, rfc8785.dumps({"binding": value}))
        except ServiceFault as error:
            return error.code

    candidates = [binding, {**binding, "requestId": str(uuid4())}]
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(attempt, candidates))
    records = [result for result in results if isinstance(result, dict)]
    assert len(records) == 1, results
    record = records[0]
    assert record["unitsCharged"] == 1 and record["acceptanceObservation"] == {"state": "unknown"}
    assert allocations.allocate(peer, rfc8785.dumps({"binding": record["binding"]})) == record
    with pytest.raises(ServiceFault, match="conflict"):
        allocations.allocate(
            peer, rfc8785.dumps({"binding": {**record["binding"], "intentSha256": "d" * 64}})
        )
    with pytest.raises(ServiceFault, match="request_allowance_exhausted"):
        allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    assert current["workBudget"]["requestsUsed"] == 5
    assert (
        current["lifecycle"] == "blocked" and "request_allowance_exhausted" in current["blockers"]
    )


def test_provider_claim_is_exact_and_separate_from_durable_acceptance(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    binding = request_binding(e, goal)
    issued = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    claim = {"allocationId": issued["allocationId"], "binding": binding}
    with pytest.raises(ServiceFault, match="forbidden"):
        allocations.claim(peer, rfc8785.dumps(claim))
    with pytest.raises(ServiceFault, match="conflict"):
        allocations.claim(
            provider, rfc8785.dumps({**claim, "binding": {**binding, "intentSha256": "d" * 64}})
        )
    claimed = allocations.claim(provider, rfc8785.dumps(claim))
    assert claimed["state"] == "claimed" and claimed["acceptanceObservation"] == {
        "state": "unknown"
    }
    restarted = AllocationStore(goals, e.gate)
    assert restarted.claim(provider, rfc8785.dumps(claim)) == claimed
    assert restarted.allocate(peer, rfc8785.dumps({"binding": binding})) == claimed
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 1


def test_retained_parent_observation_cannot_replace_online_authority(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    binding = request_binding(e, goal)
    issued = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    allocations.claim(
        provider, rfc8785.dumps({"allocationId": issued["allocationId"], "binding": binding})
    )
    task = {"agentId": e.fixture.second_agent_id, "taskId": str(uuid4())}
    accepted_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    suspended = goals.change(
        owner,
        UUID(goal["goalRef"]["goalId"]),
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": goal["goalRef"]["goalId"],
                "expectedRevision": current["revision"],
                "command": "suspend",
            }
        ),
    )
    child = {
        **binding,
        "requesterAgentId": e.fixture.second_agent_id,
        "recipientAgentId": e.fixture.agent_id,
        "requestId": str(uuid4()),
        "scope": "accepted_task",
        "parentTaskRef": task,
        "capabilityRef": {**binding["capabilityRef"], "providerAgentId": e.fixture.agent_id},
    }
    with pytest.raises(ServiceFault, match="parent_task_authority_unavailable"):
        allocations.allocate(provider, rfc8785.dumps({"binding": child}))
    observation = {
        "state": "accepted",
        "reportedByAgentId": e.fixture.second_agent_id,
        "observedAt": accepted_at,
        "taskRef": task,
    }
    accepted = allocations.observe_acceptance(provider, UUID(issued["allocationId"]), observation)
    assert (
        allocations.observe_acceptance(provider, UUID(issued["allocationId"]), observation)
        == accepted
    )
    # A retained acceptance is bookkeeping. Current online parent authority
    # is required by executable delegation; real positive coverage is in
    # test_delegation_postgres.py.
    with pytest.raises(ServiceFault, match="parent_task_authority_unavailable"):
        allocations.allocate(provider, rfc8785.dumps({"binding": child}))
    with pytest.raises(ServiceFault, match="parent_task_authority_unavailable"):
        allocations.allocate(
            provider,
            rfc8785.dumps(
                {
                    "binding": {
                        **child,
                        "requestId": str(uuid4()),
                        "completeBy": (datetime.now(UTC) + timedelta(minutes=3))
                        .isoformat()
                        .replace("+00:00", "Z"),
                    }
                }
            ),
        )
    with pytest.raises(ServiceFault, match="goal_stopped"):
        allocations.allocate(
            peer, rfc8785.dumps({"binding": {**binding, "requestId": str(uuid4())}})
        )
    latest = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    assert latest["lifecycle"] == suspended["lifecycle"] == "suspended"
    assert latest["workBudget"]["requestsUsed"] == 1


def test_claimed_uncertainty_holds_outstanding_capacity_and_units_stay_charged(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    for _ in range(4):
        binding = request_binding(e, goal)
        issued = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
        allocations.claim(
            provider, rfc8785.dumps({"allocationId": issued["allocationId"], "binding": binding})
        )
    with pytest.raises(ServiceFault, match="rate_limited"):
        allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    assert current["workBudget"]["requestsUsed"] == 4
    assert current["workBudget"]["revisionsUsed"] == 0


def test_owner_commands_reject_changed_intent_stale_revision_and_terminal_reactivation(
    environment: GoalEnvironment,
) -> None:
    from mycelial.services.settings import ServiceFault

    _, client, policies, _ = environment
    body = submission(policies)
    record = client.submit(body)
    identifier = UUID(body["goalId"])
    with pytest.raises(ServiceFault, match="conflict"):
        client.submit({**body, "requestLimit": 6})
    with pytest.raises(ServiceFault, match="conflict"):
        client.change(identifier, 0, command="suspend", command_id=uuid4())
    command = uuid4()
    cancelled = client.change(identifier, record["revision"], command="cancel", command_id=command)
    assert (
        client.change(identifier, record["revision"], command="cancel", command_id=command)
        == cancelled
    )
    increased = client.change(
        identifier,
        cancelled["revision"],
        command="increase_request_limit",
        command_id=uuid4(),
        new_request_limit=8,
    )
    assert increased["lifecycle"] == "cancelled" and increased["workBudget"]["requestsUsed"] == 0
    with pytest.raises(ServiceFault, match="conflict"):
        client.change(identifier, increased["revision"], command="resume", command_id=uuid4())


def test_budget_exhaustion_notification_and_explicit_increase_preserve_charges(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    for _ in range(5):
        unit = allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
        allocations.observe_acceptance(
            provider,
            UUID(unit["allocationId"]),
            {
                "state": "declined",
                "reportedByAgentId": e.fixture.second_agent_id,
                "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            },
        )
    with pytest.raises(ServiceFault, match="request_allowance_exhausted"):
        allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    assert goals.faults() == ["request_allowance_exhausted"]
    increased = goals.change(
        owner,
        UUID(goal["goalRef"]["goalId"]),
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": goal["goalRef"]["goalId"],
                "expectedRevision": current["revision"],
                "command": "increase_request_limit",
                "newRequestLimit": 8,
            }
        ),
    )
    assert (
        increased["workBudget"]["requestsUsed"] == 5
        and increased["workBudget"]["requestLimit"] == 8
    )
    assert increased["lifecycle"] == "active"
    assert goals.faults() == []
    unit = allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
    assert unit["unitsCharged"] == 1
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 6


def test_owner_goal_cli_uses_real_mfa_for_submission_and_budget(
    environment: GoalEnvironment, tmp_path: Path
) -> None:
    import json
    import subprocess
    import sys

    from mycelial.identity import IssuerProfile, PrincipalIdentity, TrustedIssuerKeys
    from mycelial.identity.human import HumanLogin, ManagementProfile
    from mycelial.identity.storage import NativeCredentials
    from tools.human_fixture import HUMAN_AUDIENCE, HUMAN_CLIENT, BrowserFlow

    fixture, client, policies, _ = environment
    trust = IssuerProfile(
        fixture.issuer,
        f"{fixture.issuer}/protocol/openid-connect/certs",
        frozenset({HUMAN_AUDIENCE}),
    )
    principal = PrincipalIdentity(
        UUID(HUMAN_SUBJECT),
        fixture.issuer,
        HUMAN_SUBJECT,
        HUMAN_CLIENT,
        "owner_human",
        frozenset({"openid", "owner:records:read", "owner:goal:manage"}),
    )
    profile = ManagementProfile(
        trust,
        principal,
        f"{fixture.issuer}/protocol/openid-connect/auth",
        f"{fixture.issuer}/protocol/openid-connect/token",
        f"{fixture.issuer}/protocol/openid-connect/revoke",
        principal.allowed_scopes,
    )
    keys = TrustedIssuerKeys(trust, tls=fixture.tls)
    login = HumanLogin(profile, keys, NativeCredentials(profile.binding), tls=fixture.tls)
    browser = BrowserFlow(fixture)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        assert callback is not None
        login.complete(attempt, callback)
        path = tmp_path / "owner.json"
        path.write_text(
            json.dumps(
                {
                    "issuer": trust.issuer,
                    "jwks_uri": trust.jwks_uri,
                    "audiences": sorted(trust.audiences),
                    "principal_id": HUMAN_SUBJECT,
                    "subject": principal.subject,
                    "client_id": principal.client_id,
                    "kind": principal.kind,
                    "scopes": sorted(profile.scopes),
                    "authorization_endpoint": profile.authorization_endpoint,
                    "token_endpoint": profile.token_endpoint,
                    "revocation_endpoint": profile.revocation_endpoint,
                }
            )
        )

        def run(operation: str, *arguments: str) -> dict[str, Any]:
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "mycelial",
                    "goal",
                    operation,
                    "--profile",
                    str(path),
                    "--url",
                    client.base.partition("v1/owner/")[0],
                    "--agent-id",
                    str(client.agent_id),
                    "--ca-file",
                    str(fixture.directory / "tls.crt"),
                    "--json",
                    *arguments,
                ],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert result.returncode == 0 and result.stderr == ""
            value: dict[str, Any] = json.loads(result.stdout)
            return value

        body = submission(policies)
        source = tmp_path / "goal.json"
        source.write_text(json.dumps(body))
        record = run("submit", "--body", str(source))
        assert run("show", "--goal-id", body["goalId"]) == record
        assert run("work", "--goal-id", body["goalId"])["items"] == []
        increased = run(
            "budget",
            "--goal-id",
            body["goalId"],
            "--expected-revision",
            "1",
            "--command-id",
            str(uuid4()),
            "--new-request-limit",
            "8",
        )
        assert increased["workBudget"]["requestLimit"] == 8
        assert run("list")["items"]
        for operation, lifecycle in (("suspend", "suspended"), ("resume", "active")):
            increased = run(
                operation,
                "--goal-id",
                body["goalId"],
                "--expected-revision",
                str(increased["revision"]),
                "--command-id",
                str(uuid4()),
            )
            assert increased["lifecycle"] == lifecycle
        assert (
            run(
                "cancel",
                "--goal-id",
                body["goalId"],
                "--expected-revision",
                str(increased["revision"]),
                "--command-id",
                str(uuid4()),
            )["lifecycle"]
            == "cancelled"
        )
        assert login.logout() == "revoked"
    finally:
        login.close()
        browser.close()
        keys.close()


def test_owner_role_scope_and_foreign_ownership_denials_preserve_no_creation(
    environment: GoalEnvironment,
) -> None:
    from mycelial.services.settings import ServiceFault

    _, client, policies, operator = environment
    body = submission(policies)
    with operator.begin() as connection:
        row = (
            connection.execute(
                text("SELECT kind,scopes,owner_id FROM control.principals WHERE principal_id=:id"),
                {"id": UUID(AUTOMATION_SUBJECT)},
            )
            .mappings()
            .one()
        )
    mutations = [
        {
            "kind": row["kind"],
            "scopes": [scope for scope in row["scopes"] if scope != "owner:goal:manage"],
            "owner": row["owner_id"],
        },
        {"kind": "agent", "scopes": row["scopes"], "owner": row["owner_id"]},
        {"kind": row["kind"], "scopes": row["scopes"], "owner": uuid4()},
    ]
    try:
        for mutation in mutations:
            with operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.principals SET kind=:kind,scopes=:scopes,owner_id=:owner "
                        "WHERE principal_id=:id"
                    ),
                    {**mutation, "id": UUID(AUTOMATION_SUBJECT)},
                )
            with pytest.raises(ServiceFault) as denied:
                client.submit(body)
            assert denied.value.status in {401, 403, 404}
    finally:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET kind=:kind,scopes=:scopes,owner_id=:owner "
                    "WHERE principal_id=:id"
                ),
                {
                    "kind": row["kind"],
                    "scopes": row["scopes"],
                    "owner": row["owner_id"],
                    "id": UUID(AUTOMATION_SUBJECT),
                },
            )
    with pytest.raises(ServiceFault, match="not_found"):
        client.read(UUID(body["goalId"]))


def test_unclaimed_expiry_releases_capacity_without_refunding_issued_units(
    allocation_case: AllocationCase,
) -> None:
    import time

    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    binding = request_binding(e, goal)
    expiry = datetime.now(UTC) + timedelta(seconds=5)
    binding["acceptBy"] = expiry.isoformat().replace("+00:00", "Z")
    issued = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    time.sleep(max(0, (expiry - datetime.now(UTC)).total_seconds()) + 0.03)
    with pytest.raises(ServiceFault, match="acceptance_elapsed"):
        allocations.claim(
            provider, rfc8785.dumps({"allocationId": issued["allocationId"], "binding": binding})
        )
    allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))
    retained = AllocationStore(goals, e.gate).allocate(peer, rfc8785.dumps({"binding": binding}))
    assert retained["closeReason"] == "acceptance_elapsed" and retained["unitsCharged"] == 1
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 2


def test_unavailable_or_revoked_allocation_authority_cannot_issue_new_units(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, _, goal = allocation_case
    with pytest.raises(ServiceFault, match="allocation_authority_unavailable"):
        AllocationStore(goals, None).allocate(
            peer, rfc8785.dumps({"binding": request_binding(e, goal)})
        )
    with e.operator.begin() as connection:
        connection.execute(
            text("UPDATE control.principals SET enabled=false WHERE principal_id=:id"),
            {"id": peer.principal_id},
        )
    try:
        with pytest.raises(ServiceFault, match="forbidden"):
            AllocationStore(goals, e.gate).allocate(
                peer, rfc8785.dumps({"binding": request_binding(e, goal)})
            )
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.principals SET enabled=true WHERE principal_id=:id"),
                {"id": peer.principal_id},
            )
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 0


def test_public_peer_sdk_uses_exact_audience_and_online_provider_claim(
    allocation_case: AllocationCase,
) -> None:
    import json

    from joserfc.jwk import ECKey

    from mycelial.services.allocation_client import AllocationClient
    from tools.authority_fixture import PEER_AUDIENCE
    from tools.identity_fixture import CLIENT_ID, client_config, write_private

    e, _, _, peer, provider, goal = allocation_case
    scopes = ["peer:budget:allocate", "peer:budget:claim"]
    for scope in scopes:
        identifier = str(uuid4())
        e.fixture.operator_request(
            "POST",
            "/client-scopes",
            {
                "id": identifier,
                "name": scope,
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            },
        )
    for name, key, identity in (
        ("goal-peer", e.fixture.service_key, peer),
        ("goal-provider", e.fixture.other_key, provider),
    ):
        configuration = client_config(name, key, framework=True)
        configuration["id"] = str(uuid4())
        configuration["defaultClientScopes"] = scopes
        for mapper in configuration["protocolMappers"]:
            if mapper["protocolMapper"] == "oidc-audience-mapper":
                mapper["config"]["included.custom.audience"] = PEER_AUDIENCE
        e.fixture.operator_request("POST", "/clients", configuration)
        account = e.fixture.operator_request(
            "GET", f"/clients/{configuration['id']}/service-account-user"
        )
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client "
                    "WHERE principal_id=:id"
                ),
                {"subject": account["id"], "client": name, "id": identity.principal_id},
            )
    assertion = e.fixture.directory / "goal-network-key.json"
    proof = e.fixture.directory / "goal-network-proof.json"
    profile = e.fixture.directory / "goal-network-profile.json"
    write_private(assertion, json.dumps(e.fixture.service_key.as_dict(private=True)))
    write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    write_private(
        profile,
        json.dumps(
            {
                "version": 1,
                "networkId": e.agent_settings.network_id,
                "agentId": e.fixture.agent_id,
                "principalId": e.fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
            }
        ),
    )
    configured = e.agent_settings.model_copy(
        update={
            "network_origin": e.network_settings.public_origin,
            "network_issuer": e.fixture.issuer,
            "network_agent_profile": str(profile),
            "network_ca_file": str(e.fixture.directory / "tls.crt"),
        }
    )
    e.fixture.docker("stop", "--time", "1", e.service_container)
    e.service_container = start_service(e.fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"])
    sessions = [
        ServiceTokenClient(
            name,
            f"{e.fixture.issuer}/protocol/openid-connect/token",
            key,
            ECKey.generate_key("P-256"),
            tls=e.fixture.tls,
        )
        for name, key in (
            ("goal-peer", e.fixture.service_key),
            ("goal-provider", e.fixture.other_key),
        )
    ]
    clients = [
        AllocationClient(
            configured.public_origin, UUID(configured.instance_id), session, tls=e.fixture.tls
        )
        for session in sessions
    ]
    try:
        binding = request_binding(e, goal)
        issued = clients[0].allocate(binding)
        claimed = clients[1].claim(UUID(issued["allocationId"]), binding)
        assert (
            claimed["state"] == "claimed" and claimed["acceptanceObservation"]["state"] == "unknown"
        )
        from tools.service_fixture import wait_for_service_ready

        e.fixture.docker("restart", "--time", "1", e.service_container)
        wait_for_service_ready(e.fixture, configured, e.service_container)
        assert clients[0].allocate(binding) == claimed
        assert clients[1].claim(UUID(issued["allocationId"]), binding) == claimed
    finally:
        for client in clients:
            client.close()
        for session in sessions:
            session.close()


@pytest.mark.parametrize("lifecycle", ["suspended", "achieved"])
def test_budget_increase_preserves_stopped_root_and_cannot_replace_online_parent(
    allocation_case: AllocationCase,
    lifecycle: str,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    binding = request_binding(e, goal)
    unit = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    allocations.claim(
        provider, rfc8785.dumps({"allocationId": unit["allocationId"], "binding": binding})
    )
    task = {"agentId": e.fixture.second_agent_id, "taskId": str(uuid4())}
    allocations.observe_acceptance(
        provider,
        UUID(unit["allocationId"]),
        {
            "state": "accepted",
            "reportedByAgentId": e.fixture.second_agent_id,
            "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "taskRef": task,
        },
    )
    # Exhaust the original allowance through root requests before suspension.
    # Declines release outstanding places, never consumed request units.
    for _ in range(4):
        fresh = request_binding(e, goal)
        issued = allocations.allocate(peer, rfc8785.dumps({"binding": fresh}))
        allocations.observe_acceptance(
            provider,
            UUID(issued["allocationId"]),
            {
                "state": "declined",
                "reportedByAgentId": e.fixture.second_agent_id,
                "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            },
        )
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    goals.change(
        owner,
        UUID(goal["goalRef"]["goalId"]),
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": goal["goalRef"]["goalId"],
                "expectedRevision": current["revision"],
                "command": "suspend",
            }
        ),
    )
    if lifecycle == "achieved":
        # Installed compatibility fixture for the future goal controller's
        # already-confirmed outcome; no owner/peer request can assert achievement.
        achieved = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
        achieved.update(
            lifecycle="achieved",
            satisfaction={
                "state": "satisfied",
                "checkRef": achieved["satisfactionCheckRefs"][0],
                "checkedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            },
        )
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.goals SET record=CAST(:record AS jsonb) WHERE goal_id=:id"),
                {"record": rfc8785.dumps(achieved).decode(), "id": UUID(goal["goalRef"]["goalId"])},
            )
    child = {
        **binding,
        "requesterAgentId": e.fixture.second_agent_id,
        "recipientAgentId": e.fixture.agent_id,
        "scope": "accepted_task",
        "parentTaskRef": task,
        "capabilityRef": {**binding["capabilityRef"], "providerAgentId": e.fixture.agent_id},
    }
    with pytest.raises(ServiceFault, match="parent_task_authority_unavailable"):
        allocations.allocate(
            provider, rfc8785.dumps({"binding": {**child, "requestId": str(uuid4())}})
        )
    current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
    assert current["lifecycle"] == lifecycle and current["workBudget"]["requestsUsed"] == 5
    increased = goals.change(
        owner,
        UUID(goal["goalRef"]["goalId"]),
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": goal["goalRef"]["goalId"],
                "expectedRevision": current["revision"],
                "command": "increase_request_limit",
                "newRequestLimit": 8,
            }
        ),
    )
    assert increased["lifecycle"] == lifecycle and increased["workBudget"]["requestsUsed"] == 5
    with pytest.raises(ServiceFault, match="goal_stopped"):
        allocations.allocate(peer, rfc8785.dumps({"binding": request_binding(e, goal)}))


def test_resume_never_reopens_closed_units_or_acceptance_during_suspension(
    allocation_case: AllocationCase,
) -> None:
    import rfc8785

    from mycelial.services.allocations import AllocationStore
    from mycelial.services.settings import ServiceFault

    e, goals, owner, peer, provider, goal = allocation_case
    allocations = AllocationStore(goals, e.gate)
    binding = request_binding(e, goal)
    issued = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))

    def control(command: str) -> None:
        current = goals.read(owner, UUID(goal["goalRef"]["goalId"]))
        goals.change(
            owner,
            UUID(goal["goalRef"]["goalId"]),
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "goalId": goal["goalRef"]["goalId"],
                    "expectedRevision": current["revision"],
                    "command": command,
                }
            ),
        )

    control("suspend")
    control("resume")
    with pytest.raises(ServiceFault, match="conflict"):
        allocations.claim(
            provider, rfc8785.dumps({"allocationId": issued["allocationId"], "binding": binding})
        )
    retained = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    assert (
        retained["closeReason"] == "goal_stopped"
        and retained["acceptanceObservation"]["state"] == "unknown"
    )
    binding = request_binding(e, goal)
    second = allocations.allocate(peer, rfc8785.dumps({"binding": binding}))
    allocations.claim(
        provider, rfc8785.dumps({"allocationId": second["allocationId"], "binding": binding})
    )
    control("suspend")
    late = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    control("resume")
    with pytest.raises(ServiceFault, match="goal_stopped"):
        allocations.observe_acceptance(
            provider,
            UUID(second["allocationId"]),
            {
                "state": "accepted",
                "reportedByAgentId": e.fixture.second_agent_id,
                "observedAt": late,
                "taskRef": {"agentId": e.fixture.second_agent_id, "taskId": str(uuid4())},
            },
        )
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 2
