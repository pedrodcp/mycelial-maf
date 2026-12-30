"""Exercise the exact reference contracts across three real services and three owners."""

from __future__ import annotations

import json
import os
import platform
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from examples.reference_apps.contracts import load_reference_contracts
from mycelial.capabilities import CapabilityDefinition
from mycelial.policy import definition_reference
from mycelial.services.performance import PerformanceStore
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.owner_commands import owner_commands
from tests.integration.pages import every_page
from tests.integration.reference_claims import ReferenceClaims
from tests.integration.reference_environment import ReferenceEnvironment, ReferenceFixture
from tests.integration.reference_environment import reference_environment as _reference_environment
from tests.integration.reference_flow import (
    allow_reference_requests,
    assert_separate_owners,
    request_artifact,
    stream_input,
)
from tests.integration.test_artifact_transfer_postgres import (
    wait_result,
)
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment

reference_environment = _reference_environment
work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A03", "A08", "A09", "A10", "A14", "A16", "A83"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_REFERENCE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires the explicit three-service Q7 compatibility topology",
    ),
    pytest.mark.parametrize("authority_environment", [ReferenceFixture], indirect=True),
    pytest.mark.parametrize(
        "work_environment",
        [
            {
                "reference_contract": "profile.csv",
                "acceptance": 120,
                "completion": 480,
                "candidates": 3,
                "planner": 10,
            }
        ],
        indirect=True,
    ),
]

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = json.loads((ROOT / "docs/contracts/v1/reference-applications.json").read_text())


def test_finite_goal_fallback_approval_inputs_results_and_pinned_validation(
    reference_environment: ReferenceEnvironment, tmp_path: Path
) -> None:
    import argparse
    from datetime import UTC, datetime, timedelta

    import rfc8785
    from sqlalchemy import Connection

    from examples.reference_apps.workflow import ReferenceEvidence, goal_definitions
    from mycelial.services.decisions import DecisionStore
    from mycelial.services.disclosure_broker import DisclosureRecipient
    from mycelial.services.goal_cli import execute as goal_cli
    from mycelial.services.goal_client import GoalClient
    from mycelial.services.goal_outcomes import GoalOutcomeStore
    from mycelial.services.peer_configuration import PeerAuthorityClients
    from mycelial.services.planning import PlanningStore
    from mycelial.services.policy import PolicyStore
    from mycelial.services.received_results import ReceivedResults
    from mycelial.services.store import ControlStore
    from mycelial.services.validation import ValidationStore
    from mycelial.services.validation_cli import execute as validation_cli
    from mycelial.services.validation_client import ValidationClient
    from mycelial.services.worker_catalog import WorkerCatalog
    from tests.integration.reference_environment import activate
    from tests.integration.reference_flow import return_result
    from tools.service_fixture import wait_for_service_ready

    demo = reference_environment
    e = demo.work
    base, goals, owner, peer, provider_identity, _ = e.disclosure.case
    assert_separate_owners(demo)
    publications = load_reference_contracts()
    allow_reference_requests(demo)
    catalog = WorkerCatalog(str(demo.requester_catalog))
    check = next(
        item.registration["handlerRef"]
        for item in catalog.decisions.values()
        if item.registration["role"] == "goal_check"
    )
    definition, method = goal_definitions(check, allow_profile_fallback=True)
    activate(e.disclosure.policies, "goal_type", definition)
    activate(e.disclosure.policies, "planning_method", method)
    sources = [
        e.disclosure.origins.register_original(
            owner,
            uuid4(),
            data,
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )
        for data in ((ROOT / "docs/contracts/v1/reference-dataset.csv").read_bytes(), b"abc")
    ]
    values = {
        step: {
            "artifactRef": {
                "ownerAgentId": base.fixture.agent_id,
                "artifactId": str(content.artifact_id),
                "sha256": content.origin_ref["sha256"],
                "mediaType": "application/octet-stream",
            }
        }
        for step, content in zip(("profile", "checksum"), sources, strict=True)
    }
    goal_input = e.disclosure.origins.register_derived(
        owner,
        uuid4(),
        rfc8785.dumps(values),
        sources=tuple(content.artifact_id for content in sources),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    identifier = uuid4()
    goal = goals.submit(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "goalTypeRef": definition["definitionRef"],
                "inputRef": {
                    "ownerAgentId": base.fixture.agent_id,
                    "artifactId": str(goal_input.artifact_id),
                    "sha256": goal_input.origin_ref["sha256"],
                },
                "requestLimit": 5,
            }
        ),
    )
    e.disclosure.case = (base, goals, owner, peer, provider_identity, goal)
    from tests.integration.reference_monitor import standing_monitor

    standing_monitor(demo, goal["inputRef"])
    pins: dict[str, Any] = {}
    pinned: dict[str, dict[str, Any]] = {}
    root_store = ControlStore(base.pools, e.root_settings)
    root_peers = PeerAuthorityClients(root_store)
    received = ReceivedResults(
        root_store, DisclosureRecipient(UUID(base.fixture.agent_id), root_peers.clients)
    )
    claims = ReferenceClaims(received)

    def context_guard(connection: Connection, context: dict[str, Any]) -> None:
        if context != {"kind": "goal", "goalRef": goal["goalRef"]}:
            raise ServiceFault("context_unavailable", 403)
        row = goals.load(connection, identifier)
        if row["record"]["lifecycle"] not in {"active", "blocked"}:
            raise ServiceFault("goal_stopped", 403)
        goals.policy.require_definition(
            connection, "goal_type", definition["definitionRef"], pinned=True
        )
        claims.assert_current(connection)

    validations = ValidationStore(
        root_store, DecisionStore(PolicyStore(root_store), catalog, context_guard)
    )

    def step_evidence(connection: Connection, selected_goal: UUID, step: str) -> Any:
        name = {"profile": "profile.csv", "checksum": "checksum.bytes"}.get(step)
        pin = pins.get(name) if name is not None else None
        if selected_goal != identifier or pin is None:
            return None
        return validations.step_evidence(
            connection, UUID(pin["validationId"]), pin["bindingSha256"]
        )

    planner = PlanningStore(goals, catalog=catalog, peer_identity=peer, evidence=step_evidence)
    planner.plan(owner, identifier)
    print("reference: independent plan activated", flush=True)
    assert planner.ready(owner, identifier) == ["profile", "checksum"]
    active = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    body = e.policies.read(active["definitionRef"])["body"]
    body["name"] = "reference-approval-" + uuid4().hex
    body["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", body, command_id=uuid4())
    e.policies.change("policy", definition_reference(body), active["revision"], command_id=uuid4())
    performance = PerformanceStore(base.authority.store)
    with performance.store.pools.ordinary.begin() as connection:
        cursor, _ = performance.rotation(connection, "profile.csv")
        performance.used(connection, "profile.csv", UUID(e.settings.instance_id), expected=cursor)
    granted: list[str] = []

    def approve() -> None:
        for proposal in e.approvals.approvals()["items"]:
            if proposal["state"] != "pending":
                continue
            assert proposal["binding"]["context"]["rootGoalRef"] == goal["goalRef"]
            with pytest.raises(ServiceFault, match="not_found|forbidden"):
                e.disclosure.approvals.read(UUID(proposal["approvalId"]))
            e.approvals.change(
                UUID(proposal["approvalId"]),
                proposal["revision"],
                command="grant",
                command_id=uuid4(),
                expires_at=proposal["binding"]["authorityEndsAt"],
            )
            granted.append(proposal["approvalId"])

    checksum = replace(
        e,
        settings=demo.checksum_settings,
        operator=demo.checksum_operator,
        policies=demo.checksum_policy,
        contract=CapabilityDefinition.from_publication(
            json.dumps(publications["checksum.bytes"]).encode()
        ),
        client=demo.checksum_work,
        preflight=demo.checksum_disclosure,
    )
    copies: list[UUID] = []
    try:
        for step, name, provider, content, expected in (
            ("profile", "profile.csv", e, sources[0], FIXTURES["csvFixture"]["expected"]),
            (
                "checksum",
                "checksum.bytes",
                checksum,
                sources[1],
                FIXTURES["checksumFixtures"][1]["expected"],
            ),
        ):
            exact = publications[name]["contractRef"]
            assert base.agent.capability(exact).publication()["contractRef"] == exact
            task, search, observed = request_artifact(
                demo, provider, planner, identifier, step, content, on_poll=approve
            )
            print(f"reference: {step} accepted", flush=True)
            if provider is e:
                assert "uncertain" in observed
            assert task["acceptedTerms"]["capabilityRef"] == exact
            assert search["candidateCount"] == (2 if provider is e else 1)
            assert task["executionObservation"]["state"] == "not_started"
            assert stream_input(provider, task, content)["state"] == "available"
            workers = WorkerClient(
                provider.settings.control_origin,
                UUID(provider.settings.instance_id),
                provider.policies.session,
                tls=base.fixture.tls,
            )
            try:
                task_id = UUID(task["taskRef"]["taskId"])
                finished = wait_result(workers, task_id)
                assert finished["lifecycle"] == "completed", finished
                assert finished["schemaValidation"]["state"] == "passed"
                assert json.loads(workers.result(task_id)) == expected
                print(f"reference: {step} executed", flush=True)
                manifest = return_result(demo, provider, finished, workers)
                print(f"reference: {step} result returned", flush=True)
            finally:
                workers.close()
            local = UUID(manifest["artifactRef"]["artifactId"])
            copies.append(local)
            retained = e.disclosure.origins.read(owner, local)
            assert json.loads(retained.data) == expected
            assert not retained.control_retention_allowed
            assert {origin["originalOwnerId"] for origin in retained.retention["originRefs"]} == {
                e.root_settings.owner_id,
                provider.settings.owner_id,
            }
            validator = next(
                item.registration["handlerRef"]
                for item in catalog.decisions.values()
                if item.registration["handlerRef"]["name"]
                == "reference-"
                + ("profile_validator" if step == "profile" else "checksum_validator")
            )
            pin_args = dict(
                context={"kind": "goal", "goalRef": goal["goalRef"]},
                task_ref=finished["taskRef"],
                contract_ref=exact,
                output_schema=publications[name]["body"]["outputSchema"],
                criteria={"name": "expected-" + step, "version": "1", "expected": expected},
                validator_ref=validator,
                result=local,
                authority_ends_at=datetime.fromisoformat(task["acceptedTerms"]["completeBy"]),
                execution_completed=True,
                settled=True,
            )
            with pytest.raises(ServiceFault, match="validation_evidence_changed"):
                validations.pin(owner, uuid4(), **pin_args)
            e.disclosure.origins.set_consent(
                owner, local, expected_revision=retained.revision, allowed=True
            )
            claims.add(local)
            pins[name] = validations.pin(owner, uuid4(), **pin_args)
            pinned[name] = pin_args
            print(f"reference: {step} validation pinned", flush=True)
        assert len(granted) == 1 and e.approvals.read(UUID(granted[0]))["state"] == "consumed"

        claims.start()
        unverified = validations.pin(owner, uuid4(), **{**pin_args, "validator_ref": None})
        claims.wait_ready()
        unchecked = validations.execute(UUID(unverified["validationId"]))
        assert unchecked["attempts"][-1]["state"] == "unverified"
        assert unchecked["attempts"][-1]["reason"] == "no_validator"
        evidence = ReferenceEvidence(validations, owner, identifier, pins)
        claims.wait_ready()
        evidence.refresh()
        outcomes = GoalOutcomeStore(planner, evidence=evidence)
        claims.wait_ready()
        assert outcomes.evaluate(owner, identifier)["lifecycle"] == "blocked"
        for name in ("profile.csv", "checksum.bytes"):
            for _ in range(6):
                claims.wait_ready()
                checked = validations.execute(UUID(pins[name]["validationId"]))
                if checked["attempts"][-1]["retryable"]:
                    # The checker did not finish in time. The same check can run again.
                    claims.wait_ready()
                    checked = validations.execute(UUID(pins[name]["validationId"]))
                if checked["attempts"][-1]["state"] != "unverified":
                    break
                # An online observation was more than five seconds old at a guard, so the
                # check stays unverified and spent. The owner asks for a new check and
                # binds the goal's evidence to it.
                pins[name] = validations.pin(owner, uuid4(), **pinned[name])
                evidence = ReferenceEvidence(validations, owner, identifier, pins)
                claims.wait_ready()
                evidence.refresh()
                outcomes = GoalOutcomeStore(planner, evidence=evidence)
            assert checked["attempts"][-1]["state"] == "passed", checked["attempts"]
            wanted = "achieved" if name == "checksum.bytes" else "blocked"
            for _ in range(4):
                claims.wait_ready()
                evidence.refresh()
                claims.wait_ready()
                result = outcomes.evaluate(owner, identifier)
                if result["lifecycle"] == wanted:
                    break
                # The evidence guard also refuses an observation older than five seconds.
                # The goal then stays blocked, and the owner evaluates it again.
            assert result["lifecycle"] == wanted
        assert result["satisfaction"]["state"] == "satisfied"
        assert result["workBudget"]["requestsUsed"] == 3
        assert result["workBudget"]["revisionsUsed"] == 1
        print("reference: both validators passed and finite goal achieved", flush=True)
        with pytest.raises(ServiceFault, match="goal_stopped"):
            planner.ready(owner, identifier)
        base.fixture.docker("restart", "--time", "1", base.service_container)
        wait_for_service_ready(base.fixture, e.root_settings, base.service_container)
        goal_client = GoalClient(
            e.root_settings.control_origin,
            UUID(base.fixture.agent_id),
            e.disclosure.policies.session,
            tls=base.fixture.tls,
        )
        validation_client = ValidationClient(
            e.root_settings.control_origin,
            UUID(base.fixture.agent_id),
            e.disclosure.policies.session,
            tls=base.fixture.tls,
        )
        try:
            assert goal_cli(
                argparse.Namespace(operation="show", goal_id=identifier), goal_client
            ) == goal_client.read(identifier)
            assert goal_client.read(identifier)["workBudget"] == result["workBudget"]
            work = [
                row["requestId"]
                for row in every_page(lambda page: goal_client.work(identifier, page))
            ]
            assert len(work) == len(set(work))
            checks = [row["validationId"] for row in every_page(validation_client.validations)]
            assert len(checks) == len(set(checks))
            assert {pin["validationId"] for pin in pins.values()} <= set(checks)
            for pin in pins.values():
                validation_id = UUID(pin["validationId"])
                view = validation_cli(
                    argparse.Namespace(operation="show", validation_id=validation_id),
                    validation_client,
                )
                assert view == validation_client.read(validation_id)
                assert view["attempts"][-1]["state"] == "passed"
            assert (
                validation_client.read(UUID(unverified["validationId"]))["attempts"][-1]["state"]
                == "unverified"
            )
        finally:
            validation_client.close()
            goal_client.close()
        print("reference: requester restart and CLI/SDK inspection match", flush=True)
        read = "owner:records:read"
        with owner_commands(
            base.fixture, base.operator, e.root_settings, tmp_path, read
        ) as requester:
            plan = requester.run("goal plan", "--goal-id", identifier)
            assert plan == planner.read(owner, identifier)
            listed = requester.run("validation list")["items"]
            assert {item["validationId"] for item in listed} >= {
                pin["validationId"] for pin in pins.values()
            }
            for pin in pins.values():
                shown = requester.run("validation show", "--validation-id", pin["validationId"])
                assert shown["attempts"][-1]["state"] == "passed"
        with owner_commands(base.fixture, e.operator, e.settings, tmp_path, read) as provider_owner:
            assert "nextCursor" not in provider_owner.run("task list")
            [listed_task] = provider_owner.run("task list")["items"]
            named = ("--task-id", listed_task["taskRef"]["taskId"])
            assert provider_owner.run("task show", *named)["lifecycle"] == "completed"
            assert provider_owner.run("task capacity")["runningUsed"] == 0
            assert provider_owner.run("task children", *named)["children"] == []
            provider_owner.run("task scheduling", *named)
            # This task never needed a recovery decision.
            absent = provider_owner.process("task recovery", *provider_owner.options, *named)
            assert (absent.returncode, absent.stdout) == (4, "")
            output = tmp_path / "result.json"
            saved = provider_owner.process(
                "task result", *provider_owner.options, *named, "--output", output
            )
            assert (saved.returncode, saved.stdout) == (0, "Result saved.\n")
            assert json.loads(output.read_text()) == FIXTURES["csvFixture"]["expected"]
        print("reference: both owners used their installed commands", flush=True)
    finally:
        claims.close()
        root_peers.close()
