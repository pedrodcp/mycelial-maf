"""Exercise inherited allocation capture through installed services."""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from mycelial.policy import definition_reference
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.database import create_pool
from mycelial.services.goals import timestamp
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from mycelial.work import allocation_binding
from tests.integration.test_cancellation_postgres import wait_cancel
from tests.integration.test_goals_postgres import request_binding
from tests.integration.test_scheduling_postgres import task
from tests.integration.test_work_postgres import WorkEnvironment, decided, request_with_disclosure
from tests.integration.test_workers_postgres import allocation_case as _allocation_case
from tests.integration.test_workers_postgres import authority_environment as _authority_environment
from tests.integration.test_workers_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_workers_postgres import work_environment as _work_environment
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_work_fixture import (
    WorkAcceptanceFault,
    allocation_reconciliation_refusals,
    allow_inherited_allocation_sql,
)
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed accounting capture and real PostgreSQL",
    ),
]


def _usage(operator: Engine, goal: UUID) -> tuple[int, int, int]:
    with operator.begin() as connection:
        units, allocations, held = connection.execute(
            text("""
                SELECT (g.record->'workBudget'->>'requestsUsed')::int,
                    count(a.allocation_id), count(a.allocation_id) FILTER (WHERE a.reservation_held)
                FROM control.goals g LEFT JOIN control.request_allocations a USING(goal_id)
                WHERE g.goal_id=:goal GROUP BY g.record
            """),
            {"goal": goal},
        ).one()
        return int(units), int(allocations), int(held)


def _gate_waiting(operator: Engine, key: int) -> bool:
    with operator.begin() as connection:
        return bool(
            connection.execute(
                text("""
                    SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
                        AND objid=:key AND NOT granted)
                """),
                {"key": key},
            ).scalar_one()
        )


def _await_gate(operator: Engine, key: int, pending: Future[dict[str, Any]]) -> None:
    """Wait for the SQL boundary within the SDK deadline and expose early fixture faults."""
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        if _gate_waiting(operator, key):
            return
        if pending.done():
            pytest.fail(f"allocation returned before the SQL gate: {pending.exception()}")
        time.sleep(0.02)
    pytest.fail("allocation did not enter the owning SQL transaction")


def _restart_root(e: WorkEnvironment, fault: WorkAcceptanceFault | None = None) -> None:
    """Replace only this fixture's root service and retain its registered custody."""
    base = e.disclosure.case[0]
    assert e.recovery_journal is not None
    base.fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        base.fixture,
        e.root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=e.recovery_journal,
        work_acceptance_fault=fault,
    )


def _reconciliation_phases(journal: RecoveryJournalFixture, allocation: UUID) -> tuple[str, ...]:
    """Read the signed progress of only this allocation after a safe refusal."""
    page = read_record_page(journal, after_sequence=0, limit=64)
    assert "records" in page, page
    assert len(page["records"]) < 64
    phases = []
    for entry in page["records"]:
        data = entry["record"]["data"]
        kind = data.get("kind")
        if kind == "allocation_observation_planned":
            facts = data["observation"]
        elif kind == "allocation_task_planned":
            facts = data["reconciliation"]
        elif kind in {"allocation_observed", "allocation_task_reconciled"}:
            facts = data
        else:
            continue
        if facts["allocationId"] == str(allocation):
            phases.append(kind)
    return tuple(phases)


@pytest.mark.parametrize(
    "authority_environment", ["accounting-inherited-issue"], indirect=True, scope="module"
)
@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 120, "outstanding": 8, "capture_root": True, "custody_bytes": 67108864}],
    indirect=True,
)
def test_inherited_issue_requires_published_parent_and_gates_provider_until_publication(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base, _, _, _, _, _ = e.disclosure.case
    fixture, journal = base.fixture, e.recovery_journal
    assert journal is not None
    _restart_root(e, "block_inherited_allocation_terminal")
    # The parent waits for its input, so its deadline must outlast the restarts below.
    parent = e.client.task(task(e, ready=False, input_seconds=120))
    terms = parent["acceptedTerms"]
    goal_id = UUID(terms["rootGoalRef"]["goalId"])
    authority = UUID(e.root_settings.instance_id)
    child: dict[str, Any] = {
        "networkId": e.settings.network_id,
        "rootGoalRef": terms["rootGoalRef"],
        "operationId": str(uuid4()),
        "requestId": str(uuid4()),
        "requesterAgentId": e.settings.instance_id,
        "recipientAgentId": str(authority),
        "scope": "accepted_task",
        "parentTaskRef": parent["taskRef"],
        "capabilityRef": {**terms["capabilityRef"], "providerAgentId": str(authority)},
        "acceptBy": timestamp(datetime.now(UTC) + timedelta(seconds=100)),
        "completeBy": terms["completeBy"],
        "intentSha256": "a" * 64,
    }
    requester = AllocationClient(
        e.root_settings.public_origin, authority, e.provider, tls=fixture.tls
    )
    operator = create_pool(
        fixture.operator_settings().model_copy(update={"name": e.root_settings.database.name}),
        3,
        control=False,
    )
    try:
        journal.stop_custodian()
        try:
            with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
                requester.allocate(child)
            assert _usage(operator, goal_id) == (1, 1, 1)
        finally:
            journal.start_custodian()

        # Interrupt the real reserve response after independent custody and before owning SQL.
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            requester.allocate(child)
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        (issue,) = [
            entry["record"]["data"]["allocationPlan"]
            for entry in records
            if entry["record"]["data"].get("kind") == "allocation_planned"
            and entry["record"]["data"]["inputs"]["requestId"] == child["requestId"]
        ]
        assert issue["replayFacts"]["binding"] == child
        assert issue["depth"] == 2 and issue["reservationHeld"]
        assert _usage(operator, goal_id) == (1, 1, 1)

        # Retry the same request with SQL available and its terminal still blocked.
        allow_inherited_allocation_sql(fixture, base.service_container)
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            requester.allocate(child)
        assert _usage(operator, goal_id) == (2, 2, 2)
        with operator.begin() as connection:
            relay_pending = connection.execute(
                text("""
                    SELECT terminal_receipt IS NULL FROM control.recovery_accounting_outbox
                    WHERE allocation_id=:id
                """),
                {"id": UUID(issue["allocationId"])},
            ).scalar_one()
        assert relay_pending is True
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            e.units.claim(UUID(issue["allocationId"]), child)
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            requester.allocate({**child, "requestId": str(uuid4())})
        assert _usage(operator, goal_id) == (2, 2, 2)

        _restart_root(e)
        issued = requester.allocate(child)
        assert issued["allocationId"] == issue["allocationId"]
        assert issued["issuedAt"] == issue["issuedAt"] and issued["expiresAt"] == child["acceptBy"]
        assert issued["inheritedLimits"]["delegationDepth"] == 3
        claimed = e.units.claim(UUID(issued["allocationId"]), child)
        assert claimed["state"] == "claimed" and claimed["revision"] == 2
        assert e.units.claim(UUID(issued["allocationId"]), child) == claimed
        assert _usage(operator, goal_id) == (2, 2, 2)

        for container in tuple(fixture.containers):
            if not container.startswith("mycelial-identity-pg-"):
                fixture.docker("rm", "--force", "--volumes", container)
                fixture.containers.remove(container)
        RestoreDrillDatabase.destroy_database_volume(cast(RestoreDrillDatabase, fixture))
        assert read_restore_prefix(journal)["checkpoint"]["coverageScopes"] == []
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        commits = [
            entry["record"]["data"] for entry in records if entry["record"]["phase"] == "commit"
        ]
        child_facts = [
            fact for fact in commits if fact.get("allocationId") == issue["allocationId"]
        ]
        assert [fact["kind"] for fact in child_facts] == ["allocation_issued", "allocation_claimed"]
        assert child_facts[0]["afterRequestsUsed"] == 2
        assert child_facts[1]["minimumRequestsUsed"] == 2
        assert child_facts[0]["replayFacts"]["numericLimits"] == child_facts[1]["numericLimits"]
    finally:
        requester.close()
        operator.dispose()


@pytest.mark.parametrize(
    "authority_environment", ["accounting-unclaimed-outcome"], indirect=True, scope="module"
)
@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 120, "outstanding": 1, "capture_root": True, "custody_bytes": 67108864}],
    indirect=True,
)
def test_configured_provider_negative_decision_releases_unclaimed_reservation(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base, _, _, _, _, goal = e.disclosure.case
    journal = e.recovery_journal
    assert journal is not None
    goal_id = UUID(goal["goalRef"]["goalId"])
    binding = request_binding(base, goal)
    binding["acceptBy"] = timestamp(datetime.now(UTC) + timedelta(seconds=80))
    binding["capabilityRef"] = e.contract.publication()["contractRef"]
    issued = e.units.allocate(binding)
    allocation = UUID(issued["allocationId"])
    next_binding = {**binding, "requestId": str(uuid4()), "operationId": str(uuid4())}

    with pytest.raises(ServiceFault, match="not_found"):
        e.units.reconcile(allocation)
    with pytest.raises(ServiceFault, match="rate_limited"):
        e.units.allocate(next_binding)
    assert _usage(base.operator, goal_id) == (1, 1, 1)

    receipt = e.client.deliver(
        {
            "protocolVersion": "1",
            "kind": "work.withdraw",
            "messageId": str(uuid4()),
            "sentAt": timestamp(datetime.now(UTC)),
            "networkId": e.settings.network_id,
            "senderAgentId": e.root_settings.instance_id,
            "recipientAgentId": e.settings.instance_id,
            "payload": {"requestId": binding["requestId"]},
        }
    )
    assert receipt["state"] == "recorded"
    provider = e.client.request(UUID(binding["requestId"]))
    assert provider["decision"] == "withdrawn"

    journal.stop_custodian()
    try:
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            e.units.reconcile(allocation)
        assert _usage(base.operator, goal_id) == (1, 1, 1)
    finally:
        journal.start_custodian()
    reconciled = e.units.reconcile(allocation)
    assert reconciled["issuedAt"] == issued["issuedAt"]
    assert reconciled["acceptanceObservation"] == {
        "state": "withdrawn",
        "reportedByAgentId": e.settings.instance_id,
        "observedAt": provider["decidedAt"],
    }
    assert e.units.reconcile(allocation) == reconciled
    assert _usage(base.operator, goal_id) == (1, 1, 0)
    assert e.units.allocate(next_binding)["allocationId"] != str(allocation)
    assert _usage(base.operator, goal_id) == (2, 2, 1)

    evidence = read_restore_prefix(journal)
    facts = [
        entry["record"]["data"]
        for entry in evidence["records"]
        if entry["record"]["phase"] == "commit"
        and entry["record"]["data"].get("allocationId") == str(allocation)
    ]
    assert [fact["kind"] for fact in facts] == ["allocation_issued", "allocation_observed"]
    assert facts[1]["minimumRequestsUsed"] == 1 and facts[1]["reservationHeld"] is False


@pytest.mark.parametrize(
    "authority_environment", ["accounting-first-stopped-outcome"], indirect=True, scope="module"
)
@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 120, "outstanding": 1, "capture_root": True, "custody_bytes": 67108864}],
    indirect=True,
)
def test_first_stopped_task_observation_keeps_continuation_closed_until_settlement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    journal = e.recovery_journal
    assert journal is not None
    _restart_root(e, "observe_allocation_reconciliation")
    task_id = task(e, ready=False)
    opened = e.client.task(task_id)
    terms = opened["acceptedTerms"]
    allocation = UUID(terms["requestUnitRef"]["allocationId"])
    goal_id = UUID(terms["rootGoalRef"]["goalId"])
    owner = WorkerClient(
        e.settings.control_origin,
        UUID(e.settings.instance_id),
        e.policies.session,
        tls=base.fixture.tls,
    )
    try:
        requested = owner.cancel(task_id, owner.task(task_id)["revision"], command_id=uuid4())
        assert requested["cancellation"]["state"] == "requested"
        stopped = wait_cancel(owner, task_id)
    finally:
        owner.close()
    assert stopped["lifecycle"] == "cancelled"
    assert stopped["cancellation"]["state"] == "confirmed"
    assert stopped["executionObservation"]["state"] == "not_started"
    accepted = e.client.request(UUID(terms["requestId"]))

    journal.stop_custodian()
    try:
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            e.units.reconcile(allocation)
        assert _usage(base.operator, goal_id) == (1, 1, 1)
    finally:
        journal.start_custodian()
    phases = _reconciliation_phases(journal, allocation)
    assert phases == ()
    refusal_count = len(allocation_reconciliation_refusals(base.fixture, base.service_container))
    expected_phases = (
        "allocation_observation_planned",
        "allocation_observed",
        "allocation_task_planned",
        "allocation_task_reconciled",
    )

    # Each call must succeed or make independently durable progress for this exact allocation.
    # A safe refusal with no new proof exposes the runtime refusal instead of hiding it.
    for _ in range(len(expected_phases) + 1):
        try:
            reconciled = e.units.reconcile(allocation)
            break
        except ServiceFault as error:
            if error.code != "temporarily_unavailable":
                raise
            progressed = _reconciliation_phases(journal, allocation)
            assert progressed == expected_phases[: len(progressed)], progressed
            all_refusals = allocation_reconciliation_refusals(base.fixture, base.service_container)
            refusals = all_refusals[refusal_count:]
            if len(progressed) <= len(phases):
                pytest.fail(f"Reconciliation made no durable progress. {phases=}, {refusals=}")
            refusal_count = len(all_refusals)
            phases = progressed
            with base.operator.begin() as connection:
                continuation_open = connection.execute(
                    text("""
                        SELECT continuation_open FROM control.request_allocations
                        WHERE allocation_id=:allocation
                    """),
                    {"allocation": allocation},
                ).scalar_one()
            assert continuation_open is False
            if "allocation_task_planned" not in phases:
                assert _usage(base.operator, goal_id) == (1, 1, 1)
    else:
        pytest.fail(f"Reconciliation did not acknowledge the exact settlement. {phases=}")
    assert reconciled["acceptanceObservation"] == {
        "state": "accepted",
        "reportedByAgentId": e.settings.instance_id,
        "observedAt": accepted["decidedAt"],
        "taskRef": stopped["taskRef"],
    }
    assert e.units.reconcile(allocation) == reconciled
    assert _usage(base.operator, goal_id) == (1, 1, 0)

    evidence = read_restore_prefix(journal)
    facts = [
        entry["record"]["data"]
        for entry in evidence["records"]
        if entry["record"]["phase"] == "commit"
        and entry["record"]["data"].get("allocationId") == str(allocation)
    ]
    observed, settled = facts[-2:]
    assert observed["kind"] == "allocation_observed"
    assert observed["reservationHeld"] is True and observed["continuationOpen"] is False
    assert settled["kind"] == "allocation_task_reconciled"
    assert settled["reservationHeld"] is False and settled["continuationOpen"] is False


@pytest.mark.parametrize(
    "authority_environment", ["accounting-narrowed-claim"], indirect=True, scope="module"
)
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 120,
            "outstanding": 1,
            "capture_root": True,
            "custody_bytes": 67108864,
            "requests": 1,
        }
    ],
    indirect=True,
)
def test_narrowed_claim_waits_for_own_proof_and_joins_observation_and_settlement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture, journal = base.fixture, e.recovery_journal
    assert journal is not None
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture,
        e.root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    message, permission = request_with_disclosure(
        e,
        accept_seconds=100,
        input_seconds=140,
        complete_seconds=180,
    )
    terms = message["payload"]
    binding = allocation_binding(message)
    allocation = UUID(terms["requestUnitRef"]["allocationId"])
    goal_id = UUID(terms["rootGoalRef"]["goalId"])
    claimant = AllocationClient(
        e.root_settings.public_origin,
        UUID(e.root_settings.instance_id),
        e.provider,
        tls=fixture.tls,
    )
    operator = create_pool(
        fixture.operator_settings().model_copy(update={"name": e.root_settings.database.name}),
        3,
        control=False,
    )
    policies = e.disclosure.policies
    # The shared fixture installed this exact active limits profile. Read its
    # revision without depending on unrelated definition-history records.
    with operator.begin() as connection:
        active = connection.execute(
            text("""
                SELECT a.record FROM control.activation_slots s
                JOIN control.definition_activations a USING(activation_id)
                WHERE s.slot='limits'
            """)
        ).scalar_one()
    original = policies.read(active["definitionRef"])["body"]

    def activate(depth: int, revision: int) -> int:
        profile = {**original, "name": "allocation-limits-" + uuid4().hex, "delegationDepth": depth}
        policies.register("limits", profile, command_id=uuid4())
        return int(
            policies.change(
                "limits",
                definition_reference(profile),
                revision,
                command_id=uuid4(),
            )["revision"]
        )

    try:
        first = claimant.claim(allocation, binding)
        assert first["inheritedLimits"]["delegationDepth"] == 3
        revision = activate(2, active["revision"])
        with operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.allocation_limit_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    -- The storage charge is reserved last, so custody can stop after it.
                    -- Only this transaction can see its own uncommitted allocation change.
                    IF NEW.family='storage_usage' AND EXISTS(
                        SELECT FROM control.recovery_accounting_changes
                        WHERE family='request_allocations' AND terminal_receipt IS NULL
                    ) THEN
                        PERFORM pg_advisory_xact_lock(73203145);
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER allocation_limit_gate
                AFTER INSERT ON control.recovery_accounting_changes
                FOR EACH ROW EXECUTE FUNCTION control.allocation_limit_gate();
            """)
            )
        custody_stopped = False
        try:
            with (
                operator.connect().execution_options(isolation_level="AUTOCOMMIT") as gate,
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                gate.execute(text("SELECT pg_advisory_lock(73203145)"))
                pending = pool.submit(claimant.claim, allocation, binding)
                try:
                    _await_gate(operator, 73203145, pending)
                    journal.stop_custodian()
                    custody_stopped = True
                    assert _gate_waiting(operator, 73203145), (
                        "source SQL gate expired before release"
                    )
                finally:
                    gate.execute(text("SELECT pg_advisory_unlock(73203145)"))
                with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
                    pending.result(timeout=12)
            with operator.begin() as connection:
                new_depth, relay_pending = connection.execute(
                    text("""
                        SELECT (capsule->'after'->'numericLimits'->>'delegationDepth')::int,
                            terminal_receipt IS NULL
                        FROM control.recovery_accounting_changes
                        WHERE family='request_allocations' AND subject=:id
                    """),
                    {"id": allocation},
                ).one()
            assert (new_depth, relay_pending) == (2, True)
            with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
                e.units.allocate(binding)
            with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
                e.units.reconcile(allocation)
            assert _usage(operator, goal_id) == (1, 1, 1)
        finally:
            if custody_stopped:
                journal.start_custodian()

        narrowed = claimant.claim(allocation, binding)
        assert narrowed["inheritedLimits"]["delegationDepth"] == 2
        assert narrowed["revision"] == first["revision"] + 1
        assert narrowed["claimedAt"] == first["claimedAt"]
        revision = activate(3, revision)
        assert claimant.claim(allocation, binding) == narrowed

        e.client.deliver(message, disclosure_receipt=permission)
        actual = decided(e, UUID(terms["requestId"]))
        assert actual["decision"] == "accepted", actual
        observed = e.units.reconcile(allocation)
        assert observed["acceptanceObservation"]["taskRef"] == actual["taskRef"]
        activate(1, revision)
        accepted_limits = claimant.claim(allocation, binding)
        assert accepted_limits["inheritedLimits"]["delegationDepth"] == 1
        assert accepted_limits["revision"] == observed["revision"] + 1

        task_id = UUID(actual["taskRef"]["taskId"])
        owner = WorkerClient(
            e.settings.control_origin,
            UUID(e.settings.instance_id),
            e.policies.session,
            tls=fixture.tls,
        )
        try:
            owner.cancel(task_id, owner.task(task_id)["revision"], command_id=uuid4())
            stopped = wait_cancel(owner, task_id)
        finally:
            owner.close()
        assert stopped["lifecycle"] == "cancelled"
        assert stopped["cancellation"]["state"] == "confirmed"
        settled = e.units.reconcile(allocation)
        assert settled["revision"] == accepted_limits["revision"] + 1
        assert settled["claimedAt"] == first["claimedAt"]
        denied_binding = {**binding, "requestId": str(uuid4()), "operationId": str(uuid4())}
        for _ in range(2):
            with pytest.raises(ServiceFault, match="^conflict$"):
                e.units.allocate(denied_binding)
        assert _usage(operator, goal_id) == (1, 1, 0)
        evidence = read_restore_prefix(journal)
        blocks = [
            entry["record"]["data"]
            for entry in evidence["records"]
            if entry["record"]["data"].get("kind") == "accounting_changed"
            and entry["record"]["data"]["plan"]["operation"] == "goal_request_exhausted"
        ]
        assert len(blocks) == 1
        assert blocks[0]["plan"]["before"]["budget"] == blocks[0]["after"]["budget"]
        assert blocks[0]["after"]["lifecycle"] == "blocked"
        states = [
            entry["record"]["data"]["after"]
            for entry in evidence["records"]
            if entry["record"]["data"].get("kind") == "accounting_changed"
            and entry["record"]["data"]["plan"]["subjectId"] == str(allocation)
        ]
        assert [state["numericLimits"]["delegationDepth"] for state in states] == [2, 1]
        assert [state["phase"] for state in states] == ["claimed", "accepted"]
        assert evidence["checkpoint"]["coverageScopes"] == []
    finally:
        claimant.close()
        operator.dispose()
