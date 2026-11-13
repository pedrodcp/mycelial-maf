"""Capture provider observations before they can release a held request reservation.

The installed authenticated peer SDK is the approved compatibility seam. Actual
membership still uses TLS, service tokens and LiveAuthority; source interruption
is not a claim of recovery after destruction of its primary database.
"""

from __future__ import annotations

import hashlib
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.database import create_pool
from mycelial.services.planning import PlanningStore
from mycelial.services.policy import PolicyStore
from tests.integration.test_goals_postgres import (
    AllocationCase,
    allocation_case,
    authority_environment,
    request_binding,
)
from tools.recovery_accounting_fixture import (
    allocate_as_producer,
    allocation_actor,
    source_network_profile,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix

__all__ = ["allocation_case", "authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed allocation SDK, real online network and independent custody",
    ),
]


@pytest.mark.parametrize(
    "authority_environment", ["accounting-observation-crash"], indirect=True, scope="module"
)
def test_first_provider_observation_survives_precommit_crash_without_refunding_unit(
    allocation_case: AllocationCase,
) -> None:
    """A declined decision releases one slot only after its independent terminal exists."""
    e, goals, owner, peer, provider, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    operator = None
    gate = None
    gate_key = 73203106
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # Activate a legitimate retry window before creating this finite goal.
        limits = reference_limits()
        limits.update(name="observation-capture-window", version="1", acceptanceSeconds=60)
        policies = PolicyStore(goals.store)
        policies.register(
            owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "limits", "body": limits})
        )
        with e.operator.begin() as connection:
            revision = connection.execute(
                text("SELECT revision FROM control.activation_slots WHERE slot='limits'")
            ).scalar_one_or_none()
        policies.change(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "limits",
                    "definitionRef": definition_reference(limits),
                    "expectedRevision": revision or 0,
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
                    "goalTypeRef": previous["goalTypeRef"],
                    "requestLimit": 1,
                    "deadline": (datetime.now(UTC) + timedelta(minutes=3))
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
            ),
        )
        goal_id = UUID(goal["goalRef"]["goalId"])
        binding = request_binding(e, goal)
        binding["acceptBy"] = (
            (datetime.now(UTC) + timedelta(seconds=60)).isoformat().replace("+00:00", "Z")
        )
        request = {
            "binding": binding,
            "ownerIdentity": {
                "principalId": str(owner.principal_id),
                "receiverId": str(owner.receiver_id),
                "tokenId": owner.token_id,
                "proofId": owner.proof_id,
            },
            "peerIdentity": {
                "principalId": str(peer.principal_id),
                "receiverId": str(peer.receiver_id),
                "tokenId": peer.token_id,
                "proofId": peer.proof_id,
            },
            "providerIdentity": {
                "principalId": str(provider.principal_id),
                "receiverId": str(provider.receiver_id),
                "tokenId": provider.token_id,
                "proofId": provider.proof_id,
            },
        }
        with (
            source_profile(journal, e.agent_settings) as source_volume,
            source_network_profile(
                journal,
                e.gate.session,
                network_origin=e.gate.network.origin,
                issuer=e.gate.issuer,
                principal=e.gate.principal,
                ca_file=Path(e.agent_settings.database.ca_file),
            ) as network_volume,
        ):
            issued = allocate_as_producer(journal, source_volume, network_volume, request)
            assert "error" not in issued
            allocation = UUID(issued["allocation"]["allocationId"])
            claim = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {**request, "operation": "claim", "allocationId": str(allocation)},
            )
            assert "error" not in claim
            assert claim["allocation"]["state"] == "claimed"
            assert claim["allocation"]["acceptanceObservation"] == {"state": "unknown"}
            assert claim["outstanding"] == claim["goal"]["workBudget"]["requestsUsed"] == 1
            before_record = claim["allocation"]
            before_goal = claim["goal"]
            observation = {
                "state": "declined",
                "reportedByAgentId": binding["recipientAgentId"],
                "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            }
            observed_request = {
                **request,
                "operation": "observe_acceptance",
                "allocationId": str(allocation),
                "observation": observation,
            }
            operator = create_pool(
                e.fixture.operator_settings().model_copy(
                    update={"name": e.agent_settings.database.name}
                ),
                3,
                control=False,
            )
            with operator.begin() as connection:
                connection.execute(
                    text("""
                    CREATE FUNCTION control.allocation_observation_commit_gate() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                        IF OLD.record->'acceptanceObservation' = '{"state":"unknown"}'::jsonb
                            AND NEW.record->'acceptanceObservation'->>'state' = 'declined' THEN
                            PERFORM pg_advisory_xact_lock(73203106);
                        END IF;
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER allocation_observation_commit_fault AFTER UPDATE
                        ON control.request_allocations FOR EACH ROW
                        EXECUTE FUNCTION control.allocation_observation_commit_gate();
                """)
                )
                before_row = dict(
                    connection.execute(
                        text("SELECT * FROM control.request_allocations WHERE allocation_id=:id"),
                        {"id": allocation},
                    )
                    .mappings()
                    .one()
                )
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with allocation_actor(
                journal, source_volume, network_volume, {**observed_request, "gated": True}
            ) as actor:
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l "
                                    "JOIN pg_stat_activity a ON a.pid=l.pid "
                                    "WHERE l.locktype='advisory' AND l.objid=:key "
                                    "AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": e.agent_settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, "source exited before observation gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach observation precommit gate"
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry["record"]
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["data"].get("kind") == "allocation_observation_planned"
                        and entry["record"]["data"]["observation"]["allocationId"]
                        == str(allocation)
                    ]
                    # First new-feature assertion: the real acceptance SQL is
                    # pending, so its release plan must already exist independently.
                    assert len(intents) == 1, "missing independently durable provider observation"
                    intent = intents[0]
                    plan = intent["data"]["observation"]
                    assert intent["scopes"] == ["accounting"]
                    assert plan["goalId"] == str(goal_id)
                    assert plan["acceptanceObservation"] == observation
                    assert plan["beforeAllocationRevision"] == before_record["revision"]
                    assert plan["afterAllocationRevision"] == before_record["revision"] + 1
                    assert (
                        plan["beforeRecordSha256"]
                        == hashlib.sha256(rfc8785.dumps(before_record)).hexdigest()
                    )
                    assert (
                        plan["bindingSha256"] == hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
                    )
                    assert plan["reservationHeld"] is False and plan["continuationOpen"] is False
                    assert plan["minimumRequestsUsed"] == plan["unitsCharged"] == 1
                    transaction = intent["transactionId"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                    assert pending["observation"] == plan
                    with operator.begin() as connection:
                        quota = tuple(
                            connection.execute(
                                text(
                                    "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                    "WHERE singleton"
                                )
                            ).one()
                        )
                finally:
                    actor.kill()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            deadline = time.monotonic() + 5
            rollback_observed = False
            while time.monotonic() < deadline:
                with operator.begin() as connection:
                    current = dict(
                        connection.execute(
                            text(
                                "SELECT * FROM control.request_allocations WHERE allocation_id=:id"
                            ),
                            {"id": allocation},
                        )
                        .mappings()
                        .one()
                    )
                    backend_gone = connection.execute(
                        text("SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"),
                        {"pid": blocked},
                    ).scalar_one()
                if current == before_row and backend_gone:
                    rollback_observed = True
                    break
                time.sleep(0.02)
            assert rollback_observed, "source observation rollback was not observed"
            assert goals.read(owner, goal_id) == before_goal
            with operator.begin() as connection:
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            # Reserve a real planning attempt through its owner SDK. The bounded
            # fixture below restores its earlier uncertain control records with
            # private plan/input/request bodies unavailable. Missing bodies must
            # never authorize release of a previously dispatched operation.
            # This legitimate plan-budget charge follows the earlier whole-goal
            # rollback comparison; cumulative request usage remains one.
            run = PlanningStore(goals).begin(owner, goal_id)
            operation = UUID(binding["operationId"])
            action, claim_id, artifact = uuid4(), uuid4(), uuid4()
            step_id = "retained-uncertain-step"
            now = datetime.now(UTC)
            search = {
                "state": "unfulfilled",
                "principalId": str(peer.principal_id),
                "actionId": str(action),
                "candidateCount": 1,
                "requestCount": 1,
                "triedProviders": [binding["recipientAgentId"]],
                "attemptsUsed": 1,
                "startedAt": now.isoformat().replace("+00:00", "Z"),
                "acceptBy": binding["acceptBy"],
                "inputDueBy": binding["completeBy"],
                "completeBy": binding["completeBy"],
            }
            uncertain_attempt: dict[str, Any] = {
                "state": "uncertain",
                "claimId": str(claim_id),
                "dispatchedAt": now.isoformat().replace("+00:00", "Z"),
                "attemptCharged": True,
            }
            with operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.plan_runs SET state='active' WHERE attempt_id=:id"),
                    {"id": run["attempt_id"]},
                )
                connection.execute(
                    text(
                        "INSERT INTO control.plan_steps "
                        "(attempt_id,step_id,operation_id,artifact_id,started_at,accept_by,"
                        "input_due_by,complete_by,released) "
                        "VALUES(:attempt,:step,:operation,:artifact,:started,:accept,"
                        ":complete,:complete,false)"
                    ),
                    {
                        "attempt": run["attempt_id"],
                        "step": step_id,
                        "operation": operation,
                        "artifact": artifact,
                        "started": now,
                        "accept": datetime.fromisoformat(binding["acceptBy"]),
                        "complete": datetime.fromisoformat(binding["completeBy"]),
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO control.work_searches "
                        "(goal_id,operation_id,scope_id,artifact_id,name,record) "
                        "VALUES(:goal,:operation,:operation,:artifact,'echo',"
                        "CAST(:record AS jsonb))"
                    ),
                    {
                        "goal": goal_id,
                        "operation": operation,
                        "artifact": artifact,
                        "record": rfc8785.dumps(search).decode(),
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO control.work_attempts "
                        "(action_id,goal_id,operation_id,provider_id,request_id,record,"
                        "created_at,history_delete_by) "
                        "VALUES(:action,:goal,:operation,:provider,:request,CAST(:record AS jsonb),"
                        ":created,:history)"
                    ),
                    {
                        "action": action,
                        "goal": goal_id,
                        "operation": operation,
                        "provider": UUID(binding["recipientAgentId"]),
                        "request": UUID(binding["requestId"]),
                        "record": rfc8785.dumps(uncertain_attempt).decode(),
                        "created": now,
                        "history": now + timedelta(minutes=10),
                    },
                )
                # Reserve a conservative finite control envelope for these
                # synthetic retained rows; no payload or execution grant is added.
                connection.execute(
                    text(
                        "UPDATE control.storage_usage SET control_bytes=control_bytes+32768 "
                        "WHERE singleton"
                    )
                )
            planner_request = {
                **request,
                "operation": "abandon_step",
                "attemptId": str(run["attempt_id"]),
                "stepId": step_id,
            }
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with allocation_actor(
                journal, source_volume, network_volume, {**observed_request, "gated": True}
            ) as actor:
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l "
                                    "JOIN pg_stat_activity a ON a.pid=l.pid "
                                    "WHERE l.locktype='advisory' AND l.objid=:key "
                                    "AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": e.agent_settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, "source exited before retry gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach retry observation gate"
                    assert (
                        journal.sdk("transaction", role="reader", transactionId=transaction)
                        == pending
                    )
                    journal.stop_custodian()
                finally:
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                unavailable = actor.result()
            assert unavailable == {"error": "journal_unavailable", "status": 503}
            with operator.begin() as connection:
                locally_committed = (
                    connection.execute(
                        text(
                            "SELECT a.record,a.reservation_held,a.continuation_open,"
                            "o.observation,o.terminal_receipt FROM control.request_allocations a "
                            "JOIN control.recovery_allocation_observations o USING(allocation_id) "
                            "WHERE a.allocation_id=:id"
                        ),
                        {"id": allocation},
                    )
                    .mappings()
                    .one()
                )
            assert locally_committed["record"]["acceptanceObservation"] == observation
            assert locally_committed["reservation_held"] is False
            assert locally_committed["continuation_open"] is False
            assert locally_committed["observation"] == plan
            assert locally_committed["terminal_receipt"] is None
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
            denied_outstanding = allocate_as_producer(
                journal, source_volume, network_volume, {**request, "operation": "outstanding"}
            )
            assert denied_outstanding == {"error": "journal_capture_pending", "status": 503}
            denied_claim = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {**request, "operation": "claim", "allocationId": str(allocation)},
            )
            assert denied_claim == {"error": "journal_capture_pending", "status": 503}
            fresh = datetime.now(UTC)
            fresh_binding = {
                **binding,
                "requestId": str(uuid4()),
                "acceptBy": (fresh + timedelta(seconds=15)).isoformat().replace("+00:00", "Z"),
                "completeBy": (fresh + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
            }
            denied_admission = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {**request, "binding": fresh_binding},
            )
            assert denied_admission == {"error": "journal_capture_pending", "status": 503}
            denied_planner = allocate_as_producer(
                journal, source_volume, network_volume, planner_request
            )
            # First planner feature assertion uses the public command's own
            # result. An erroneous release must not be hidden by a later read.
            assert denied_planner in (
                {"error": "execution_uncertain", "status": 409},
                {"error": "journal_capture_pending", "status": 503},
            ), "planner released a step before its observation had independent terminal custody"
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text(
                            "SELECT released FROM control.plan_steps "
                            "WHERE attempt_id=:id AND step_id=:step"
                        ),
                        {"id": run["attempt_id"], "step": step_id},
                    ).scalar_one()
                    is False
                )
            journal.start_custodian()
            completed = allocate_as_producer(
                journal, source_volume, network_volume, observed_request
            )
            assert "error" not in completed
            observed = completed["allocation"]
            assert observed == {
                **before_record,
                "acceptanceObservation": observation,
                "revision": before_record["revision"] + 1,
            }
            assert hashlib.sha256(rfc8785.dumps(observed)).hexdigest() == plan["afterRecordSha256"]
            assert completed["outstanding"] == 0
            assert completed["goal"]["workBudget"]["requestsUsed"] == 1
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed" and committed["observation"] == plan
            assert committed["intentReceipt"] == pending["intentReceipt"]
            assert committed["terminalReceipt"]["bindingSha256"] == intent["bindingSha256"]
            with operator.begin() as connection:
                released = connection.execute(
                    text(
                        "SELECT reservation_held,continuation_open "
                        "FROM control.request_allocations WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).one()
                final_quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert tuple(released) == (False, False)
            abandoned = allocate_as_producer(
                journal, source_volume, network_volume, planner_request
            )
            assert abandoned == {"abandoned": True}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text(
                            "SELECT released FROM control.plan_steps "
                            "WHERE attempt_id=:id AND step_id=:step"
                        ),
                        {"id": run["attempt_id"], "step": step_id},
                    ).scalar_one()
                    is True
                )
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
            final_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            matching = [
                entry["record"]
                for entry in final_records
                if entry["record"]["transactionId"] == transaction
            ]
            assert [record["phase"] for record in matching] == ["intent", "commit"]
            assert matching[0] == intent
            assert matching[1]["data"] == {
                **plan,
                "intentHash": pending["intentReceipt"]["recordHash"],
            }
            replay = read_restore_prefix(journal)
            assert replay["records"] == final_records
            checkpoint = replay["checkpoint"]
            assert checkpoint["headSequence"] == checkpoint["completeThrough"] == len(final_records)
            assert checkpoint["headHash"] == final_records[-1]["recordHash"]
            assert checkpoint["unresolvedCount"] == 0 and checkpoint["coverageScopes"] == []
            assert checkpoint["baselineHash"] is checkpoint["stateRoot"] is None
            journal.restart_custodian()
            retried = allocate_as_producer(journal, source_volume, network_volume, observed_request)
            assert retried == completed
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == final_records
            with operator.begin() as connection:
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == final_quota
                )
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        journal.close()
