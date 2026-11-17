"""Capture issued request units without turning retries into fresh cumulative allowance.

Owner/peer SDK identities are the established authenticated compatibility seam;
network membership still uses genuine HTTPS, service tokens and LiveAuthority.
Process restart is not a claim of recovery after primary database destruction.
"""

from __future__ import annotations

import hashlib
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.database import create_pool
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
from tools.recovery_journal_records_fixture import read_record_page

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
    ("authority_environment", "legacy"),
    [
        ("recoverable-new", False),
        pytest.param(
            "recoverable-legacy",
            True,
            marks=pytest.mark.skipif(
                not os.environ.get("MYCELIAL_RECOVERY_LEGACY_ALLOCATION_IMAGE"),
                reason="requires genuine pre-reconstruction source image",
            ),
        ),
    ],
    indirect=["authority_environment"],
    scope="module",
)
def test_issued_unit_is_independently_captured_and_restart_cannot_refund_allowance(
    allocation_case: AllocationCase,
    legacy: bool,
) -> None:
    """One known issuance/held reservation survives exact replay and blocks a new request."""
    e, goals, owner, peer, _, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # The fixture's default acceptance cap is 15 seconds. Explicit owner
        # activation authorizes this component tracer's 60-second retry window;
        # the new goal must inherit that profile before allocation is attempted.
        limits = reference_limits()
        limits.update(name="accounting-capture-window", version="1", acceptanceSeconds=60)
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
            if not legacy:
                for invalid_name in ("x" * 2049, "invalid\x00control-name"):
                    invalid = {
                        **request,
                        "binding": {
                            **binding,
                            "requestId": str(uuid4()),
                            "capabilityRef": {**binding["capabilityRef"], "name": invalid_name},
                        },
                    }
                    assert allocate_as_producer(
                        journal, source_volume, network_volume, invalid
                    ) == {
                        "error": "invalid_request",
                        "status": 400,
                    }
                assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 0
                assert len(read_record_page(journal, after_sequence=0, limit=64)["records"]) == 1
            response = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                request,
                image=os.environ["MYCELIAL_RECOVERY_LEGACY_ALLOCATION_IMAGE"] if legacy else None,
            )
            assert "error" not in response
            issued = response["allocation"]
            assert response["goal"]["workBudget"]["requestsUsed"] == 1
            assert response["outstanding"] == 1
            assert issued["unitsCharged"] == 1 and issued["state"] == "issued"
            assert issued["acceptanceObservation"] == {"state": "unknown"}
            with e.operator.begin() as connection:
                source_row = dict(
                    connection.execute(
                        text(
                            "SELECT allocation_id,record,reservation_held "
                            "FROM control.request_allocations "
                            "WHERE goal_id=:goal"
                        ),
                        {"goal": goal_id},
                    )
                    .mappings()
                    .one()
                )
                charged = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert source_row["reservation_held"] is True
            assert str(source_row["allocation_id"]) == issued["allocationId"]
            assert source_row["record"] == issued
            signed = read_record_page(journal, after_sequence=0, limit=64)["records"]
            commits = [
                entry["record"]
                for entry in signed
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"]["kind"] == "allocation_issued"
            ]
            assert len(commits) == 1, "missing unique independently committed accounting issuance"
            captured = commits[0]
            assert captured["scopes"] == ["accounting"]
            assert captured["authorityRef"] == {"kind": "agent", "id": e.agent_settings.instance_id}
            assert {item["id"] for item in captured["entities"]} == {
                str(goal_id),
                issued["allocationId"],
            }
            capsule = captured["data"]
            replay = capsule.get("replayFacts")
            if legacy:
                assert replay is None
            else:
                assert isinstance(replay, dict), "committed allocation lacks reconstruction facts"
                assert replay["binding"] == binding
                assert replay["numericLimits"] == {
                    field: issued["inheritedLimits"][field] for field in LIMITS
                }
                assert not {"name", "version", "lastUpdatedAt"} & set(replay["numericLimits"])
                # The source SQL uses its first logical transition clock;
                # this never asserts a PostgreSQL commit time.
                assert response["goal"]["updatedAt"] == issued["issuedAt"]
            assert capsule["goalId"] == str(goal_id)
            assert capsule["allocationId"] == issued["allocationId"]
            for field in ("requestId", "operationId", "requesterAgentId", "recipientAgentId"):
                assert capsule[field] == binding[field]
            assert capsule["bindingSha256"] == hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
            assert capsule["beforeRequestsUsed"] == 0 and capsule["afterRequestsUsed"] == 1
            assert capsule["unitsCharged"] == 1 and capsule["reservationHeld"] is True
            transaction = captured["transactionId"]
            matching = [
                entry["record"]
                for entry in signed
                if entry["record"]["transactionId"] == transaction
            ]
            assert [row["phase"] for row in matching] == ["intent", "commit"]
            assert matching[0]["bindingSha256"] == captured["bindingSha256"]
            journal.restart_custodian()
            # Every helper invocation creates a genuinely new producer process.
            replayed = allocate_as_producer(journal, source_volume, network_volume, request)
            assert replayed["allocation"] == issued
            assert replayed["goal"]["workBudget"]["requestsUsed"] == 1
            assert replayed["outstanding"] == 1
            with e.operator.begin() as connection:
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == charged
                )
                assert (
                    connection.execute(
                        text(
                            "SELECT count(*) FROM control.request_allocations WHERE goal_id=:goal"
                        ),
                        {"goal": goal_id},
                    ).scalar_one()
                    == 1
                )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == signed
            changed = {**request, "binding": {**binding, "requestId": str(uuid4())}}
            exhausted = allocate_as_producer(journal, source_volume, network_volume, changed)
            assert exhausted == {"error": "request_allowance_exhausted", "status": 409}
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
            with e.operator.begin() as connection:
                assert (
                    connection.execute(
                        text(
                            "SELECT reservation_held FROM control.request_allocations "
                            "WHERE allocation_id=:id"
                        ),
                        {"id": UUID(issued["allocationId"])},
                    ).scalar_one()
                    is True
                )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == signed
    finally:
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["accounting-crash"], indirect=True, scope="module"
)
def test_first_allocation_plan_survives_source_crash_before_commit(
    allocation_case: AllocationCase,
) -> None:
    """A killed source cannot refresh first identity/time or spend a request unit twice."""
    e, goals, owner, peer, _, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    operator = None
    gate = None
    gate_key = 73203103
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # The fixture's default acceptance cap is 15 seconds. Explicit owner
        # activation authorizes this component tracer's 60-second retry window;
        # the new goal must inherit that profile before allocation is attempted.
        limits = reference_limits()
        limits.update(name="accounting-capture-window", version="1", acceptanceSeconds=60)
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
                    CREATE FUNCTION control.accounting_commit_gate() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                        PERFORM pg_advisory_xact_lock(73203103);
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER accounting_commit_fault AFTER INSERT
                        ON control.request_allocations FOR EACH ROW
                        EXECUTE FUNCTION control.accounting_commit_gate();
                """)
                )
            before_goal = goals.read(owner, goal_id)
            assert before_goal["workBudget"]["requestsUsed"] == 0
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with allocation_actor(
                journal, source_volume, network_volume, {**request, "gated": True}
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
                        assert actor.process.poll() is None, "source exited before the SQL gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach the precommit issuance gate"
                    signed = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        item["record"]
                        for item in signed
                        if item["record"]["phase"] == "intent"
                        and item["record"]["data"].get("kind") == "allocation_planned"
                        and item["record"]["data"]["inputs"]["goalId"] == str(goal_id)
                    ]
                    assert len(intents) == 1
                    intent = intents[0]
                    assert intent["scopes"] == ["accounting"]
                    plan = intent["data"]["allocationPlan"]
                    assert plan["expiresAt"] == binding["acceptBy"]
                    assert plan["beforeRequestsUsed"] == 0 and plan["afterRequestsUsed"] == 1
                    assert plan["beforeGoalRevision"] == before_goal["revision"]
                    assert plan["unitsCharged"] == 1 and plan["reservationHeld"] is True
                    transaction = intent["transactionId"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                    assert pending["allocationPlan"] == plan
                    # Capture the last committed quota at the observed gate.
                    # Independently committed enrollment/membership metadata is
                    # genuine retained bookkeeping, not a rolled-back issuance.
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
            rolled_back = None
            while time.monotonic() < deadline:
                with operator.begin() as connection:
                    rolled_back = tuple(
                        connection.execute(
                            text(
                                "SELECT NOT EXISTS(SELECT 1 FROM control.request_allocations "
                                "WHERE goal_id=:goal),NOT EXISTS(SELECT 1 FROM "
                                "control.recovery_accounting_outbox "
                                "WHERE transaction_id=:transaction),"
                                "NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"
                            ),
                            {"goal": goal_id, "transaction": UUID(transaction), "pid": blocked},
                        ).one()
                    )
                if rolled_back == (True, True, True):
                    break
                time.sleep(0.02)
            assert rolled_back == (True, True, True), "source issuance rollback was not observed"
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
            retried = allocate_as_producer(journal, source_volume, network_volume, request)
            assert "error" not in retried
            issued = retried["allocation"]
            assert issued["allocationId"] == plan["allocationId"]
            assert (
                issued["issuedAt"] == plan["issuedAt"] and issued["expiresAt"] == plan["expiresAt"]
            )
            assert (
                hashlib.sha256(rfc8785.dumps(issued)).hexdigest() == plan["allocationRecordSha256"]
            )
            assert retried["goal"]["workBudget"]["requestsUsed"] == 1
            assert retried["outstanding"] == 1
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed"
            assert committed["allocationPlan"] == plan
            assert committed["intentReceipt"] == pending["intentReceipt"]
            assert committed["terminalReceipt"]["bindingSha256"] == intent["bindingSha256"]
            final_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            matching = [
                item["record"]
                for item in final_records
                if item["record"]["transactionId"] == transaction
            ]
            assert [row["phase"] for row in matching] == ["intent", "commit"]
            assert matching[0] == intent
            assert matching[1]["data"]["allocationId"] == plan["allocationId"]
            with operator.begin() as connection:
                held = connection.execute(
                    text(
                        "SELECT reservation_held,record FROM control.request_allocations "
                        "WHERE goal_id=:goal"
                    ),
                    {"goal": goal_id},
                ).one()
                assert held.reservation_held is True and held.record == issued
                charged = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert charged[1] == quota[1]
            # A third genuinely new actor is a retry, never a second charge.
            assert (
                allocate_as_producer(journal, source_volume, network_volume, request)["allocation"]
                == issued
            )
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
                    == charged
                )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == final_records
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["accounting-publication-outage"], indirect=True, scope="module"
)
def test_committed_issuance_denies_provider_claim_until_independent_publication(
    allocation_case: AllocationCase,
) -> None:
    """Unknown publication preserves the charged held unit and gates actual provider use."""
    e, goals, owner, peer, provider, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    operator = None
    gate = None
    gate_key = 73203104
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # The fixture's default acceptance cap is 15 seconds. Explicit owner
        # activation authorizes this component tracer's 60-second retry window;
        # the new goal must inherit that profile before allocation is attempted.
        limits = reference_limits()
        limits.update(name="accounting-capture-window", version="1", acceptanceSeconds=60)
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
                    CREATE FUNCTION control.accounting_publish_gate() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                        PERFORM pg_advisory_xact_lock(73203104);
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER accounting_publish_fault AFTER INSERT
                        ON control.request_allocations FOR EACH ROW
                        EXECUTE FUNCTION control.accounting_publish_gate();
                """)
                )
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            released = False
            with allocation_actor(
                journal, source_volume, network_volume, {**request, "gated": True}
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
                        assert actor.process.poll() is None, "source exited before the SQL gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach the precommit issuance gate"
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry["record"]
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["data"].get("kind") == "allocation_planned"
                        and entry["record"]["data"]["inputs"]["goalId"] == str(goal_id)
                    ]
                    assert len(intents) == 1
                    intent = intents[0]
                    transaction = intent["transactionId"]
                    plan = intent["data"]["allocationPlan"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["allocationPlan"] == plan
                    journal.stop_custodian()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                    released = True
                    failed = actor.result()
                    assert failed == {"error": "journal_unavailable", "status": 503}
                finally:
                    if not released:
                        actor.kill()
                        gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            with operator.begin() as connection:
                held = dict(
                    connection.execute(
                        text("SELECT * FROM control.request_allocations WHERE goal_id=:goal"),
                        {"goal": goal_id},
                    )
                    .mappings()
                    .one()
                )
                relay = dict(
                    connection.execute(
                        text(
                            "SELECT * FROM control.recovery_accounting_outbox "
                            "WHERE transaction_id=:id"
                        ),
                        {"id": UUID(transaction)},
                    )
                    .mappings()
                    .one()
                )
                charged = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert held["record"]["allocationId"] == plan["allocationId"]
            assert held["record"]["state"] == "issued"
            assert held["record"]["acceptanceObservation"] == {"state": "unknown"}
            assert held["reservation_held"] is True
            assert relay["terminal_receipt"] is None
            assert relay["issuance_plan"] == plan
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
            claim_request = {
                **request,
                "operation": "claim",
                "allocationId": plan["allocationId"],
                "providerIdentity": {
                    "principalId": str(provider.principal_id),
                    "receiverId": str(provider.receiver_id),
                    "tokenId": provider.token_id,
                    "proofId": provider.proof_id,
                },
            }
            denied = allocate_as_producer(journal, source_volume, network_volume, claim_request)
            assert denied == {"error": "journal_capture_pending", "status": 503}
            with operator.begin() as connection:
                assert (
                    dict(
                        connection.execute(
                            text("SELECT * FROM control.request_allocations WHERE goal_id=:goal"),
                            {"goal": goal_id},
                        )
                        .mappings()
                        .one()
                    )
                    == held
                )
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == charged
                )
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 1
            journal.start_custodian()
            resumed = allocate_as_producer(journal, source_volume, network_volume, request)
            assert "error" not in resumed
            assert resumed["allocation"] == held["record"]
            assert resumed["outstanding"] == 1
            assert resumed["goal"]["workBudget"]["requestsUsed"] == 1
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed" and committed["allocationPlan"] == plan
            assert committed["intentReceipt"] == pending["intentReceipt"]
            assert committed["terminalReceipt"]["bindingSha256"] == intent["bindingSha256"]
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
                    == charged
                )
                assert (
                    connection.execute(
                        text(
                            "SELECT count(*) FROM control.request_allocations WHERE goal_id=:goal"
                        ),
                        {"goal": goal_id},
                    ).scalar_one()
                    == 1
                )
            claimed = allocate_as_producer(journal, source_volume, network_volume, claim_request)
            assert "error" not in claimed
            assert claimed["allocation"]["state"] == "claimed"
            assert claimed["allocation"]["claimedByAgentId"] == binding["recipientAgentId"]
            assert claimed["allocation"]["acceptanceObservation"] == {"state": "unknown"}
            assert (
                claimed["outstanding"] == 1 and claimed["goal"]["workBudget"]["requestsUsed"] == 1
            )
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text(
                            "SELECT reservation_held FROM control.request_allocations "
                            "WHERE allocation_id=:id"
                        ),
                        {"id": UUID(plan["allocationId"])},
                    ).scalar_one()
                    is True
                )
            final = read_record_page(journal, after_sequence=0, limit=64)["records"]
            claim_commits = [
                entry["record"]
                for entry in final
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "allocation_claimed"
                and entry["record"]["data"]["allocationId"] == plan["allocationId"]
            ]
            # First new-evidence assertion: the current provider claim succeeds
            # locally but has no independently committed claim transition.
            assert len(claim_commits) == 1, "missing unique independently committed provider claim"
            claim_commit = claim_commits[0]
            claim_capsule = claim_commit["data"]
            assert claim_commit["scopes"] == ["accounting"]
            assert claim_commit["entities"] == [
                {"family": "goals", "id": str(goal_id)},
                {"family": "request_allocations", "id": plan["allocationId"]},
            ]
            assert claim_capsule["goalId"] == str(goal_id)
            assert claim_capsule["allocationId"] == plan["allocationId"]
            assert (
                claim_capsule["bindingSha256"] == hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
            )
            assert claim_capsule["claimedByAgentId"] == binding["recipientAgentId"]
            assert claim_capsule["claimedAt"] == claimed["allocation"]["claimedAt"]
            assert claim_capsule["reservationHeld"] is True
            assert claim_capsule["unitsCharged"] == claim_capsule["minimumRequestsUsed"] == 1
            claim_intents = [
                entry
                for entry in final
                if entry["record"]["phase"] == "intent"
                and entry["record"]["transactionId"] == claim_commit["transactionId"]
            ]
            assert len(claim_intents) == 1
            claim_intent = claim_intents[0]["record"]
            assert claim_intent["sequence"] < claim_commit["sequence"]
            assert claim_intent["scopes"] == claim_commit["scopes"]
            assert claim_intent["entities"] == claim_commit["entities"]
            assert claim_intent["bindingSha256"] == claim_commit["bindingSha256"]
            assert claim_capsule["intentHash"] == claim_intents[0]["recordHash"]
            assert claim_intent["data"]["kind"] == "allocation_claim_planned"
            assert claim_intent["data"]["claim"] == {**claim_capsule, "intentHash": "0" * 64}
            with operator.begin() as connection:
                claim_charged = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            journal.restart_custodian()
            retried_claim = allocate_as_producer(
                journal, source_volume, network_volume, claim_request
            )
            assert "error" not in retried_claim
            assert retried_claim["allocation"] == claimed["allocation"]
            assert retried_claim["allocation"]["claimedAt"] == claim_capsule["claimedAt"]
            assert retried_claim["goal"]["workBudget"]["requestsUsed"] == 1
            assert retried_claim["outstanding"] == 1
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
                    == claim_charged
                )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == final
            captured = [
                entry["record"]
                for entry in final
                if entry["record"]["transactionId"] == transaction
            ]
            assert [entry["phase"] for entry in captured] == ["intent", "commit"]
            assert captured[0] == intent
            assert captured[1]["data"]["allocationId"] == plan["allocationId"]
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["accounting-expiry"], indirect=True, scope="module"
)
def test_elapsed_unclaimed_allocation_closes_slot_without_refunding_spent_unit(
    allocation_case: AllocationCase,
) -> None:
    """Expired unclaimed capacity can be reused while both request units remain spent."""
    e, goals, owner, peer, _, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # The fixture's default acceptance cap is 15 seconds. Explicit owner
        # activation authorizes this component tracer's 60-second retry window;
        # the new goal must inherit that profile before allocation is attempted.
        limits = reference_limits()
        limits.update(
            name="accounting-capture-window",
            version="1",
            acceptanceSeconds=60,
            rootOutstandingLimit=1,
        )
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
                    "requestLimit": 2,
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
            # Start the short acceptance window after source credential/profile
            # provisioning; the second request gets its own legitimate deadline.
            binding["acceptBy"] = (
                (datetime.now(UTC) + timedelta(seconds=8)).isoformat().replace("+00:00", "Z")
            )
            first_response = allocate_as_producer(journal, source_volume, network_volume, request)
            assert "error" not in first_response
            first = first_response["allocation"]
            assert first_response["goal"]["workBudget"]["requestsUsed"] == 1
            assert first_response["outstanding"] == 1
            assert first["state"] == "issued"
            assert first["acceptanceObservation"] == {"state": "unknown"}
            with e.operator.begin() as connection:
                assert (
                    connection.execute(
                        text(
                            "SELECT reservation_held FROM control.request_allocations "
                            "WHERE allocation_id=:id"
                        ),
                        {"id": UUID(first["allocationId"])},
                    ).scalar_one()
                    is True
                )
            deadline = time.monotonic() + 12
            elapsed = False
            while time.monotonic() < deadline:
                with e.operator.begin() as connection:
                    elapsed = connection.execute(
                        text("SELECT clock_timestamp()>=CAST(:expires AS timestamptz)"),
                        {"expires": first["expiresAt"]},
                    ).scalar_one()
                if elapsed:
                    break
                time.sleep(0.02)
            assert elapsed, "the original allocation acceptance deadline did not elapse"
            second_binding = {
                **binding,
                "requestId": str(uuid4()),
                "operationId": str(uuid4()),
                "acceptBy": (datetime.now(UTC) + timedelta(seconds=60))
                .isoformat()
                .replace("+00:00", "Z"),
            }
            second_response = allocate_as_producer(
                journal, source_volume, network_volume, {**request, "binding": second_binding}
            )
            # This is the behavioral boundary: the current capture path returns
            # rate_limited429 because it still counts the expired unclaimed slot.
            assert "error" not in second_response
            second = second_response["allocation"]
            assert second["allocationId"] != first["allocationId"]
            assert second_response["goal"]["workBudget"]["requestsUsed"] == 2
            assert second_response["outstanding"] == 1
            assert second["state"] == "issued" and second["unitsCharged"] == 1
            with e.operator.begin() as connection:
                rows = (
                    connection.execute(
                        text(
                            "SELECT allocation_id,record,reservation_held "
                            "FROM control.request_allocations "
                            "WHERE goal_id=:goal"
                        ),
                        {"goal": goal_id},
                    )
                    .mappings()
                    .all()
                )
            assert len(rows) == 2
            by_id = {str(row["allocation_id"]): row for row in rows}
            closed = by_id[first["allocationId"]]
            assert closed["reservation_held"] is False
            assert closed["record"]["allocationId"] == first["allocationId"]
            assert closed["record"]["binding"] == first["binding"]
            assert closed["record"]["issuedAt"] == first["issuedAt"]
            assert closed["record"]["unitsCharged"] == 1
            assert closed["record"]["state"] == "issued"
            assert closed["record"]["acceptanceObservation"] == {"state": "unknown"}
            assert closed["record"]["closeReason"] == "acceptance_elapsed"
            assert datetime.fromisoformat(
                closed["record"]["claimClosedAt"]
            ) >= datetime.fromisoformat(first["expiresAt"])
            assert by_id[second["allocationId"]]["reservation_held"] is True
            assert goals.read(owner, goal_id)["workBudget"]["requestsUsed"] == 2
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            commits = [entry["record"] for entry in records if entry["record"]["phase"] == "commit"]
            issues = [entry for entry in commits if entry["data"]["kind"] == "allocation_issued"]
            closures = [
                entry for entry in commits if entry["data"]["kind"] == "allocation_claim_closed"
            ]
            assert len(issues) == 2 and len(closures) == 1
            assert {entry["data"]["allocationId"] for entry in issues} == {
                first["allocationId"],
                second["allocationId"],
            }
            closure = closures[0]
            assert closure["scopes"] == ["accounting"]
            assert closure["data"]["allocationId"] == first["allocationId"]
            assert closure["data"]["goalId"] == str(goal_id)
            assert closure["data"]["reason"] == "acceptance_elapsed"
            assert closure["data"]["reservationHeld"] is False
            original_issue = next(
                entry for entry in issues if entry["data"]["allocationId"] == first["allocationId"]
            )
            assert original_issue["sequence"] < closure["sequence"]
            closure_records = [
                entry["record"]
                for entry in records
                if entry["record"]["transactionId"] == closure["transactionId"]
            ]
            assert [entry["phase"] for entry in closure_records] == ["intent", "commit"]
    finally:
        journal.close()
