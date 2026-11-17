"""Reconcile a genuine provider withdrawal without refunding its captured request unit.

Incoming SDK identities use the approved installed compatibility harness. Both
membership and provider queries use real TLS/service-token/DPoP clients and
separate source-owned credentials; no provider observation is fabricated.
"""

from __future__ import annotations

import hashlib
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from tests.integration.test_goals_postgres import request_binding
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.recovery_accounting_fixture import allocate_as_producer, source_network_profile
from tools.recovery_allocation_reconciliation_fixture import (
    reconcile_as_producer,
    source_reconciliation_profile,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RECONCILIATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real provider/work SDK, live membership, TLS PG and independent custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "outstanding": 8}], indirect=True
)
def test_live_withdrawal_reconciliation_captures_original_provider_decision_without_refund(
    work_environment: WorkEnvironment,
) -> None:
    """One genuine withdrawal closes held capacity only after independent source custody."""
    e = work_environment
    base, goals, owner, peer, provider, goal = e.disclosure.case
    journal = RecoveryJournalFixture.start(authority_id=e.root_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        goal_id = UUID(goal["goalRef"]["goalId"])
        binding = request_binding(base, goal)
        binding["capabilityRef"] = e.contract.publication()["contractRef"]
        binding["acceptBy"] = (
            (datetime.now(UTC) + timedelta(seconds=45)).isoformat().replace("+00:00", "Z")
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
            source_profile(journal, e.root_settings) as source_volume,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(e.root_settings.database.ca_file),
            ) as network_volume,
            source_reconciliation_profile(journal, e.root_settings) as peer_volume,
        ):
            issued = allocate_as_producer(journal, source_volume, network_volume, request)
            assert "error" not in issued
            allocation = UUID(issued["allocation"]["allocationId"])
            claimed = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {**request, "operation": "claim", "allocationId": str(allocation)},
            )
            assert "error" not in claimed
            before = claimed["allocation"]
            assert before["state"] == "claimed" and before["acceptanceObservation"] == {
                "state": "unknown"
            }
            assert claimed["goal"]["workBudget"]["requestsUsed"] == claimed["outstanding"] == 1
            reconcile_request = {
                "operation": "reconcile",
                "allocationId": str(allocation),
                "peerIdentity": request["peerIdentity"],
            }
            inspect_request = {
                "operation": "inspect",
                "goalId": str(goal_id),
                "ownerIdentity": request["ownerIdentity"],
            }
            before_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            denied = reconcile_as_producer(
                journal,
                source_volume,
                network_volume,
                peer_volume,
                {**reconcile_request, "peerIdentity": request["ownerIdentity"]},
            )
            assert denied == {"error": "forbidden", "status": 403}
            # No request has reached this provider yet. Its absence must not
            # become a negative decision, a released slot or a journal terminal.
            unknown = reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, reconcile_request
            )
            assert "error" in unknown
            still_held = reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, inspect_request
            )
            assert still_held == {"goal": claimed["goal"], "outstanding": 1}
            assert (
                read_record_page(journal, after_sequence=0, limit=64)["records"] == before_records
            )
            # The actual addressed provider commits a withdrawal tombstone, using
            # its existing authenticated message API. No original request or
            # fabricated task/provider reply is needed to establish this fact.
            withdrawal = {
                "protocolVersion": "1",
                "kind": "work.withdraw",
                "messageId": str(uuid4()),
                "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "networkId": e.settings.network_id,
                "senderAgentId": e.root_settings.instance_id,
                "recipientAgentId": e.settings.instance_id,
                "payload": {"requestId": binding["requestId"]},
            }
            receipt = e.client.deliver(withdrawal)
            assert receipt["state"] == "recorded"
            assert e.client.deliver(withdrawal) == receipt
            provider_decision = e.client.request(UUID(binding["requestId"]))
            assert provider_decision["decision"] == "withdrawn"
            assert provider_decision["providerAgentId"] == e.settings.instance_id
            assert provider_decision["requesterAgentId"] == e.root_settings.instance_id
            assert "taskRef" not in provider_decision
            observation = {
                "state": "withdrawn",
                "reportedByAgentId": e.settings.instance_id,
                "observedAt": provider_decision["decidedAt"],
            }
            reconciled = reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, reconcile_request
            )
            # First new-feature assertion: the confirmed real provider fact must
            # be reconcilable at an enrolled source. Current source explicitly
            # rejects this SDK path before it can query/capture the provider.
            assert "error" not in reconciled, "captured source cannot reconcile a live withdrawal"
            expected = {
                **before,
                "acceptanceObservation": observation,
                "revision": before["revision"] + 1,
            }
            assert reconciled == {"allocation": expected}
            inspected = reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, inspect_request
            )
            assert "error" not in inspected and inspected["outstanding"] == 0
            assert inspected["goal"]["workBudget"]["requestsUsed"] == 1
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            commits = [
                entry["record"]
                for entry in records
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "allocation_observed"
                and entry["record"]["data"]["allocationId"] == str(allocation)
            ]
            assert len(commits) == 1
            commit = commits[0]
            capsule = commit["data"]
            assert capsule["acceptanceObservation"] == observation
            assert capsule["goalId"] == str(goal_id)
            assert capsule["bindingSha256"] == hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
            assert (
                capsule["beforeRecordSha256"] == hashlib.sha256(rfc8785.dumps(before)).hexdigest()
            )
            assert (
                capsule["afterRecordSha256"] == hashlib.sha256(rfc8785.dumps(expected)).hexdigest()
            )
            assert capsule["beforeAllocationRevision"] == before["revision"]
            assert capsule["afterAllocationRevision"] == expected["revision"]
            assert capsule["minimumRequestsUsed"] == capsule["unitsCharged"] == 1
            assert capsule["reservationHeld"] is False and capsule["continuationOpen"] is False
            matching = [
                entry
                for entry in records
                if entry["record"]["transactionId"] == commit["transactionId"]
            ]
            assert [entry["record"]["phase"] for entry in matching] == ["intent", "commit"]
            intent = matching[0]["record"]
            assert intent["data"]["kind"] == "allocation_observation_planned"
            assert intent["data"]["observation"] == {**capsule, "intentHash": "0" * 64}
            assert capsule["intentHash"] == matching[0]["recordHash"]
            state = journal.sdk("transaction", role="reader", transactionId=commit["transactionId"])
            assert state["state"] == "committed"
            assert state["observation"] == intent["data"]["observation"]
            assert state["terminalReceipt"]["recordHash"] == matching[1]["recordHash"]
            with base.operator.begin() as connection:
                held = connection.execute(
                    text(
                        "SELECT reservation_held,continuation_open "
                        "FROM control.request_allocations WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).one()
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes "
                            "FROM control.storage_usage WHERE singleton"
                        )
                    ).one()
                )
            assert tuple(held) == (False, False)
            replay = read_restore_prefix(journal)
            assert replay["records"] == records
            checkpoint = replay["checkpoint"]
            assert checkpoint["headSequence"] == checkpoint["completeThrough"] == len(records)
            assert checkpoint["headHash"] == records[-1]["recordHash"]
            assert checkpoint["unresolvedCount"] == 0 and checkpoint["coverageScopes"] == []
            assert checkpoint["baselineHash"] is checkpoint["stateRoot"] is None
            journal.restart_custodian()
            retried = reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, reconcile_request
            )
            assert retried == reconciled
            assert e.client.request(UUID(binding["requestId"])) == provider_decision
            assert (
                reconcile_as_producer(
                    journal, source_volume, network_volume, peer_volume, inspect_request
                )
                == inspected
            )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
            with base.operator.begin() as connection:
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes "
                                "FROM control.storage_usage WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
    finally:
        journal.close()
