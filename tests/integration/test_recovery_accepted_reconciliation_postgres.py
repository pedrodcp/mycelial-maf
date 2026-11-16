"""Retain a genuine live accepted-task observation without inferring settlement."""

from __future__ import annotations

import hashlib
import os
import platform
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_allocation_reconciliation_fixture import (
    reconcile_as_producer,
    source_reconciliation_profile,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_records_fixture import read_record_page

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCEPTED_RECONCILIATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real captured root HTTPS, provider/disclosure, membership and custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "outstanding": 1, "capture_root": True}],
    indirect=True,
)
def test_live_acceptance_is_independently_retained_without_releasing_held_work(
    work_environment: WorkEnvironment,
) -> None:
    """An actual accepted waiting task remains charged and held across capture/restart."""
    e = work_environment
    base, goals, owner, peer, _, goal = e.disclosure.case
    journal = e.recovery_journal
    assert journal is not None
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    delivered = e.client.deliver(message, disclosure_receipt=permission)
    assert delivered["state"] == "recorded"
    request_id = UUID(message["payload"]["requestId"])
    decision = decided(e, request_id)
    assert decision["decision"] == "accepted", decision
    view = e.client.task(UUID(decision["taskRef"]["taskId"]))
    assert view["lifecycle"] == "open"
    assert view["cancellation"]["state"] == "none"
    assert view["executionObservation"]["state"] == "not_started"
    assert "input_missing" in view["waitReasons"]
    allocation = UUID(message["payload"]["requestUnitRef"]["allocationId"])
    with base.operator.begin() as connection:
        before = connection.execute(
            text("SELECT record FROM control.request_allocations WHERE allocation_id=:id"),
            {"id": allocation},
        ).scalar_one()
    assert before["state"] == "claimed"
    assert before["acceptanceObservation"] == {"state": "unknown"}
    identity = {
        "principalId": str(peer.principal_id),
        "receiverId": str(peer.receiver_id),
        "tokenId": peer.token_id,
        "proofId": peer.proof_id,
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
        request = {
            "operation": "reconcile",
            "allocationId": str(allocation),
            "peerIdentity": identity,
        }
        denied_owner = reconcile_as_producer(
            journal,
            source_volume,
            network_volume,
            peer_volume,
            {
                **request,
                "peerIdentity": {
                    "principalId": str(owner.principal_id),
                    "receiverId": str(owner.receiver_id),
                    "tokenId": owner.token_id,
                    "proofId": owner.proof_id,
                },
            },
        )
        assert denied_owner == {"error": "forbidden", "status": 403}
        interrupted = reconcile_as_producer(
            journal,
            source_volume,
            network_volume,
            peer_volume,
            {**request, "interruptAfterTerminal": True},
        )
        assert interrupted == {"interruptedAfterTerminal": True, "allocationId": str(allocation)}
        with base.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT terminal_receipt IS NULL FROM "
                        "control.recovery_allocation_observations WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).scalar_one()
                is True
            )
        committed_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        committed = [
            entry
            for entry in committed_records
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("kind") == "allocation_observed"
            and entry["record"]["data"]["allocationId"] == str(allocation)
        ]
        assert len(committed) == 1
        pending_marker = reconcile_as_producer(
            journal,
            source_volume,
            network_volume,
            peer_volume,
            {
                "operation": "inspect",
                "goalId": goal["goalRef"]["goalId"],
                "ownerIdentity": {
                    "principalId": str(owner.principal_id),
                    "receiverId": str(owner.receiver_id),
                    "tokenId": owner.token_id,
                    "proofId": owner.proof_id,
                },
            },
        )
        assert pending_marker == {"error": "journal_capture_pending", "status": 503}
        journal.restart_custodian()
        reconciled = reconcile_as_producer(
            journal, source_volume, network_volume, peer_volume, request
        )
        assert "error" not in reconciled, (
            "captured root cannot retain its real provider's accepted task",
            reconciled,
        )
        observation = {
            "state": "accepted",
            "reportedByAgentId": e.settings.instance_id,
            "observedAt": decision["decidedAt"],
            "taskRef": decision["taskRef"],
        }
        expected = {
            **before,
            "acceptanceObservation": observation,
            "revision": before["revision"] + 1,
        }
        assert reconciled == {"allocation": expected}
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        assert records == committed_records
        commits = [
            entry
            for entry in records
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("kind") == "allocation_observed"
            and entry["record"]["data"]["allocationId"] == str(allocation)
        ]
        assert len(commits) == 1
        capsule = commits[0]["record"]["data"]
        assert capsule["acceptanceObservation"] == observation
        assert capsule["reservationHeld"] is capsule["continuationOpen"] is True
        assert capsule["minimumRequestsUsed"] == capsule["unitsCharged"] == 1
        assert capsule["beforeRecordSha256"] == hashlib.sha256(rfc8785.dumps(before)).hexdigest()
        assert capsule["afterRecordSha256"] == hashlib.sha256(rfc8785.dumps(expected)).hexdigest()
        assert b"decisionMetadata" not in rfc8785.dumps(records)
        with base.operator.begin() as connection:
            held = connection.execute(
                text(
                    "SELECT reservation_held,continuation_open FROM control.request_allocations "
                    "WHERE allocation_id=:id"
                ),
                {"id": allocation},
            ).one()
        assert tuple(held) == (True, True)
        assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 1
        assert (
            reconcile_as_producer(journal, source_volume, network_volume, peer_volume, request)
            == reconciled
        )
        assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
        assert e.client.request(request_id) == decision
        e.client.deliver(
            {
                **message,
                "kind": "task.cancel",
                "messageId": str(uuid4()),
                "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "payload": {"taskRef": decision["taskRef"]},
            }
        )
        stopping = e.client.task(UUID(decision["taskRef"]["taskId"]))
        assert stopping["cancellation"]["state"] != "none"
        changed = reconcile_as_producer(
            journal, source_volume, network_volume, peer_volume, request
        )
        assert changed == {"error": "accounting_observation_reconciliation_required", "status": 409}
        with base.operator.begin() as connection:
            still_held = connection.execute(
                text(
                    "SELECT record,reservation_held,continuation_open "
                    "FROM control.request_allocations WHERE allocation_id=:id"
                ),
                {"id": allocation},
            ).one()
        assert tuple(still_held) == (expected, True, True)
        assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
