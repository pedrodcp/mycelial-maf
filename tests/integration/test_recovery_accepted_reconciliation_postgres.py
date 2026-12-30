"""Retain a genuine live accepted-task observation without inferring settlement."""

from __future__ import annotations

import hashlib
import os
import platform
import time
from datetime import UTC, datetime
from inspect import unwrap
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.settings import ServiceFault
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_allocation_reclaim_postgres import (
    allocation_relays,
    check_allocation_rules,
)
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
from tools.recovery_journal_records_fixture import read_restore_prefix

allocation_case = _allocation_case
# Capture enrollment is durable and its source UID/volumes belong to one case;
# each integrity case needs its own authority database and registered custody.
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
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


def assert_only_retention_added(before: list[Any], after: list[Any]) -> None:
    """Allow the service's own collection of expiring inputs, and no other new record."""
    assert after[: len(before)] == before
    assert {item["record"]["data"]["kind"] for item in after[len(before) :]} <= {
        "original_collection_planned",
        "content_expiry_obligated",
        "record_removal_planned",
        "record_local_removed",
    }


def reconcile_root_allocation(e: WorkEnvironment, allocation: UUID) -> dict[str, Any]:
    """Use the captured root's real source identity against its configured HTTPS provider."""
    base, _, _, peer, _, _ = e.disclosure.case
    journal = e.recovery_journal
    assert journal is not None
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
        return reconcile_as_producer(
            journal,
            source_volume,
            network_volume,
            peer_volume,
            {
                "operation": "reconcile",
                "allocationId": str(allocation),
                "peerIdentity": {
                    "principalId": str(peer.principal_id),
                    "receiverId": str(peer.receiver_id),
                    "tokenId": peer.token_id,
                    "proofId": peer.proof_id,
                },
            },
        )


def assert_task_parent_conflicts_rejected(e: WorkEnvironment, current: dict[str, Any]) -> None:
    """Send conflicting producer proposals through the real public custody SDK."""
    from mycelial.services.recovery_journal import (
        AllocationTaskIntent,
        AllocationTaskReconciledCapsule,
        AuthorityRef,
        EntityRef,
        allocation_task_transaction_id,
    )

    journal = e.recovery_journal
    assert journal is not None
    records = all_records(journal)
    parent = next(
        item
        for item in reversed(records)
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "allocation_task_reconciled"
    )
    prior = parent["record"]["data"]
    assert prior["taskState"]["revision"] > 1
    after = {**current, "revision": current["revision"] + 1}
    for changed in (
        {"revision": prior["taskState"]["revision"] - 1},
        {"lifecycle": "failed", "executionState": "failed"},
        {"coreSha256": "f" * 64},
    ):
        proposal = AllocationTaskReconciledCapsule.model_validate(
            {
                **prior,
                "intentHash": "0" * 64,
                "previousTransactionId": parent["record"]["transactionId"],
                "previousRecordHash": parent["recordHash"],
                "beforeAllocationRevision": current["revision"],
                "afterAllocationRevision": after["revision"],
                "beforeRecordSha256": hashlib.sha256(rfc8785.dumps(current)).hexdigest(),
                "afterRecordSha256": hashlib.sha256(rfc8785.dumps(after)).hexdigest(),
                "beforeReservationHeld": True,
                "beforeContinuationOpen": False,
                "reservationHeld": False,
                "continuationOpen": False,
                "taskState": {**prior["taskState"], "externalEffectState": "none", **changed},
            }
        )
        intent = AllocationTaskIntent(
            transactionId=allocation_task_transaction_id(
                AuthorityRef(kind=journal.authority_kind, id=journal.authority_id), proposal
            ),
            bindingSha256=proposal.transition_binding(),
            requestBindingSha256=proposal.stable_binding(),
            scopes=["accounting"],
            entities=[
                EntityRef(family="goals", id=proposal.goalId),
                EntityRef(family="request_allocations", id=proposal.allocationId),
            ],
            reconciliation=proposal,
        )
        assert journal.sdk("reserve_task", request=intent.model_dump()) == {
            "error": "journal_conflict"
        }
    assert_only_retention_added(records, all_records(journal))


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "outstanding": 1, "capture_root": True}],
    indirect=True,
)
@pytest.mark.parametrize("forged_progress", [False, True], ids=["retry", "unsigned-progress"])
def test_live_acceptance_is_independently_retained_without_releasing_held_work(
    work_environment: WorkEnvironment,
    forged_progress: bool,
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
        # A restored root reads the same provider; the next steps prove an unchanged record.
        query = {"operation": "query", "allocationId": str(allocation)}
        for operation, outcome in (
            (before["binding"]["operationId"], ["contradicted", "child_active"]),
            (str(uuid4()), ["contradicted", "identity_conflict"]),
        ):
            assert reconcile_as_producer(
                journal,
                source_volume,
                network_volume,
                peer_volume,
                {**query, "binding": {**before["binding"], "operationId": operation}},
            ) == {"query": outcome}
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
        committed_records = all_records(journal)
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
        records = all_records(journal)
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
        assert all_records(journal) == records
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
        deadline = time.monotonic() + 15
        while stopping["lifecycle"] == "open" and time.monotonic() < deadline:
            time.sleep(0.1)
            stopping = e.client.task(UUID(decision["taskRef"]["taskId"]))
        assert stopping["lifecycle"] == "cancelled"
        assert stopping["cancellation"]["state"] == "confirmed"
        assert stopping["cancellation"]["childrenStopState"] == "none"
        assert stopping["executionObservation"]["state"] == "not_started"
        assert stopping["externalEffectState"] == "none"
        interrupted_settlement = reconcile_as_producer(
            journal,
            source_volume,
            network_volume,
            peer_volume,
            {
                **request,
                "interruptAfterTerminal": True,
                "interruptTerminalKind": "allocation_task_reconciled",
            },
        )
        assert interrupted_settlement == {
            "interruptedAfterTerminal": True,
            "allocationId": str(allocation),
        }
        with base.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT terminal_receipt IS NULL FROM control.recovery_allocation_tasks "
                        "WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).scalar_one()
                is True
            )
        # Even an independently committed release is unusable until its exact
        # signed receipt is authenticated and published by the source.
        with pytest.raises(ServiceFault) as denied_slot:
            request_with_disclosure(e, accept_seconds=60, input_seconds=90, complete_seconds=180)
        assert (denied_slot.value.code, denied_slot.value.status) == (
            "temporarily_unavailable",
            503,
        )
        if forged_progress:
            before_forgery = all_records(journal)
            assert reconcile_as_producer(
                journal,
                source_volume,
                network_volume,
                peer_volume,
                {**request, "operation": "corrupt_task_publication"},
            ) == {"corrupted": True}
            journal.restart_custodian()
            with pytest.raises(ServiceFault) as denied_forgery:
                request_with_disclosure(
                    e, accept_seconds=60, input_seconds=90, complete_seconds=180
                )
            assert (denied_forgery.value.code, denied_forgery.value.status) == ("forbidden", 403)
            assert reconcile_as_producer(
                journal, source_volume, network_volume, peer_volume, request
            ) == {"error": "journal_identity_mismatch", "status": 403}
            assert_only_retention_added(before_forgery, all_records(journal))
            return
        journal.restart_custodian()
        changed = reconcile_as_producer(
            journal, source_volume, network_volume, peer_volume, request
        )
        assert "error" not in changed, (
            "known stopped/effect-free task cannot settle its unit",
            changed,
        )
        settled = {**expected, "revision": expected["revision"] + 1}
        assert changed == {"allocation": settled}
        with base.operator.begin() as connection:
            still_held = connection.execute(
                text(
                    "SELECT record,reservation_held,continuation_open "
                    "FROM control.request_allocations WHERE allocation_id=:id"
                ),
                {"id": allocation},
            ).one()
        assert tuple(still_held) == (settled, False, False)
        lifecycle_records = all_records(journal)
        transitions = [
            entry
            for entry in lifecycle_records
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("kind") == "allocation_task_reconciled"
            and entry["record"]["data"]["allocationId"] == str(allocation)
        ]
        assert len(transitions) == 1
        transition = transitions[0]["record"]["data"]
        assert transition["taskRef"] == decision["taskRef"]
        assert transition["beforeReservationHeld"] is transition["beforeContinuationOpen"] is True
        assert transition["reservationHeld"] is transition["continuationOpen"] is False
        assert transition["previousRecordHash"] == commits[0]["recordHash"]
        assert transition["minimumRequestsUsed"] == transition["unitsCharged"] == 1
        assert (
            transition["beforeRecordSha256"] == hashlib.sha256(rfc8785.dumps(expected)).hexdigest()
        )
        assert transition["afterRecordSha256"] == hashlib.sha256(rfc8785.dumps(settled)).hexdigest()
        journal.restart_custodian()
        assert (
            reconcile_as_producer(journal, source_volume, network_volume, peer_volume, request)
            == changed
        )
        assert_only_retention_added(lifecycle_records, all_records(journal))
        replay = read_restore_prefix(journal)
        assert_only_retention_added(lifecycle_records, replay["records"])
        assert replay["checkpoint"]["coverageScopes"] == []
        assert replay["checkpoint"]["baselineHash"] is replay["checkpoint"]["stateRoot"] is None
        # A second genuine issuance proves the one-slot reservation was released;
        # its cumulative request charge remains separate from the first unit.
        second, _ = request_with_disclosure(
            e, accept_seconds=60, input_seconds=90, complete_seconds=180
        )
        assert second["payload"]["requestUnitRef"]["allocationId"] != str(allocation)
        assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 2
        # The settled unit now ends as one marker. The new unit keeps its relays.
        with base.operator.begin() as connection:
            assert allocation_relays(connection, allocation) == [
                "allocation",
                "allocation_claim",
                "allocation_task",
                "allocation_observation",
            ]
        check_allocation_rules(base.operator, allocation, ended=True)
        reclaim = {**request, "operation": "reclaim_allocations"}
        assert reconcile_as_producer(
            journal, source_volume, network_volume, peer_volume, reclaim
        ) == {"reclaimed": True}
        with base.operator.begin() as connection:
            assert allocation_relays(connection, allocation) == ["marker"]
            assert "allocation" in allocation_relays(
                connection, UUID(second["payload"]["requestUnitRef"]["allocationId"])
            )
        assert (
            reconcile_as_producer(journal, source_volume, network_volume, peer_volume, request)
            == changed
        )
        assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 2
