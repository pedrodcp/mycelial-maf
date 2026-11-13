"""Capture issued request units without turning retries into fresh cumulative allowance.

Owner/peer SDK identities are the established authenticated compatibility seam;
network membership still uses genuine HTTPS, service tokens and LiveAuthority.
Process restart is not a claim of recovery after primary database destruction.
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

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.policy import PolicyStore
from tests.integration.test_goals_postgres import (
    AllocationCase,
    allocation_case,
    authority_environment,
    request_binding,
)
from tools.recovery_accounting_fixture import allocate_as_producer, source_network_profile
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


def test_issued_unit_is_independently_captured_and_restart_cannot_refund_allowance(
    allocation_case: AllocationCase,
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
            response = allocate_as_producer(journal, source_volume, network_volume, request)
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
