"""Require independent accounting evidence before claiming or exposing released capacity."""

from __future__ import annotations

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
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_RECEIPTS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed allocation SDK, real online membership, TLS PG and custody",
    ),
]


@pytest.mark.parametrize(
    "authority_environment,terminal_kind",
    [
        ("issuance-receipt", "allocation_issued"),
        ("observation-receipt", "allocation_observed"),
        ("closure-receipt", "allocation_claim_closed"),
    ],
    indirect=["authority_environment"],
    scope="module",
    ids=["issuance", "observation", "closure"],
)
def test_unsigned_accounting_marker_cannot_authorize_dependent_use(
    allocation_case: AllocationCase,
    terminal_kind: str,
) -> None:
    """Local progress cannot replace custody before claim or capacity reuse."""
    e, goals, owner, peer, provider, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        limits = reference_limits()
        limits.update(
            name="accounting-receipts", version="1", acceptanceSeconds=60, rootOutstandingLimit=1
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
        binding = request_binding(e, goal)
        window = 15 if terminal_kind == "allocation_claim_closed" else 60
        binding["acceptBy"] = (
            (datetime.now(UTC) + timedelta(seconds=window)).isoformat().replace("+00:00", "Z")
        )
        request: dict[str, Any] = {
            "binding": binding,
            **{
                name: {
                    "principalId": str(identity.principal_id),
                    "receiverId": str(identity.receiver_id),
                    "tokenId": identity.token_id,
                    "proofId": identity.proof_id,
                }
                for name, identity in (
                    ("ownerIdentity", owner),
                    ("peerIdentity", peer),
                    ("providerIdentity", provider),
                )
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
            interrupted_request = request
            if terminal_kind != "allocation_issued":
                issued = allocate_as_producer(journal, source_volume, network_volume, request)
                assert "error" not in issued, issued
                allocation = issued["allocation"]["allocationId"]
            if terminal_kind == "allocation_observed":
                claimed = allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    {**request, "operation": "claim", "allocationId": allocation},
                )
                assert "error" not in claimed, claimed
                interrupted_request = {
                    **request,
                    "operation": "observe_acceptance",
                    "allocationId": allocation,
                    "observation": {
                        "state": "declined",
                        "reportedByAgentId": binding["recipientAgentId"],
                        "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    },
                }
            elif terminal_kind == "allocation_claim_closed":
                # Wait for the genuine first acceptance window, never a changed
                # source/custodian clock or an operator-edited allocation record.
                remaining = (
                    datetime.fromisoformat(binding["acceptBy"]) - datetime.now(UTC)
                ).total_seconds()
                if remaining > 0:
                    time.sleep(remaining + 0.05)
                interrupted_request = {
                    **request,
                    "binding": {
                        **binding,
                        "requestId": str(uuid4()),
                        "acceptBy": (datetime.now(UTC) + timedelta(seconds=60))
                        .isoformat()
                        .replace("+00:00", "Z"),
                    },
                }
            interrupted = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {
                    **interrupted_request,
                    "interruptBeforeTerminal": True,
                    "terminalKind": terminal_kind,
                },
            )
            assert interrupted.get("interruptedBeforeTerminal") is True, interrupted
            allocation = interrupted["allocationId"]
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            committed = {
                r["record"]["transactionId"] for r in records if r["record"]["phase"] == "commit"
            }
            intents = [
                r["record"]
                for r in records
                if r["record"]["phase"] == "intent"
                and r["record"]["transactionId"] not in committed
            ]
            assert len(intents) == 1
            transaction = intents[0]["transactionId"]
            pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
            with e.operator.begin() as connection:
                before = tuple(
                    connection.execute(
                        text(
                            "SELECT record,reservation_held,continuation_open "
                            "FROM control.request_allocations WHERE allocation_id=:id"
                        ),
                        {"id": UUID(allocation)},
                    ).one()
                )
            if terminal_kind == "allocation_issued":
                assert before[0]["state"] == "issued" and before[1] is True
            elif terminal_kind == "allocation_observed":
                assert before[0]["acceptanceObservation"]["state"] == "declined"
                assert before[1:] == (False, False)
            else:
                assert before[0]["state"] == "issued"
                assert before[0]["acceptanceObservation"] == {"state": "unknown"}
                assert before[0]["claimClosedAt"] == binding["acceptBy"]
                assert before[1:] == (False, False)
            assert allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {
                    **request,
                    "operation": {
                        "allocation_issued": "corruptIssuancePublication",
                        "allocation_observed": "corruptObservationPublication",
                        "allocation_claim_closed": "corruptClosurePublication",
                    }[terminal_kind],
                    "allocationId": allocation,
                },
            ) == {"corrupted": True}
            journal.restart_custodian()
            use_request = {**request, "operation": "claim", "allocationId": allocation}
            if terminal_kind != "allocation_issued":
                use_request = {
                    **request,
                    "binding": {
                        **binding,
                        "requestId": str(uuid4()),
                        "acceptBy": (datetime.now(UTC) + timedelta(seconds=60))
                        .isoformat()
                        .replace("+00:00", "Z"),
                    },
                }
            denied = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                use_request,
            )
            expected = [{"error": "journal_identity_mismatch", "status": 403}]
            if terminal_kind == "allocation_issued":
                # Independent claim admission already rejects a pending issuance,
                # even before the source's retained-receipt verification.
                expected.append({"error": "journal_conflict", "status": 409})
            assert denied in expected, (
                "unsigned local accounting progress authorized dependent use",
                denied,
            )
            if terminal_kind == "allocation_observed":
                assert allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    {**request, "operation": "outstanding"},
                ) == {"error": "journal_identity_mismatch", "status": 403}
            with e.operator.begin() as connection:
                after = tuple(
                    connection.execute(
                        text(
                            "SELECT record,reservation_held,continuation_open "
                            "FROM control.request_allocations WHERE allocation_id=:id"
                        ),
                        {"id": UUID(allocation)},
                    ).one()
                )
            assert after == before
            assert (
                goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"]
                == 1
            )
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        journal.close()
