"""Interrupt allocation claims, elapsed closures and owner stops at each custody boundary."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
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
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase

__all__ = ["allocation_case", "authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_RECEIPTS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed allocation SDK, real online membership, TLS PG and custody",
    ),
]


def _soon(seconds: int) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


@pytest.mark.parametrize(
    "authority_environment", ["allocation-faults"], indirect=True, scope="module"
)
def test_claim_elapsed_closure_and_goal_stop_apply_once_after_each_interruption(
    allocation_case: AllocationCase,
) -> None:
    e, goals, owner, peer, provider, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # An owner command also retains its own result record.
            producer["scopes"] = ["accounting", "deletion", "delivery", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        limits = reference_limits()
        limits.update(name="allocation-faults", acceptanceSeconds=120, inputDeliverySeconds=180)
        limits.update(rootOutstandingLimit=1)
        policies = PolicyStore(goals.store)
        registration: dict[str, Any] = {"commandId": str(uuid4()), "kind": "limits", "body": limits}
        policies.register(owner, rfc8785.dumps(registration))
        with e.operator.begin() as connection:
            revision = connection.execute(
                text("SELECT revision FROM control.activation_slots WHERE slot='limits'")
            ).scalar_one_or_none()
        activation = {
            "commandId": str(uuid4()),
            "kind": "limits",
            "definitionRef": definition_reference(limits),
            "expectedRevision": revision or 0,
            "command": "activate",
        }
        policies.change(owner, rfc8785.dumps(activation))
        submission = {
            "commandId": str(uuid4()),
            "goalId": str(uuid4()),
            "goalTypeRef": previous["goalTypeRef"],
            "requestLimit": 3,
            "deadline": _soon(600),
        }
        goal = goals.submit(owner, rfc8785.dumps(submission))
        goal_id = UUID(goal["goalRef"]["goalId"])
        identities = {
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
        }

        def fresh(seconds: int) -> dict[str, Any]:
            binding = request_binding(e, goal)
            return {**binding, "requestId": str(uuid4()), "acceptBy": _soon(seconds)}

        def rows() -> dict[str, tuple[dict[str, Any], bool]]:
            with e.operator.begin() as connection:
                return {
                    str(row.allocation_id): (row.record, row.reservation_held)
                    for row in connection.execute(
                        text(
                            "SELECT allocation_id,record,reservation_held "
                            "FROM control.request_allocations WHERE goal_id=:goal"
                        ),
                        {"goal": goal_id},
                    )
                }

        def phases(kind: str) -> list[tuple[str, str]]:
            """List the phase and transaction of each signed record for one transition."""
            records = [
                entry["record"]
                for entry in read_record_page(journal, after_sequence=0, limit=64)["records"]
            ]
            committed = {
                record["transactionId"]
                for record in records
                if record["phase"] == "commit" and record["data"].get("kind") == kind
            }
            return [
                (record["phase"], record["transactionId"])
                for record in records
                if record["transactionId"] in committed
            ]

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

            def call(binding: dict[str, Any], **request: Any) -> dict[str, Any]:
                return allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    {**identities, "captureAccounting": True, "binding": binding, **request},
                )

            def interrupted(
                kind: str,
                request: Callable[..., dict[str, Any]],
                dependent: Callable[[], dict[str, Any]],
            ) -> dict[str, Any]:
                """Fail on an outage, before SQL and before publication; then race two retries."""
                before = rows()
                journal.stop_custodian()
                try:
                    assert request() == {"error": "journal_unavailable", "status": 503}
                finally:
                    journal.start_custodian()
                assert rows() == before
                assert request(interruptAfterIntent=kind) == {"interruptedAfterIntent": True}
                assert rows() == before
                stopped = request(interruptBeforeTerminal=True, terminalKind=kind)
                assert stopped.get("interruptedBeforeTerminal") is True, stopped
                changed = rows()
                assert changed != before
                # With custody up, a dependent use may publish this change first.
                journal.stop_custodian()
                try:
                    denied = dependent()
                    assert denied.get("status") == 503, denied
                finally:
                    journal.start_custodian()
                assert rows() == changed
                with ThreadPoolExecutor(max_workers=2) as callers:
                    retries = [callers.submit(request) for _ in range(2)]
                    results = [retry.result(timeout=60) for retry in retries]
                for result in results:
                    assert "error" not in result, result
                assert results[0]["allocation"] == results[1]["allocation"]
                signed = phases(kind)
                assert [phase for phase, _ in signed] == ["intent", "commit"]
                assert len({transaction for _, transaction in signed}) == 1
                return results[0]

            def decision() -> dict[str, str]:
                return {
                    "state": "declined",
                    "reportedByAgentId": claimed["recipientAgentId"],
                    "observedAt": _soon(0),
                }

            def record(identifier: str) -> dict[str, Any]:
                with e.operator.begin() as connection:
                    retained = connection.execute(
                        text("SELECT record FROM control.goals WHERE goal_id=:id"),
                        {"id": UUID(identifier)},
                    ).scalar_one()
                return dict(retained)

            def cancel(target: dict[str, Any], binding: dict[str, Any]) -> dict[str, Any]:
                identifier = target["goalRef"]["goalId"]
                command = {
                    "commandId": str(uuid4()),
                    "goalId": identifier,
                    "expectedRevision": record(identifier)["revision"],
                    "command": "cancel",
                }
                return call(binding, operation="cancel_goal", command=command)

            # The provider's first claim keeps its first identity, clock and charge.
            claimed = fresh(110)
            first = call(claimed)
            assert "error" not in first, first
            first_id = first["allocation"]["allocationId"]
            taken = interrupted(
                "allocation_claimed",
                lambda **fault: call(claimed, operation="claim", allocationId=first_id, **fault),
                lambda: call(
                    claimed,
                    operation="observe_acceptance",
                    allocationId=first_id,
                    observation=decision(),
                ),
            )
            assert taken["allocation"]["state"] == "claimed"
            assert taken["allocation"]["revision"] == 2
            assert taken["goal"]["workBudget"]["requestsUsed"] == 1
            assert taken["outstanding"] == 1
            assert call(fresh(60)) == {"error": "rate_limited", "status": 429}
            declined = call(
                claimed,
                operation="observe_acceptance",
                allocationId=first_id,
                observation=decision(),
            )
            assert "error" not in declined, declined

            # An elapsed unclaimed slot is reused once, and its unit stays spent.
            elapsing = fresh(12)
            second = call(elapsing)
            assert "error" not in second, second
            second_id = second["allocation"]["allocationId"]
            wait = datetime.fromisoformat(elapsing["acceptBy"]) - datetime.now(UTC)
            time.sleep(max(0, wait.total_seconds()) + 0.05)
            following = fresh(110)
            other = fresh(110)
            reused = interrupted(
                "allocation_claim_closed",
                lambda **fault: call(following, **fault),
                lambda: call(other),
            )
            closed, held = rows()[second_id]
            assert closed["closeReason"] == "acceptance_elapsed" and held is False
            assert reused["goal"]["workBudget"]["requestsUsed"] == 3
            assert reused["outstanding"] == 1
            assert call(other).get("status") in {409, 429}

            # An owner stop closes the unanswered request also while custody is down.
            third_id = reused["allocation"]["allocationId"]
            unused = cancel(previous, {**following, "rootGoalRef": previous["goalRef"]})
            assert "error" not in unused, unused
            journal.stop_custodian()
            try:
                stop = cancel(goal, following)
                assert stop.get("status") == 503, stop
            finally:
                journal.start_custodian()
            stopped, held = rows()[third_id]
            assert stopped["closeReason"] == "goal_stopped" and held is False
            assert "error" in call(following, operation="claim", allocationId=third_id)
            assert rows()[third_id] == (stopped, held)
            final = record(str(goal_id))
            assert final["lifecycle"] == "cancelled"
            assert final["workBudget"]["requestsUsed"] == 3
            signed = read_restore_prefix(journal)["records"]

        # The independent records keep every spent unit after the source is gone.
        e.operator.dispose()
        for container in tuple(e.fixture.containers):
            if not container.startswith("mycelial-identity-pg-"):
                e.fixture.docker("rm", "--force", "--volumes", container)
                e.fixture.containers.remove(container)
        RestoreDrillDatabase.destroy_database_volume(cast(RestoreDrillDatabase, e.fixture))
        restored = read_restore_prefix(journal)
        assert restored["records"] == signed
        assert restored["checkpoint"]["coverageScopes"] == []
        kinds = [
            entry["record"]["data"]["kind"]
            for entry in signed
            if entry["record"]["phase"] == "commit"
            and str(entry["record"]["data"].get("kind")).startswith("allocation_")
        ]
        assert kinds == [
            "allocation_issued",
            "allocation_claimed",
            "allocation_observed",
            "allocation_issued",
            "allocation_claim_closed",
            "allocation_issued",
        ]
    finally:
        journal.close()
