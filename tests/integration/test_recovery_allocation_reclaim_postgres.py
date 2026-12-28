"""Prove that one marker replaces the relays of an ended allocation (ticket 62 WP6)."""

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
from sqlalchemy import Connection, Engine, text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.policy import PolicyStore
from tests.integration.test_goals_postgres import (
    AllocationCase,
    allocation_case,
    authority_environment,
    request_binding,
)
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tools.recovery_accounting_fixture import allocate_as_producer, source_network_profile
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture

__all__ = ["allocation_case", "authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed allocation SDK, real online network and independent custody",
    ),
]
RELAY = 16_384
MARKER = 2_048
TABLES = {
    "allocation": "recovery_accounting_outbox",
    "allocation_claim": "recovery_allocation_claims",
    "allocation_closure": "recovery_allocation_closures",
    "allocation_task": "recovery_allocation_tasks",
    "allocation_observation": "recovery_allocation_observations",
}


def allocation_relays(connection: Connection, allocation: UUID) -> list[str]:
    """Name each kind that still has a relay of this allocation, and its marker."""
    found = [
        kind
        for kind, table in TABLES.items()
        for _ in connection.execute(
            text(f"SELECT 1 FROM control.{table} WHERE allocation_id=:id"),  # noqa: S608
            {"id": allocation},
        )
    ]
    marked = connection.execute(
        text(
            "SELECT count(*) FROM control.recovery_relay_tombstones "
            "WHERE relay_kind='allocation' AND subject=:id"
        ),
        {"id": allocation},
    ).scalar_one()
    return found + ["marker"] * marked


def control_bytes(connection: Connection) -> int:
    """Read the shared total that a reclaim gives back."""
    return int(
        connection.execute(text("SELECT control_bytes FROM control.storage_usage")).scalar_one()
    )


def _batch(connection: Connection, kind: str, allocation: UUID) -> dict[str, Any]:
    key = "transaction_id" if kind == "allocation_task" else "allocation_id"
    row = connection.execute(
        text(
            f"SELECT {key} AS key,terminal_receipt->>'recordHash' AS digest "  # noqa: S608
            f"FROM control.{TABLES[kind]} WHERE allocation_id=:id"
        ),
        {"id": allocation},
    ).one()
    return {"kind": kind, "keys": [row.key], "hashes": [row.digest], "operation": uuid4()}


def check_allocation_rules(engine: Engine, allocation: UUID, *, ended: bool) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    owner = "UPDATE control.request_allocations SET {}=true WHERE allocation_id=:id"
    with engine.begin() as connection:
        kinds = allocation_relays(connection, allocation)
        spoils = {
            "none": "SELECT CAST(:id AS uuid)",
            "held": owner.format("reservation_held"),
            "open": owner.format("continuation_open"),
        } | {
            kind: f"UPDATE control.{TABLES[kind]} SET terminal_receipt=NULL "  # noqa: S608
            "WHERE allocation_id=:id"
            for kind in kinds
            if kind != "allocation"
        }
        for name, spoil in spoils.items():
            outer = connection.begin_nested()
            batch = _batch(connection, "allocation", allocation)
            for table in (*TABLES.values(), "request_allocations"):
                connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
            connection.execute(text(spoil), {"id": allocation})
            for table in (*TABLES.values(), "request_allocations"):
                connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
            connection.execute(SAVE, batch)
            if name == "none" and ended:
                released = connection.execute(RECLAIM, batch).all()
                assert [row[1] for row in released] == [RELAY - MARKER]
            else:
                _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            outer.rollback()
        # Nothing else goes before the marker exists.
        for kind in kinds:
            if kind != "allocation":
                outer = connection.begin_nested()
                batch = _batch(connection, kind, allocation)
                connection.execute(SAVE, batch)
                _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()


@pytest.mark.parametrize(
    "authority_environment", ["accounting-allocation-reclaim"], indirect=True, scope="module"
)
def test_one_marker_replaces_the_relays_of_an_ended_allocation(
    allocation_case: AllocationCase,
) -> None:
    """A declined and an elapsed unit give their storage back; an open unit keeps its proof."""
    e, goals, owner, peer, provider, previous = allocation_case
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        _allow_long_acceptance(e, goals, owner)
        goal = goals.submit(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "goalId": str(uuid4()),
                    "goalTypeRef": previous["goalTypeRef"],
                    "requestLimit": 5,
                    "deadline": _later(400),
                }
            ),
        )
        people = {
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
        with (
            source_profile(journal, e.agent_settings) as source,
            source_network_profile(
                journal,
                e.gate.session,
                network_origin=e.gate.network.origin,
                issuer=e.gate.issuer,
                principal=e.gate.principal,
                ca_file=Path(e.agent_settings.database.ca_file),
            ) as network,
        ):

            def call(binding: dict[str, Any], operation: str = "allocate", **values: Any) -> Any:
                return allocate_as_producer(
                    journal,
                    source,
                    network,
                    {**people, "binding": binding, "operation": operation, **values},
                )

            def issue(seconds: int) -> tuple[dict[str, Any], str, dict[str, Any]]:
                binding = request_binding(e, goal)
                binding["acceptBy"] = _later(seconds)
                issued = call(binding)
                assert "error" not in issued, issued
                return binding, issued["allocation"]["allocationId"], issued

            declined, first, _ = issue(58)
            claimed = call(declined, "claim", allocationId=first)
            assert claimed["allocation"]["state"] == "claimed", claimed
            observation = {
                "state": "declined",
                "reportedByAgentId": declined["recipientAgentId"],
                "observedAt": _later(0),
            }
            observed = call(
                declined, "observe_acceptance", allocationId=first, observation=observation
            )
            assert observed["allocation"]["acceptanceObservation"] == observation, observed
            elapsed, second, _ = issue(6)
            time.sleep(6.5)
            # The next issuance first closes the elapsed unit.
            live, third, _ = issue(58)
            assert call(live, "claim", allocationId=third)["allocation"]["state"] == "claimed"
            units = [UUID(value) for value in (first, second, third)]
            with e.operator.begin() as connection:
                before = control_bytes(connection)
                kept = allocation_relays(connection, units[2])
                assert [allocation_relays(connection, unit) for unit in units] == [
                    ["allocation", "allocation_claim", "allocation_observation"],
                    ["allocation", "allocation_closure"],
                    ["allocation", "allocation_claim"],
                ]
            for identifier, ended in zip(units, (True, True, False), strict=True):
                check_allocation_rules(e.operator, identifier, ended=ended)
            closed = call(elapsed)
            assert closed["allocation"]["closeReason"] == "acceptance_elapsed", closed
            assert call(live, "reclaim_allocations") == {"reclaimed": True}
            with e.operator.begin() as connection:
                assert [allocation_relays(connection, unit) for unit in units] == [
                    ["marker"],
                    ["marker"],
                    kept,
                ]
                assert before - control_bytes(connection) == 5 * RELAY - 2 * MARKER
            # Each exact retry still gets its first answer, and nothing starts again.
            again = call(
                declined, "observe_acceptance", allocationId=first, observation=observation
            )
            assert again["allocation"] == observed["allocation"]
            assert call(declined)["allocation"] == observed["allocation"]
            assert call(elapsed)["allocation"] == closed["allocation"]
            accepted = observation | {
                "state": "accepted",
                "taskRef": {"agentId": declined["recipientAgentId"], "taskId": str(uuid4())},
            }
            changed = call(declined, "observe_acceptance", allocationId=first, observation=accepted)
            assert changed == {"error": "conflict", "status": 409}
            for binding, unit in ((declined, first), (elapsed, second)):
                refused = call(binding, "claim", allocationId=unit)
                assert refused.get("status") == 409, refused
            # The open unit and the goal still work.
            assert call(live, "claim", allocationId=third)["outstanding"] == 1
            _, fourth, after = issue(58)
            assert after["outstanding"] == 2
            assert after["goal"]["workBudget"]["requestsUsed"] == 4
            with e.operator.begin() as connection:
                assert allocation_relays(connection, UUID(fourth)) == ["allocation"]
                # A marker that another allocation signed vouches for nothing.
                connection.exec_driver_sql(
                    "ALTER TABLE control.recovery_relay_tombstones DISABLE TRIGGER USER"
                )
                connection.execute(
                    text("""
                        UPDATE control.recovery_relay_tombstones SET terminal_receipt=(
                            SELECT terminal_receipt FROM control.recovery_accounting_outbox
                            WHERE allocation_id=:other)
                        WHERE subject=:subject
                    """),
                    {"other": units[2], "subject": units[0]},
                )
                connection.exec_driver_sql(
                    "ALTER TABLE control.recovery_relay_tombstones ENABLE TRIGGER USER"
                )
            forged = call(
                declined, "observe_acceptance", allocationId=first, observation=observation
            )
            assert forged == {"error": "journal_capture_pending", "status": 503}
    finally:
        journal.close()


def _allow_long_acceptance(e: Any, goals: Any, owner: Any) -> None:
    """Activate limits that permit the 58 seconds of a unit before its goal exists."""
    limits = reference_limits()
    limits.update(name="allocation-reclaim-window", version="1", acceptanceSeconds=60)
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


def _later(seconds: int) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")
