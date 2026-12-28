"""Prove that one marker replaces the relays of an observed action (ticket 62 WP6b)."""

from __future__ import annotations

import hashlib
import os
import platform
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, text

from tests.integration import test_recovery_broker_changes_postgres as shared
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source, real HTTPS/membership, TLS PG and independent custody",
    ),
]
authority_environment = shared.authority_environment
broker_environment = shared.broker_environment
broker_capture = shared.broker_capture

RELAY = 16384
MARKER = 2048
TABLES = {
    "action_claim": "recovery_action_claims",
    "action_observation": "recovery_action_observations",
}


def _relays(connection: Connection, action: UUID) -> list[str]:
    found = [
        kind
        for kind, table in TABLES.items()
        if connection.execute(
            text(f"SELECT 1 FROM control.{table} WHERE action_id=:id"),  # noqa: S608
            {"id": action},
        ).one_or_none()
    ]
    marked = connection.execute(
        text(
            "SELECT count(*) FROM control.recovery_relay_tombstones "
            "WHERE relay_kind='action_observation' AND subject=:id"
        ),
        {"id": action},
    ).scalar_one()
    return found + ["marker"] * marked


def _control_bytes(connection: Connection) -> int:
    return int(
        connection.execute(text("SELECT control_bytes FROM control.storage_usage")).scalar_one()
    )


def _batch(connection: Connection, kind: str, action: UUID) -> dict[str, Any]:
    digest = connection.execute(
        text(
            "SELECT terminal_receipt->>'recordHash' "  # noqa: S608
            f"FROM control.{TABLES[kind]} WHERE action_id=:id"
        ),
        {"id": action},
    ).scalar_one()
    return {"kind": kind, "keys": [action], "hashes": [digest], "operation": uuid4()}


def _spoil(connection: Connection, table: str, statement: str, action: UUID) -> None:
    connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
    connection.execute(text(statement), {"id": action})
    connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")


@pytest.mark.parametrize("authority_environment", ["action-claim-reclaim"], indirect=True)
def test_one_marker_replaces_the_claim_and_the_observation(
    broker_capture: shared._ActionCase,
) -> None:
    """The spent claim stays spent, and later evidence still binds to the first send."""
    case = broker_capture
    operator = case.env.authority.operator
    capture = {"omitProfile": False}
    before = list(case.env.destination.effects)
    # An observation without its custody proof must stay.
    pending = case.invoke(
        capture | {"interruptBeforeTerminal": True, "terminalKind": "action_observed"}
    )
    action = UUID(pending["actionId"])
    assert case.invoke(capture | {"operation": "reclaimActions"}) == {"reclaimed": True}
    with operator.begin() as connection:
        assert _relays(connection, action) == ["action_claim", "action_observation"]
    result = case.invoke(capture)
    assert result["actionId"] == str(action)
    assert result["receipt"]["effectState"] == "unknown"
    sent = [*before, {"amount": 1}]
    assert case.env.destination.effects == sent

    # The delete step checks each rule itself.
    spoils = {
        "none": None,
        "claim-unpublished": (
            "recovery_action_claims",
            "UPDATE control.recovery_action_claims SET terminal_receipt=NULL WHERE action_id=:id",
        ),
        "no-receipt": (
            "broker_actions",
            "UPDATE control.broker_actions SET receipt=NULL WHERE action_id=:id",
        ),
    }
    with operator.begin() as connection:
        for name, spoil in spoils.items():
            outer = connection.begin_nested()
            batch = _batch(connection, "action_observation", action)
            if spoil is not None:
                _spoil(connection, *spoil, action)
            connection.execute(SAVE, batch)
            if name == "none":
                released = connection.execute(RECLAIM, batch).all()
                assert [row[1] for row in released] == [RELAY - MARKER]
            else:
                _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            outer.rollback()
        # The claim does not go before the marker exists.
        outer = connection.begin_nested()
        batch = _batch(connection, "action_claim", action)
        connection.execute(SAVE, batch)
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        outer.rollback()
        full = _control_bytes(connection)

    assert case.invoke(capture | {"operation": "reclaimActions"}) == {"reclaimed": True}
    with operator.begin() as connection:
        assert _relays(connection, action) == ["marker"]
        assert full - _control_bytes(connection) == 2 * RELAY - MARKER
    # The exact retry gets its first answer and nothing is sent again.
    assert case.invoke(capture) == result
    assert case.env.destination.effects == sent

    agent_id = case.env.authority.agent_settings.instance_id
    evidence = {
        "actionId": str(action),
        "agentId": agent_id,
        "receiptId": str(uuid4()),
        "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "outcome": "succeeded",
        "effectState": "confirmed_applied",
        "evidenceRefs": [{"ownerAgentId": agent_id, "artifactId": str(uuid4())}],
    }
    command = capture | {
        "operation": "reconcileEffect",
        "actionId": str(action),
        "parametersSha256": hashlib.sha256(rfc8785.dumps({"amount": 1})).hexdigest(),
        "receipt": evidence,
    }
    wrong = case.invoke(command | {"parametersSha256": "0" * 64})
    assert wrong["error"] == "reconciliation_binding_changed"
    assert case.invoke(command) == {"reconciled": True}
    assert case.invoke(command) == {"reconciled": True}
    ledger = capture | {
        "operation": "actionLedger",
        "taskId": case.env.job["context"]["taskRef"]["taskId"],
    }
    assert case.invoke(ledger)["receiptRefs"] == [
        {"ownerAgentId": agent_id, "artifactId": evidence["receiptId"]}
    ]

    # The marker vouches only for the exact receipt that custody confirmed.
    with operator.begin() as connection:
        _spoil(
            connection,
            "broker_actions",
            "UPDATE control.broker_actions SET response_status=299 WHERE action_id=:id",
            action,
        )
    assert case.invoke(capture)["error"] == "journal_capture_pending"
    # Without a marker, an absent relay still denies.
    with operator.begin() as connection:
        _spoil(
            connection,
            "recovery_relay_tombstones",
            "DELETE FROM control.recovery_relay_tombstones WHERE subject=:id",
            action,
        )
    assert "error" in case.invoke(capture)
    assert case.env.destination.effects == sent
