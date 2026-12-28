"""Exercise actual network history and the explicit restrictive-denial gap decision."""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Engine, text

from mycelial.services.database import create_pool
from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tools.network_fixture import ADMIN_ID, NETWORK_ID
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_membership_fixture import RecoveryNetworkDatabase, membership_call

pytestmark = [
    pytest.mark.acceptance("A08", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_MEMBERSHIP_HISTORY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual network SDK, TLS PostgreSQL, and independent custody",
    ),
]


@dataclass
class _Network:
    journal: RecoveryJournalFixture
    source: RecoveryNetworkDatabase
    operator: Engine
    volume: str
    first_approval: dict[str, Any]

    def manage(self, body: dict[str, Any], **flags: Any) -> dict[str, Any]:
        return membership_call(
            self.journal,
            self.volume,
            {
                "operation": "manage",
                "principalId": ADMIN_ID,
                "body": body,
                **flags,
            },
        )

    def suspension(self) -> dict[str, Any]:
        return {
            "commandId": str(uuid4()),
            "agentId": self.source.agent_id,
            "expectedRevision": 2,
            "state": "suspended",
            "reasonCode": "private-suspension-" + uuid4().hex,
        }


@contextmanager
def _network(*, custody_bytes: int = 16777216) -> Iterator[_Network]:
    journal = RecoveryJournalFixture.start(
        total_bytes=custody_bytes, authority_id=NETWORK_ID, authority_kind="network"
    )
    source = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RecoveryNetworkDatabase.start()
        assert isinstance(source, RecoveryNetworkDatabase)
        settings = source.provision_network()
        runtime = settings.database
        operator = create_pool(
            runtime.model_copy(
                update={
                    "role": runtime.role.replace("runtime_", "migrator_", 1),
                    "password_file": str(
                        Path(runtime.password_file).with_name(
                            Path(runtime.password_file).name.replace(".runtime.", ".migrator.")
                        )
                    ),
                }
            ),
            2,
            control=False,
        )
        with source_profile(journal, settings) as volume:
            first_approval = {
                "commandId": str(uuid4()),
                "agentId": source.agent_id,
                "expectedRevision": 1,
                "state": "approved",
                "reasonCode": "initial_review",
            }
            e = _Network(journal, source, operator, volume, first_approval)
            enrolled = membership_call(
                journal,
                volume,
                {
                    "operation": "enroll",
                    "principalId": source.agent_principal_id,
                    "omitProfile": True,
                    "body": {
                        "commandId": str(uuid4()),
                        "networkId": NETWORK_ID,
                        "agentId": source.agent_id,
                        "principalId": source.agent_principal_id,
                        "apiBaseUri": "https://localhost:9444/",
                    },
                },
            )
            assert enrolled.get("state") == "requested", enrolled
            approved = e.manage(e.first_approval, omitProfile=True)
            assert approved.get("state") == "approved", approved
            yield e
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def test_membership_reason_and_event_first_facts_survive_source_loss() -> None:
    with _network() as e:
        body = e.suspension()
        accepted = e.manage(body)
        assert accepted.get("state") == "suspended", accepted
        before = read_record_page(e.journal, after_sequence=0, limit=64)["records"]
        assert e.manage(body) == accepted
        assert read_record_page(e.journal, after_sequence=0, limit=64)["records"] == before
        assert body["reasonCode"] not in json.dumps(before)
        first = [
            entry["record"]["data"]
            for entry in before
            if entry["record"]["data"].get("kind") == "first_retention_bound"
        ]
        assert {entry["boundPlan"]["recordRef"]["recordKind"] for entry in first} == {
            "membership_event",
            "membership_reason",
            "safety_result",
        }
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            before = erase_captured_records(
                e.journal,
                e.volume,
                e.operator,
                principal=ADMIN_ID,
                expected={"membership_event", "membership_reason", "safety_result"},
            )
        e.operator.dispose()
        e.source.destroy_database_volume()
        restored = read_restore_prefix(e.journal)
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def test_approval_needs_history_publication_after_membership_terminal() -> None:
    with _network() as e:
        assert e.manage(e.suspension()).get("state") == "suspended"
        grant = dict(e.suspension(), expectedRevision=3, state="approved")
        assert e.manage(
            grant, interruptBeforeTerminal=True, terminalKind="first_retention_bound"
        ) == {"interruptedBeforeTerminal": True}
        request = {"principalId": ADMIN_ID, "body": {"agentId": e.source.agent_id}}
        assert membership_call(
            e.journal, e.volume, request | {"operation": "publishMembershipOnly"}
        ) == {"published": True}
        assert (
            membership_call(e.journal, e.volume, request | {"operation": "verifyMembership"}).get(
                "status"
            )
            == 503
        )
        assert e.manage(grant).get("state") == "approved"
        assert membership_call(
            e.journal, e.volume, request | {"operation": "verifyMembership"}
        ) == {"verified": True}
        with e.operator.begin() as connection:
            connection.execute(text("UPDATE control.retention_policy SET history_seconds=1"))
        time.sleep(1.1)
        e.journal.pause_custodian()
        try:
            assert membership_call(
                e.journal, e.volume, request | {"operation": "verifyMembership"}
            ) == {"verified": True}
        finally:
            e.journal.resume_custodian()


@pytest.mark.parametrize("fault", ["custody", "quota", "profile", "history_sql"])
def test_membership_denial_commits_with_explicit_gap_without_fresh_authority(fault: str) -> None:
    with _network() as e:
        body = e.suspension()
        if fault == "profile":
            assert e.manage(body).get("state") == "suspended"
            body = dict(body, commandId=str(uuid4()), expectedRevision=3, state="removed")
        elif fault == "quota":
            with e.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
                )
        elif fault == "history_sql":
            with e.operator.begin() as connection:
                connection.execute(
                    text("""
                    CREATE FUNCTION control.abort_membership_history_fixture() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                    CREATE TRIGGER abort_membership_history_fixture BEFORE INSERT
                        ON payload.membership_reasons FOR EACH ROW EXECUTE FUNCTION
                        control.abort_membership_history_fixture();
                """)
                )
        else:
            e.journal.pause_custodian()
        try:
            result = e.manage(body, omitProfile=fault == "profile")
        finally:
            if fault == "custody":
                e.journal.resume_custodian()
        assert result == {"error": "journal_capture_pending", "status": 503}, result
        with e.operator.begin() as connection:
            state = connection.execute(
                text(
                    "SELECT state,revision FROM control.memberships "
                    "WHERE agent_id=CAST(:id AS uuid)"
                ),
                {"id": e.source.agent_id},
            ).one()
            assert state.state == body["state"] and state.revision == body["expectedRevision"] + 1
            assert (
                connection.execute(
                    text("SELECT capture_gap FROM control.retention_health WHERE singleton")
                ).scalar_one()
                is True
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM payload.membership_reasons "
                        "WHERE agent_id=CAST(:id AS uuid) AND revision=:revision"
                    ),
                    {"id": e.source.agent_id, "revision": state.revision},
                ).scalar_one()
                == 0
            )
        grant = dict(
            body, commandId=str(uuid4()), expectedRevision=state.revision, state="approved"
        )
        assert "error" in e.manage(grant)
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT state FROM control.memberships WHERE agent_id=CAST(:id AS uuid)"),
                    {"id": e.source.agent_id},
                ).scalar_one()
                == body["state"]
            )


def test_network_command_first_reservation_charges_the_actual_agent_publisher() -> None:
    with _network() as e:
        principal = e.source.second_principal_id
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.publication_usage "
                    "(principal_id,control_bytes,payload_bytes) "
                    "VALUES(CAST(:id AS uuid),4193280,0) ON CONFLICT(principal_id) DO UPDATE "
                    "SET control_bytes=4193280,payload_bytes=0"
                ),
                {"id": principal},
            )
        response = membership_call(
            e.journal,
            e.volume,
            {
                "operation": "enroll",
                "principalId": principal,
                "body": {
                    "commandId": str(uuid4()),
                    "networkId": NETWORK_ID,
                    "agentId": e.source.second_agent_id,
                    "principalId": principal,
                    "apiBaseUri": "https://localhost:9445/",
                },
            },
        )
        assert response == {"error": "rate_limited", "status": 429}, response
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.memberships WHERE agent_id=CAST(:id AS uuid)"
                    ),
                    {"id": e.source.second_agent_id},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT control_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
                < 1000000
            )


def test_reclaim_keeps_each_suspension_and_the_current_membership() -> None:
    """Old approvals go; the current state, each denial and each retry stay (ticket 62)."""
    with _network(custody_bytes=67108864) as e:
        commands, answers = [], []
        for revision in range(2, 8):
            state = "suspended" if revision % 2 == 0 else "approved"
            commands.append(dict(e.suspension(), expectedRevision=revision, state=state))
            answers.append(e.manage(commands[-1]))
            assert answers[-1].get("state") == state, answers[-1]
        before = _relays(e)
        assert [row.after_revision for row in before] == list(range(3, 9))
        _check_database_rules(e, before)
        call = {"principalId": ADMIN_ID, "body": {"agentId": e.source.agent_id}}
        assert membership_call(e.journal, e.volume, call | {"operation": "reclaimMembership"}) == {
            "reclaimed": True
        }
        kept = _relays(e)
        assert [row.after_revision for row in kept] == [3, 5, 7, 8]
        verify = call | {"operation": "verifyMembership"}
        assert membership_call(e.journal, e.volume, verify) == {"verified": True}
        # Each exact retry gets its first answer, also when its relay is gone.
        for command, answer in zip(commands, answers, strict=True):
            assert e.manage(command) == answer
        # A command from before enrollment still has no proof.
        unavailable = {"error": "membership_capture_unavailable", "status": 409}
        assert e.manage(e.first_approval) == unavailable
        changed = dict(commands[1], reasonCode="another-reason")
        assert e.manage(changed) == {"error": "conflict", "status": 409}
        e.journal.pause_custodian()
        try:
            assert e.manage(commands[1]).get("status") == 503
        finally:
            e.journal.resume_custodian()
        assert _relays(e) == kept
        removal = dict(e.suspension(), expectedRevision=8, state="removed")
        assert e.manage(removal).get("state") == "removed"
        membership_call(e.journal, e.volume, call | {"operation": "reclaimMembership"})
        assert [row.after_revision for row in _relays(e)] == [3, 5, 7, 9]


def _relays(e: _Network) -> list[Any]:
    with e.operator.begin() as connection:
        return list(
            connection.execute(
                text("""
                    SELECT event_id,after_revision,terminal_receipt->>'recordHash' AS digest
                    FROM control.recovery_membership_changes ORDER BY after_revision
                """)
            ).all()
        )


def _check_database_rules(e: _Network, relays: list[Any]) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    unpublished = "UPDATE control.recovery_membership_changes SET terminal_receipt=NULL WHERE "
    spoils = {
        "none": "SELECT 1",
        "later-unpublished": unpublished + "after_revision>4",
        "earlier-unpublished": unpublished + "after_revision=3",
        "owner-behind": "UPDATE control.memberships SET revision=4",
        "no-state": ("UPDATE control.recovery_membership_changes SET capsule=capsule-'afterState'"),
    }
    tables = ("recovery_membership_changes", "memberships")
    with e.operator.begin() as connection:
        for name, spoil in spoils.items():
            # An approval that was replaced, a suspension, and the current approval.
            for row in (relays[1], relays[2], relays[5]):
                outer = connection.begin_nested()
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
                connection.exec_driver_sql(spoil)
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
                batch = {
                    "kind": "membership",
                    "keys": [row.event_id],
                    "hashes": [row.digest],
                    "operation": uuid4(),
                }
                connection.execute(SAVE, batch)
                if name == "none" and row == relays[1]:
                    released = connection.execute(RECLAIM, batch).all()
                    assert [value[1] for value in released] == [16384]
                else:
                    _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()
