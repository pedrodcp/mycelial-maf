"""Exercise quota publication on the installed membership receipt boundary."""

from __future__ import annotations

import os
import platform
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.operator import register_membership_publisher
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed membership receipt SDK, TLS PostgreSQL and independent custody",
    ),
]


def _receipt_state(operator: Engine, publisher: UUID, agent: str, event: str) -> dict[str, Any]:
    with operator.begin() as connection:
        return dict(
            connection.execute(
                text("""
                    SELECT e.receipt,q.change_id,q.terminal_receipt IS NOT NULL AS published,
                        o.revision,o.state,o.blocked,s.control_bytes,s.payload_bytes
                    FROM control.membership_events e
                    JOIN control.membership_observations o ON o.agent_id=:agent
                    JOIN control.recovery_accounting_changes q
                      ON q.capsule#>>'{plan,requestSha256}'=e.body_sha256
                    CROSS JOIN control.storage_usage s
                    WHERE e.principal_id=:publisher AND e.event_id=:event AND s.singleton
                """),
                {"publisher": publisher, "agent": UUID(agent), "event": event},
            )
            .mappings()
            .one()
        )


def test_stale_membership_event_retry_waits_for_its_quota_terminal() -> None:
    """Keep the existing suspension and one receipt across source restarts."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["accounting", "fencing", "revocation"]
            if registration["role"] == "producer":
                registration["revocationFamilies"] = [
                    "membership_observations",
                    "policy_activations",
                ]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, network, publisher, agent_principal = uuid4(), uuid4(), uuid4(), uuid4()
        policy_owner = uuid4()
        settings, migrator = source.provision(
            "membership_quota",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=network.int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,
                        scopes,enabled,network_id)
                    VALUES(:publisher,:issuer,'quota-publisher','quota-publisher',
                        'network_service',ARRAY['network:membership:publish'],true,:network)
                """),
                {"publisher": publisher, "issuer": source.issuer, "network": network},
            )
            connection.execute(
                text("""
                    UPDATE control.principals SET principal_id=:owner,
                        scopes=array_append(scopes,'owner:policy:manage')
                    WHERE principal_id=:id
                """),
                {"owner": policy_owner, "id": UUID(int=301)},
            )
        register_membership_publisher(operator, network, publisher, agent_principal)
        changed_by = str(uuid4())

        def request(state: str, revision: int) -> dict[str, Any]:
            return {
                "principalId": str(publisher),
                "captureAccounting": True,
                "accountingOnly": True,
                "operation": "membership_event",
                "event": {
                    "sourceId": str(network),
                    "eventId": str(uuid4()),
                    "typeRef": {"name": "membership.changed", "version": "1"},
                    "payload": {
                        "networkId": str(network),
                        "agentId": settings.instance_id,
                        "ownerId": str(owner),
                        "principalId": str(agent_principal),
                        "state": state,
                        "revision": revision,
                        "changedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                        "changedByPrincipalId": changed_by,
                        "reasonCode": "authority_change",
                    },
                },
            }

        with source_profile(journal, settings) as volume:
            seed = collection_call(journal, volume, request("suspended", 2))
            assert seed.get("processingState") == "processed", seed
            stale = request("approved", 1)
            event = stale["event"]["eventId"]
            interrupted = stale | {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "storage_adjustment",
            }
            fault = {"interruptedBeforeTerminal": True}
            assert collection_call(journal, volume, interrupted) == fault
            held = _receipt_state(operator, publisher, settings.instance_id, event)
            assert (held["revision"], held["state"], held["blocked"]) == (2, "suspended", True)
            assert held["published"] is False
            assert held["receipt"]["eventRef"]["eventId"] == event

            assert collection_call(journal, volume, interrupted) == fault
            assert _receipt_state(operator, publisher, settings.instance_id, event) == held
            assert collection_call(journal, volume, stale) == held["receipt"]
            assert _receipt_state(operator, publisher, settings.instance_id, event) == held | {
                "published": True,
            }
            assert collection_call(journal, volume, stale) == held["receipt"]

            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert [
                row["record"]["phase"]
                for row in records
                if row["record"]["data"].get("plan", {}).get("changeId") == str(held["change_id"])
            ] == ["intent", "commit"]

            current = request("removed", 3) | {"capturePolicyAuthority": True}
            fault_settings = {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "storage_adjustment",
            }
            assert collection_call(journal, volume, current | fault_settings) == fault
            maintenance = current | {"operation": "publish_membership_changes"}
            assert collection_call(journal, volume, maintenance | fault_settings) == fault
            with operator.begin() as connection:
                assert connection.execute(
                    text("SELECT terminal_receipt IS NULL FROM control.recovery_authority_outbox")
                ).scalar_one()
            assert collection_call(journal, volume, maintenance) == {"completed": True}
            assert collection_call(journal, volume, current)["processingState"] == "processed"
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            terminal = [row["record"] for row in records if row["record"]["phase"] == "commit"]
            _, last_quota, last_observation = terminal[-3:]
            assert last_quota["data"]["plan"]["operation"] == "storage_adjustment"
            assert last_observation["data"]["kind"] == "membership_observed"
            assert (
                last_quota["data"]["plan"]["ownerOperationId"]
                == last_observation["data"]["changeId"]
            )

            owner_request = {
                "principalId": str(policy_owner),
                "captureAccounting": True,
                "accountingOnly": True,
                "capturePolicyAuthority": True,
            }
            policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
            policy.update(ownerId=str(owner), agentId=settings.instance_id, name="authority-quota")
            registered = collection_call(
                journal,
                volume,
                owner_request | {"operation": "setup", "policy": policy, "registerOnly": True},
            )
            activate = owner_request | {
                "operation": "activate_policy",
                "activation": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": "policy",
                    "definitionRef": registered["policyRef"],
                    "command": "activate",
                },
            }
            assert collection_call(journal, volume, activate | fault_settings) == fault
            current_policy = owner_request | {"operation": "current_policy"}
            assert collection_call(journal, volume, current_policy) == {
                "error": "journal_capture_pending",
                "status": 503,
            }
            assert collection_call(journal, volume, maintenance | fault_settings) == fault
            assert collection_call(journal, volume, maintenance) == {"completed": True}
            assert collection_call(journal, volume, activate)["state"] == "active"
            assert collection_call(journal, volume, current_policy)["state"] == "active"

            # One scope gap keeps later missing relays pending as well.
            journal.stop_custodian()
            denied = {"error": "journal_capture_pending", "status": 503}
            gaps = [request("approved", 1) | {"capturePolicyAuthority": True} for _ in range(2)]
            for item in gaps:
                assert collection_call(journal, volume, item) == denied
            journal.start_custodian()
            for item in gaps:
                assert collection_call(journal, volume, item) == denied
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.membership_events")
                    ).scalar_one()
                    == 5
                )
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_accounting_gaps")
                    ).scalar_one()
                    == 1
                )
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
