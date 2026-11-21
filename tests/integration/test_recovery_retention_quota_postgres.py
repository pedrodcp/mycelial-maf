"""Keep exact logical quota charged after mandatory source removal during a custody outage."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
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
        reason="requires installed source SDK, TLS PostgreSQL and independent custody",
    ),
]


def test_cleanup_retains_exact_charge_until_published_refund() -> None:
    """Remove expired content while custody is down and gate fresh use on signed refund."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, content, fresh = uuid4(), uuid4(), uuid4()
        principal = UUID(int=301)
        settings, migrator = source.provision(
            "retention_quota", owner=owner.int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.principals SET scopes=array_cat(scopes,
                        ARRAY['owner:artifact:manage','owner:policy:manage']) WHERE principal_id=:id
                """),
                {"id": principal},
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="retention-quota")
        identity = {
            "principalId": str(principal),
            "captureAccounting": True,
            "accountingOnly": True,
        }
        request = identity | {
            "operation": "register",
            "contentId": str(content),
            "privateValue": "quota-removal-private-" + uuid4().hex,
            "classification": "quota-removal",
            "contentClass": "input",
            "allowControl": True,
        }
        balance = text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
        with source_profile(journal, settings) as volume:
            journal.start_custodian()
            setup = collection_call(
                journal, volume, identity | {"operation": "setup", "policy": policy}
            )
            assert "policyRef" in setup, setup
            original = collection_call(
                journal,
                volume,
                request | {"deleteBy": (datetime.now(UTC) + timedelta(seconds=15)).isoformat()},
            )
            assert original.get("readable") is True, original
            expiry = datetime.fromisoformat(original["retention"]["deleteBy"])
            with operator.begin() as connection:
                prior = connection.execute(balance).scalar_one()
                amount = connection.execute(
                    text("""
                        SELECT octet_length(data)+control.retention_json_bytes(metadata)
                        FROM payload.origin_contents WHERE artifact_id=:id
                    """),
                    {"id": content},
                ).scalar_one()
            assert amount > 0
            command = identity | {
                "operation": "command_result",
                "independentCommandRevision": True,
                "command": {"commandId": str(uuid4()), "expectedRevision": 0},
                "privateValue": "ordinary-pending-private-" + uuid4().hex,
            }
            interrupted = collection_call(
                journal,
                volume,
                command | {"interruptAfterAccountingIntent": "storage_adjustment"},
            )
            assert interrupted == {"interruptedAfterAccountingIntent": True}
            journal.stop_custodian()
            wait_until = time.monotonic() + 16
            while datetime.now(UTC) < expiry and time.monotonic() < wait_until:
                time.sleep(0.05)
            assert datetime.now(UTC) >= expiry
            polled = collection_call(
                journal, volume, identity | {"operation": "poll_record_retention"}
            )
            assert polled == {"error": "journal_capture_pending", "status": 503}
            staged = text(
                "SELECT retention_metadata_bytes FROM control.storage_usage WHERE singleton"
            )
            with operator.begin() as connection:
                present = connection.execute(
                    text("SELECT 1 FROM payload.origin_contents WHERE artifact_id=:id"),
                    {"id": content},
                ).scalar_one_or_none()
                hold = connection.execute(
                    text("""
                        SELECT quota_refund_id,delete_by,payload_bytes_reclaimed,
                            quota_storage_bytes,quota_applied_at
                        FROM control.retention_removals
                        WHERE kind='registered_content' AND record_key=:key
                    """),
                    {"key": str(content)},
                ).one()
                assert present is None
                assert hold.quota_refund_id is not None
                assert hold[1:] == (expiry, amount, amount, None)
                assert connection.execute(balance).scalar_one() == prior
                assert connection.execute(staged).scalar_one() == 5120
            journal.start_custodian()
            refund = identity | {"operation": "publish_retention_quota_refund"}
            # The earlier signed business intent survives the mandatory charges.
            # Retry it while the cleanup batch still needs its own quota proof.
            assert collection_call(journal, volume, command) == {"value": command["privateValue"]}
            with operator.begin() as connection:
                prior = connection.execute(balance).scalar_one()
                assert connection.execute(staged).scalar_one() == 5120
            interrupted = collection_call(
                journal,
                volume,
                refund
                | {
                    "interruptBeforeTerminal": True,
                    "interruptAccountingOperation": "storage_adjustment",
                },
            )
            assert interrupted == {"interruptedBeforeTerminal": True}
            terminal = text("""
                SELECT terminal_receipt FROM control.recovery_accounting_changes
                WHERE change_id=:key
            """)
            with operator.begin() as connection:
                assert (
                    connection.execute(terminal, {"key": hold.quota_refund_id}).scalar_one() is None
                )
                assert connection.execute(balance).scalar_one() == prior - amount
                assert connection.execute(staged).scalar_one() == 0
            fresh_request = request | {
                "contentId": str(fresh),
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=3)).isoformat(),
            }
            denied = collection_call(journal, volume, fresh_request)
            assert denied == {"error": "journal_capture_pending", "status": 503}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                        {"id": fresh},
                    ).scalar_one_or_none()
                    is None
                )
                assert connection.execute(balance).scalar_one() == prior - amount
            assert collection_call(
                journal, volume, identity | {"operation": "publish_accounting_changes"}
            ) == {"completed": True}
            assert collection_call(journal, volume, refund) == {"completed": True}
            with operator.begin() as connection:
                receipt = connection.execute(terminal, {"key": hold.quota_refund_id}).scalar_one()
                assert receipt["phase"] == "commit"
                assert connection.execute(balance).scalar_one() == prior - amount
            page = read_record_page(journal, after_sequence=0, limit=64)
            refunds = [
                entry["record"]["data"]
                for entry in page["records"]
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("plan", {}).get("changeId")
                == str(hold.quota_refund_id)
            ]
            assert len(refunds) == 1
            assert refunds[0]["plan"]["before"]["payloadBytes"] == prior
            assert refunds[0]["after"]["payloadReleased"] == amount
            assert refunds[0]["after"]["payloadBytes"] == prior - amount
            assert refunds[0]["after"]["controlCharged"] == 32768 + 5120
            assert collection_call(journal, volume, fresh_request)["readable"] is True
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
