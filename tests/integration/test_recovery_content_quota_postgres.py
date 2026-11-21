"""Exercise installed content release with accounting as the only capture profile."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.received_results import result_artifact_id
from mycelial.services.store import ControlStore
from tests.integration.test_received_artifacts_postgres import Environment
from tests.integration.test_received_results_postgres import RESULT, result_case
from tests.integration.test_recovery_quota_accounting_postgres import (
    _collection_quota_snapshot,
    _start_accounting_custodian,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_file_collection_fixture import (
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed owner SDK, TLS PostgreSQL and independent custody",
    ),
]


def test_accounting_only_content_waits_for_own_quota_terminal() -> None:
    """Hold inline reads and file admission across loss of the quota acknowledgement."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        _start_accounting_custodian(journal)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), UUID(int=301)
        inline, artifact = uuid4(), uuid4()
        settings, migrator = source.provision(
            "accounting_content", owner=owner.int, agent=UUID(journal.authority_id).int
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="accounting-content")
        identity: dict[str, Any] = {
            "principalId": str(principal),
            "captureAccounting": True,
            "accountingOnly": True,
        }
        with (
            source_profile(journal, settings) as source_volume,
            file_collection_volume(journal) as files,
        ):
            setup = collection_call(
                journal, source_volume, identity | {"operation": "setup", "policy": policy}
            )
            assert "policyRef" in setup, setup
            request = identity | {
                "contentId": str(inline),
                "privateValue": "accounting-only-fixture-" + uuid4().hex,
                "classification": "fixture",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
            }
            inline_call = request | {"operation": "register"}
            inline_fault = inline_call | {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "storage_adjustment",
            }
            pending = {"error": "journal_capture_pending", "status": 503}
            assert collection_call(journal, source_volume, inline_fault) == {
                "interruptedBeforeTerminal": True,
            }
            assert (
                collection_call(journal, source_volume, request | {"operation": "read"}) == pending
            )
            assert collection_call(journal, source_volume, inline_fault) == {
                "interruptedBeforeTerminal": True,
            }
            assert collection_call(journal, source_volume, inline_call).get("readable") is True

            upload = request | {
                "contentId": str(artifact),
                "repeat": 1,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
                },
            }
            reserve_fault = upload | {"stagingSeconds": 3, "interruptQuotaPhase": "reserve"}
            assert file_collection_call(journal, source_volume, files, reserve_fault) == {
                "interruptedBeforeQuotaTerminal": "reserve",
            }
            assert file_collection_entries(journal, files) == []
            with operator.begin() as connection:
                due_by = connection.execute(
                    text("""
                        SELECT due_by FROM control.artifacts
                        WHERE artifact_id=:id AND state='receiving'
                    """),
                    {"id": artifact},
                ).scalar_one()
            assert file_collection_call(journal, source_volume, files, reserve_fault) == {
                "interruptedBeforeQuotaTerminal": "reserve",
            }
            assert file_collection_entries(journal, files) == []
            # Existing staging deadlines prevent reclaiming a writer that may still own its slot.
            time.sleep(max(0, (due_by - datetime.now(UTC)).total_seconds()) + 0.05)

            complete_fault = upload | {"interruptQuotaPhase": "complete"}
            assert file_collection_call(journal, source_volume, files, complete_fault) == {
                "interruptedBeforeQuotaTerminal": "complete",
            }
            completed_file = file_collection_entries(journal, files)
            assert len(completed_file) == 1 and completed_file[0]["name"].endswith(".blob")
            for operation in ("manifest", "read"):
                assert (
                    file_collection_call(
                        journal, source_volume, files, upload | {"operation": operation}
                    )
                    == pending
                )
            assert file_collection_call(journal, source_volume, files, complete_fault) == {
                "interruptedBeforeQuotaTerminal": "complete",
            }
            assert file_collection_call(journal, source_volume, files, upload)["readable"] is True
            assert file_collection_entries(journal, files) == completed_file

            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            for quota_owner in (
                uuid5(inline, "registered-content"),
                uuid5(artifact, "artifact-reserve"),
                uuid5(artifact, "artifact-complete"),
            ):
                assert [
                    row["record"]["phase"]
                    for row in records
                    if row["record"]["data"].get("plan", {}).get("ownerOperationId")
                    == str(quota_owner)
                ] == ["intent", "commit"]
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def test_accounting_only_received_result_retries_before_release() -> None:
    """Hold a copied result until its exact intake quota proof publishes."""
    journal = RecoveryJournalFixture.start()
    source = operator = pools = None
    try:
        _start_accounting_custodian(journal)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, migrator = source.provision(
            "received_result_quota", owner=uuid4().int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        pools = DatabasePools(settings.database, "agent")
        principal = UUID(int=301)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.principals SET
                        scopes=array_append(scopes,'owner:artifact:manage')
                    WHERE principal_id=:id
                """),
                {"id": principal},
            )
        offer, stream, _ = result_case(
            Environment(settings, operator, pools, ControlStore(pools, settings))
        )
        binding = offer.binding
        origin = binding["originRefs"][0]
        artifact = result_artifact_id(
            settings.instance_id,
            UUID(binding["context"]["taskRef"]["taskId"]),
            {
                "ownerAgentId": origin["authorityAgentId"],
                "artifactId": origin["artifactId"],
                "sha256": origin["sha256"],
            },
        )
        request = {
            "operation": "received_result",
            "principalId": str(principal),
            "accountingOnly": True,
            "captureAccounting": True,
            "contentId": str(artifact),
            "privateValue": RESULT.decode(),
            "binding": binding,
            "decisions": offer.decisions,
            "retention": stream.retention,
        }
        fault = request | {
            "interruptBeforeTerminal": True,
            "interruptAccountingOperation": "storage_adjustment",
        }
        with source_profile(journal, settings) as volume:
            assert collection_call(journal, volume, fault) == {"interruptedBeforeTerminal": True}
            held = _collection_quota_snapshot(operator, artifact)
            assert held["registered"] and held["quota_relays"] == 1
            assert held["published_quota_relays"] == 0
            read = request | {"operation": "read"}
            assert collection_call(journal, volume, read) == {
                "error": "journal_capture_pending",
                "status": 503,
            }
            assert collection_call(journal, volume, fault) == {"interruptedBeforeTerminal": True}
            assert _collection_quota_snapshot(operator, artifact) == held

            manifest = collection_call(journal, volume, request)
            assert manifest["artifactRef"]["artifactId"] == str(artifact)
            assert collection_call(journal, volume, read) == {"readable": True}
            assert collection_call(journal, volume, request) == manifest
            assert _collection_quota_snapshot(operator, artifact) == held | {
                "published_quota_relays": 1,
            }
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert [
                row["record"]["phase"]
                for row in records
                if row["record"]["data"].get("plan", {}).get("ownerOperationId")
                == str(uuid5(artifact, "received-result"))
            ] == ["intent", "commit"]
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
