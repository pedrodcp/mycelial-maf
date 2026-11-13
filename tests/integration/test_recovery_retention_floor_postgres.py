"""Qualify a captured original's first retention floor through the operator SDK."""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_floor_fixture import reconfigure_as_operator, retention_operator_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RETENTION_FLOOR_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed operator SDK, TLS PG and distinct-UID custody",
    ),
]


def test_original_floor_survives_later_policy_increase() -> None:
    """A published floor uses the first clock and cannot be undone by a later increase."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = source.provision(
            "retention_floor",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET principal_id=:id,"
                    "scopes=array_append(array_append(scopes,'owner:artifact:manage'),"
                    "'owner:policy:manage') WHERE principal_id=:old"
                ),
                {"id": principal, "old": UUID(int=301)},
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="retention-floor")
        with (
            source_profile(journal, settings) as runtime_volume,
            retention_operator_profile(journal, settings, migrator) as (admin_volume, service),
        ):
            journal.start_custodian()
            assert "error" not in collection_call(
                journal,
                runtime_volume,
                {"operation": "setup", "principalId": str(principal), "policy": policy},
            )
            request = {
                "operation": "register",
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": "floor-private-" + uuid4().hex,
                "classification": "floor-classification-" + uuid4().hex,
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
            }
            original = collection_call(journal, runtime_volume, request)
            assert original["readable"] is True
            collected = datetime.fromisoformat(original["retention"]["collectedAt"])
            first_deadline = datetime.fromisoformat(original["retention"]["deleteBy"])
            with operator.begin() as connection:
                before_revision = connection.execute(
                    text("SELECT revision FROM control.retention_policy WHERE singleton")
                ).scalar_one()
                metadata_hash = connection.execute(
                    text(
                        "SELECT metadata_sha256 FROM control.origin_contents WHERE artifact_id=:id"
                    ),
                    {"id": content},
                ).scalar_one()
            operation = str(uuid4())
            shortened = reconfigure_as_operator(
                journal,
                admin_volume,
                operation_id=operation,
                input_seconds=300,
            )
            assert shortened["operationId"] == operation
            assert shortened["publicationState"] == "published"
            repeated = reconfigure_as_operator(
                journal,
                admin_volume,
                operation_id=operation,
                input_seconds=300,
            )
            assert repeated["operationId"] == operation
            assert repeated["publicationState"] == "published"
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            floors = [
                entry["record"]
                for entry in records
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "original_retention_floor"
            ]
            assert len(floors) == 1
            assert str(request["privateValue"]) not in json.dumps(records)
            assert str(request["classification"]) not in json.dumps(records)
            floor = floors[0]
            capsule = floor["data"]
            assert floor["producerServiceId"] == service
            assert floor["scopes"] == ["deletion"]
            assert capsule["operationId"] == operation
            assert capsule["family"] == "original_collection"
            assert capsule["beforeRetentionRevision"] == before_revision
            assert capsule["afterRetentionRevision"] > before_revision
            assert capsule["coveredThroughRetentionRevision"] == before_revision
            assert capsule["floors"] == [{"contentClass": "input", "maximumSeconds": 300}]
            intents = [entry for entry in records if entry["recordHash"] == capsule["intentHash"]]
            assert len(intents) == 1
            assert intents[0]["record"]["phase"] == "intent"
            assert intents[0]["record"]["transactionId"] == floor["transactionId"]
            assert intents[0]["record"]["sequence"] < floor["sequence"]
            shortened_deadline = min(first_deadline, collected + timedelta(seconds=300))
            assert shortened_deadline < first_deadline
            increased = reconfigure_as_operator(
                journal,
                admin_volume,
                operation_id=str(uuid4()),
                input_seconds=settings.input_retention_seconds,
            )
            assert increased["publicationState"] == "published"
            # Public owner reads must retain the first metadata and honour the floor.
            retried = collection_call(journal, runtime_volume, request)
            assert retried["readable"] is True
            assert retried["retention"]["collectedAt"] == original["retention"]["collectedAt"]
            assert datetime.fromisoformat(retried["retention"]["deleteBy"]) == shortened_deadline
            with operator.begin() as connection:
                retained = connection.execute(
                    text(
                        "SELECT collected_at,delete_by,metadata_sha256 "
                        "FROM control.retained_contents WHERE content_id=:id"
                    ),
                    {"id": content},
                ).one()
                revision = connection.execute(
                    text("SELECT revision FROM control.retention_policy WHERE singleton")
                ).scalar_one()
            assert retained == (collected, shortened_deadline, metadata_hash)
            assert revision >= capsule["afterRetentionRevision"]
            after = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert [
                entry["record"]
                for entry in after
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "original_retention_floor"
            ] == floors
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
