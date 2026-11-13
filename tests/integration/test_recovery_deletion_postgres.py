"""Capture mandatory inline expiry with trusted fixture identities and genuine TLS PG.

These SDK/database compatibility cases do not exercise or qualify production
OIDC/token/JWKS authentication; no identity provider or HTTP service is started.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import source_profile
from tools.recovery_deletion_fixture import owner_content_call, started_owner_poll
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELETION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed owner/retention SDK, TLS PG and distinct-UID custody",
    ),
]


@pytest.mark.parametrize("custody_outage", [False, True], ids=["online", "custody-outage"])
def test_inline_expiry_captures_obligation_and_observed_local_completion(
    custody_outage: bool,
) -> None:
    """Actual expiry and cleanup preserve original ledger and exact quota evidence."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for source in registry["authorities"][0]["sources"]:
            source["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = fixture.provision(
            "capture_deletion",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="deletion-capture")
        private_value = "excluded-journal-content-" + uuid4().hex
        request = {"principalId": str(principal), "contentId": str(content)}
        with source_profile(journal, settings) as volume:
            registered = owner_content_call(
                journal,
                volume,
                {
                    **request,
                    "operation": "register",
                    "policy": policy,
                    "privateValue": private_value,
                },
            )
            assert registered == {"readable": True}
            with operator.begin() as connection:
                ledger = dict(
                    connection.execute(
                        text("SELECT * FROM control.retained_contents WHERE content_id=:id"),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                expected_bytes = connection.execute(
                    text(
                        "SELECT octet_length(data)+control.retention_json_bytes(metadata) "
                        "FROM payload.origin_contents WHERE artifact_id=:id"
                    ),
                    {"id": content},
                ).scalar_one()
                before_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
            deadline = time.monotonic() + 12
            expired = None
            while time.monotonic() < deadline:
                expired = owner_content_call(journal, volume, {**request, "operation": "read"})
                if expired.get("error") == "content_expired":
                    break
                assert expired == {"readable": True}
                time.sleep(0.02)
            assert expired == {"error": "content_expired", "status": 410}
            if custody_outage:
                journal.stop_custodian()
            result = owner_content_call(journal, volume, {**request, "operation": "poll"})
            assert result == {"error": "journal_capture_pending", "status": 503}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM payload.origin_contents WHERE artifact_id=:id"),
                        {"id": content},
                    ).scalar_one()
                    == 0
                )
                unchanged = dict(
                    connection.execute(
                        text("SELECT * FROM control.retained_contents WHERE content_id=:id"),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                proof = dict(
                    connection.execute(
                        text(
                            "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                            "FROM control.retention_removals WHERE kind='registered_content' "
                            "AND record_key=:id"
                        ),
                        {"id": str(content)},
                    )
                    .mappings()
                    .one()
                )
                after_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
            assert unchanged == ledger
            assert proof["delete_by"] == ledger["delete_by"]
            assert proof["removed_at"] >= proof["delete_by"]
            assert proof["payload_bytes_reclaimed"] == expected_bytes
            assert after_bytes == before_bytes - expected_bytes
            if custody_outage:
                unpublished = owner_content_call(
                    journal, volume, {**request, "operation": "publish"}
                )
                assert unpublished == {"error": "journal_capture_pending", "status": 503}
                with operator.begin() as connection:
                    health = connection.execute(
                        text("SELECT state,failures FROM control.retention_health WHERE singleton")
                    ).one()
                    assert health.state == "cleanup_failed" and health.failures >= 1
                # Local cleanup already committed. Independent publication
                # retries from its retained proof, without repeating removal.
                journal.start_custodian()
            published = owner_content_call(journal, volume, {**request, "operation": "publish"})
            assert published == {"pending": False}
            resumed = owner_content_call(journal, volume, {**request, "operation": "poll"})
            assert "error" not in resumed
            with operator.begin() as connection:
                health = connection.execute(
                    text("SELECT state,failures FROM control.retention_health WHERE singleton")
                ).one()
                assert health.state == "healthy" and health.failures == 0
                assert (
                    connection.execute(
                        text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                    ).scalar_one()
                    == after_bytes
                )
            signed = read_record_page(journal, after_sequence=0, limit=64)["records"]
            obligations = [
                entry
                for entry in signed
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"]["kind"] == "content_expiry_obligated"
            ]
            completions = [
                entry
                for entry in signed
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"]["kind"] == "content_local_removed"
            ]
            assert len(obligations) == len(completions) == 1
            obligation, completion = obligations[0]["record"], completions[0]["record"]
            assert obligation["sequence"] < completion["sequence"]
            assert obligation["scopes"] == completion["scopes"] == ["deletion"]
            for record in (obligation, completion):
                assert record["authorityRef"] == {"kind": "agent", "id": settings.instance_id}
                assert record["entities"] == [{"family": "registered_content", "id": str(content)}]
                assert record["data"]["contentId"] == str(content)
                assert not {"metadata", "payload", "body", "value"} & set(record["data"])
            bound = obligation["data"]
            assert bound["contentSha256"] == hashlib.sha256(private_value.encode()).hexdigest()
            assert bound["metadataSha256"] == ledger["metadata_sha256"]
            assert bound["contentClass"] == ledger["content_class"]
            assert datetime.fromisoformat(bound["collectedAt"]) == ledger["collected_at"]
            assert datetime.fromisoformat(bound["originalDeleteBy"]) == ledger["delete_by"]
            assert datetime.fromisoformat(bound["effectiveDeleteBy"]) == proof["delete_by"]
            assert set(bound["sourceIds"]) == {str(item) for item in ledger["source_ids"]}
            assert completion["data"]["obligationBindingSha256"] == obligation["bindingSha256"]
            assert private_value not in json.dumps(signed)
            assert owner_content_call(journal, volume, {**request, "operation": "read"}) == {
                "error": "content_expired",
                "status": 410,
            }
            journal.restart_custodian()
            replayed = owner_content_call(journal, volume, {**request, "operation": "poll"})
            assert "error" not in replayed
            assert owner_content_call(journal, volume, {**request, "operation": "publish"}) == {
                "pending": False
            }
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == signed
            omitted = owner_content_call(
                journal,
                volume,
                {
                    **request,
                    "operation": "poll",
                    "omitJournalProfile": True,
                },
            )
            assert omitted == {"error": "journal_capture_pending", "status": 503}
            restored = owner_content_call(journal, volume, {**request, "operation": "poll"})
            assert "error" not in restored
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == signed
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


def test_stopped_custodian_cannot_delay_required_inline_payload_removal() -> None:
    """Observe committed removal within two seconds while real custody stays SIGSTOPped."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for source in registry["authorities"][0]["sources"]:
            source["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = fixture.provision(
            "capture_slow_custody",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="deletion-capture")
        private_value = "excluded-journal-content-" + uuid4().hex
        request = {"principalId": str(principal), "contentId": str(content)}
        with source_profile(journal, settings) as volume:
            registered = owner_content_call(
                journal,
                volume,
                {
                    **request,
                    "operation": "register",
                    "policy": policy,
                    "privateValue": private_value,
                },
            )
            assert registered == {"readable": True}
            with operator.begin() as connection:
                ledger = dict(
                    connection.execute(
                        text("SELECT * FROM control.retained_contents WHERE content_id=:id"),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                expected_bytes = connection.execute(
                    text(
                        "SELECT octet_length(data)+control.retention_json_bytes(metadata) "
                        "FROM payload.origin_contents WHERE artifact_id=:id"
                    ),
                    {"id": content},
                ).scalar_one()
                before_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
            deadline = time.monotonic() + 12
            expired = None
            while time.monotonic() < deadline:
                expired = owner_content_call(journal, volume, {**request, "operation": "read"})
                if expired.get("error") == "content_expired":
                    break
                assert expired == {"readable": True}
                time.sleep(0.02)
            assert expired == {"error": "content_expired", "status": 410}
            paused = True
            try:
                journal.pause_custodian()
                with started_owner_poll(journal, volume, request):
                    try:
                        # The helper observed the public SDK entry marker, so
                        # Docker startup time is outside this below-RPC-timeout bound.
                        deadline = time.monotonic() + 2
                        observed = (False, False)
                        while time.monotonic() < deadline:
                            with operator.begin() as connection:
                                observed = tuple(
                                    connection.execute(
                                        text(
                                            "SELECT NOT EXISTS(SELECT 1 "
                                            "FROM payload.origin_contents "
                                            "WHERE artifact_id=:id),EXISTS(SELECT 1 FROM "
                                            "control.retention_removals "
                                            "WHERE kind='registered_content' "
                                            "AND record_key=:key)"
                                        ),
                                        {"id": content, "key": str(content)},
                                    ).one()
                                )
                            if observed == (True, True):
                                break
                            time.sleep(0.01)
                        assert journal.custodian_is_stopped()
                        assert observed == (True, True), (
                            "expired payload/proof did not commit within two seconds "
                            "while custody was kernel-stopped"
                        )
                        with operator.begin() as connection:
                            unchanged = dict(
                                connection.execute(
                                    text(
                                        "SELECT * FROM control.retained_contents "
                                        "WHERE content_id=:id"
                                    ),
                                    {"id": content},
                                )
                                .mappings()
                                .one()
                            )
                            reclaimed = connection.execute(
                                text(
                                    "SELECT payload_bytes_reclaimed "
                                    "FROM control.retention_removals "
                                    "WHERE kind='registered_content' AND record_key=:key"
                                ),
                                {"key": str(content)},
                            ).scalar_one()
                            current_bytes = connection.execute(
                                text(
                                    "SELECT payload_bytes FROM control.storage_usage "
                                    "WHERE singleton"
                                )
                            ).scalar_one()
                        assert unchanged == ledger
                        assert reclaimed == expected_bytes
                        assert current_bytes == before_bytes - expected_bytes
                    finally:
                        # Resume before the async context joins even when the
                        # mandatory-removal assertion fails. No daemon is left stopped.
                        journal.resume_custodian()
                        paused = False
            finally:
                if paused:
                    journal.resume_custodian()
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()
