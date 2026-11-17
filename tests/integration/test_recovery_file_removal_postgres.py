"""Observe independently retained evidence of real expiry removal from a private volume."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_file_collection_fixture import (
    file_collection_actor,
    file_collection_actor_result,
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A72", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FILE_REMOVAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed file SDK, real private-volume expiry, TLS PG and custody",
    ),
]


@pytest.mark.parametrize(
    "fault", ["none", "read-only-volume", "custody-paused", "precommit-source-exit"]
)
def test_available_file_expiry_publishes_exact_local_namespace_removal(fault: str) -> None:
    """An actual unlink/fsync and SQL finalization have distinct durable file evidence."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    sql_gate = None
    paused = False
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = source.provision(
            "captured_file_removal",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 2, control=False)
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="file-removal")
        with (
            source_profile(journal, settings) as source_volume,
            file_collection_volume(journal) as file_volume,
        ):
            setup = collection_call(
                journal,
                source_volume,
                {
                    "operation": "setup",
                    "principalId": str(principal),
                    "policy": policy,
                },
            )
            assert "error" not in setup
            request: dict[str, Any] = {
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": "private-file-removal-" + uuid4().hex,
                "repeat": 1024,
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {
                        "agentId": settings.instance_id,
                        "goalId": str(uuid4()),
                    },
                },
                "deleteBy": (datetime.now(UTC) + timedelta(seconds=12)).isoformat(),
            }
            data = request["privateValue"].encode() * request["repeat"]
            created = file_collection_call(journal, source_volume, file_volume, request)
            assert created["complete"] is True and created["readable"] is True
            assert len(file_collection_entries(journal, file_volume)) == 1
            before = read_record_page(journal, after_sequence=0, limit=64)["records"]
            available = [
                entry
                for entry in before
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "file_collection_available"
            ]
            assert len(available) == 1
            plans = [
                entry["record"]["data"]["collectionPlan"]
                for entry in before
                if entry["record"]["phase"] == "intent"
                and entry["record"]["data"].get("kind") == "file_collection_planned"
            ]
            assert len(plans) == 1
            plan = plans[0]
            assert available[0]["record"]["data"]["contentSha256"] == plan["contentSha256"]
            assert available[0]["record"]["data"]["metadataSha256"] == plan["metadataSha256"]
            assert plan["sizeBytes"] == len(data)
            deadline = time.monotonic() + 18
            while True:
                read = file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "read"}
                )
                if "error" in read:
                    assert read == {"error": "content_expired", "status": 410}
                    break
                assert time.monotonic() < deadline, "file did not reach its original expiry"
                time.sleep(0.05)
            if fault == "read-only-volume":
                denied = file_collection_call(
                    journal,
                    source_volume,
                    file_volume,
                    {**request, "operation": "poll"},
                    read_only_volume=True,
                )
                assert "error" not in denied
                health = file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "status"}
                )
                assert health["state"] == "cleanup_failed" and health["failures"] >= 1
                assert len(file_collection_entries(journal, file_volume)) == 1
                with operator.begin() as connection:
                    assert connection.execute(
                        text("SELECT reserved_bytes FROM control.artifacts WHERE artifact_id=:id"),
                        {"id": content},
                    ).scalar_one() == len(data)
                    assert (
                        connection.execute(
                            text(
                                "SELECT count(*) FROM control.retention_removals "
                                "WHERE record_key=:key"
                            ),
                            {"key": str(content)},
                        ).scalar_one()
                        == 0
                    )
                assert file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "publish"}
                ) == {"pending": False}
                assert read_record_page(journal, after_sequence=0, limit=64)["records"] == before
                # Publication cannot clear an unrelated actual filesystem failure.
                assert (
                    file_collection_call(
                        journal, source_volume, file_volume, {**request, "operation": "status"}
                    )["state"]
                    == "cleanup_failed"
                )
            if fault == "precommit-source-exit":
                gate_key = 73203112
                with operator.begin() as connection:
                    # Only a generated canonical UUID selects this real SQL
                    # scheduling fault. No authority or proof is fabricated.
                    connection.exec_driver_sql(f"""
                        CREATE FUNCTION control.file_removal_proof_gate() RETURNS trigger
                        LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$ BEGIN
                            IF NEW.kind='registered_content'
                                AND NEW.record_key='{content}' THEN
                                PERFORM pg_advisory_xact_lock(73203112);
                            END IF;
                            RETURN NEW;
                        END $$;
                        CREATE TRIGGER file_removal_proof_fault
                            BEFORE INSERT ON control.retention_removals FOR EACH ROW
                            EXECUTE FUNCTION control.file_removal_proof_gate();
                    """)  # noqa: S608 -- generated canonical UUID, not external input.
                sql_gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
                sql_gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
                with file_collection_actor(
                    journal,
                    source_volume,
                    file_volume,
                    {**request, "operation": "poll", "gated": True},
                ) as actor:
                    try:
                        deadline = time.monotonic() + 10
                        blocked = None
                        while blocked is None:
                            with operator.begin() as connection:
                                blocked = connection.execute(
                                    text(
                                        "SELECT a.pid FROM pg_locks l "
                                        "JOIN pg_stat_activity a USING(pid) "
                                        "WHERE l.locktype='advisory' AND l.objid=:key "
                                        "AND NOT l.granted AND a.usename=:role"
                                    ),
                                    {"key": gate_key, "role": settings.database.role},
                                ).scalar_one_or_none()
                            assert actor.process.poll() is None
                            assert time.monotonic() < deadline, (
                                "source missed actual proof SQL gate"
                            )
                            time.sleep(0.01)
                        assert file_collection_entries(journal, file_volume) == []
                        with operator.begin() as connection:
                            assert (
                                connection.execute(
                                    text(
                                        "SELECT count(*) FROM control.retention_removals "
                                        "WHERE record_key=:key"
                                    ),
                                    {"key": str(content)},
                                ).scalar_one()
                                == 0
                            )
                            assert connection.execute(
                                text(
                                    "SELECT reserved_bytes FROM control.artifacts "
                                    "WHERE artifact_id=:id"
                                ),
                                {"id": content},
                            ).scalar_one() == len(data)
                        assert (
                            read_record_page(journal, after_sequence=0, limit=64)["records"]
                            == before
                        )
                    finally:
                        # Kill before its SQL statement can return and before
                        # source COMMIT; actual unlink/fsync already occurred.
                        actor.kill()
                        sql_gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                sql_gate.close()
                sql_gate = None
                deadline = time.monotonic() + 5
                while True:
                    with operator.begin() as connection:
                        gone = connection.execute(
                            text(
                                "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"
                            ),
                            {"pid": blocked},
                        ).scalar_one()
                    if gone:
                        break
                    assert time.monotonic() < deadline, "old SQL transaction did not terminate"
                    time.sleep(0.01)
                with operator.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT count(*) FROM control.retention_removals "
                                "WHERE record_key=:key"
                            ),
                            {"key": str(content)},
                        ).scalar_one()
                        == 0
                    )
                    assert connection.execute(
                        text("SELECT reserved_bytes FROM control.artifacts WHERE artifact_id=:id"),
                        {"id": content},
                    ).scalar_one() == len(data)
                # Retry must fsync the same directory even with names already
                # absent; only its actual SQL proof may release the reservation.
            if fault == "custody-paused":
                journal.pause_custodian()
                paused = True
                with file_collection_actor(
                    journal, source_volume, file_volume, {**request, "operation": "poll"}
                ) as actor:
                    # The real socket client waits five seconds for an RPC.
                    # Local-only cleanup/health must return before that deadline.
                    actor.process.wait(timeout=4)
                    pending = file_collection_actor_result(actor)
            else:
                pending = file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "poll"}
                )
            assert pending == {"error": "journal_capture_pending", "status": 503}
            assert file_collection_entries(journal, file_volume) == []
            with operator.begin() as connection:
                file_proof = connection.execute(
                    text(
                        "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                        "FROM control.retention_removals WHERE kind='artifact' AND record_key=:key"
                    ),
                    {"key": str(content)},
                ).one()
                metadata_proof = connection.execute(
                    text(
                        "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                        "FROM control.retention_removals "
                        "WHERE kind='registered_content' AND record_key=:key"
                    ),
                    {"key": str(content)},
                ).one()
                assert (
                    connection.execute(
                        text("SELECT reserved_bytes FROM control.artifacts WHERE artifact_id=:id"),
                        {"id": content},
                    ).scalar_one()
                    == 0
                )
            if paused:
                # Mandatory local removal has committed even though a real
                # independent publication attempt must fail while SIGSTOPped.
                assert file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "publish"}
                ) == {"error": "journal_capture_pending", "status": 503}
                journal.resume_custodian()
                paused = False
            published = file_collection_call(
                journal, source_volume, file_volume, {**request, "operation": "publish"}
            )
            assert published == {"pending": False}
            after = read_record_page(journal, after_sequence=0, limit=64)["records"]
            obligations = [
                entry["record"]
                for entry in after
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "content_expiry_obligated"
                and entry["record"]["data"].get("contentId") == str(content)
            ]
            removals = [
                entry["record"]
                for entry in after
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "content_local_removed"
                and entry["record"]["data"].get("contentId") == str(content)
            ]
            assert len(obligations) == len(removals) == 1
            obligation, removal = obligations[0], removals[0]
            bound, capsule = obligation["data"], removal["data"]
            # The already durable first file plan and actual availability bind
            # this unchanged obligation without inventing a new wire kind.
            assert (
                bound["contentSha256"] == plan["contentSha256"] == hashlib.sha256(data).hexdigest()
            )
            assert bound["metadataSha256"] == plan["metadataSha256"]
            assert bound["sourceIds"] == plan["sourceIds"] == []
            for field in ("collectedAt", "originalDeleteBy", "effectiveDeleteBy"):
                assert datetime.fromisoformat(bound[field]) == datetime.fromisoformat(plan[field])
            assert capsule["obligationBindingSha256"] == obligation["bindingSha256"]
            assert capsule["contentId"] == plan["contentId"] == str(content)
            assert datetime.fromisoformat(capsule["deleteBy"]) == metadata_proof.delete_by
            assert datetime.fromisoformat(capsule["removedAt"]) == metadata_proof.removed_at
            # Provenance metadata is logical SQL payload; it is not file size.
            assert capsule["payloadBytesReclaimed"] == metadata_proof.payload_bytes_reclaimed
            assert metadata_proof.delete_by == file_proof.delete_by
            assert metadata_proof.removed_at <= file_proof.removed_at
            assert available[0]["record"]["sequence"] < obligation["sequence"] < removal["sequence"]
            serialized = json.dumps(after)
            assert request["privateValue"] not in serialized
            journal.restart_custodian()
            assert read_restore_prefix(journal)["records"] == after
            assert (
                file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "publish"}
                )
                == published
            )
            assert file_collection_entries(journal, file_volume) == []
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == after
    finally:
        if sql_gate is not None:
            sql_gate.close()
        if paused:
            journal.resume_custodian()
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
