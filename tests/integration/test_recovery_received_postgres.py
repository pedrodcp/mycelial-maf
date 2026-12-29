"""Capture received bytes through the installed SDK and real task/original authority services."""

from __future__ import annotations

import json
import os
import platform
import selectors
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg.sql
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_worker_artifact_input_postgres import allocation_case as allocation_case
from tests.integration.test_worker_artifact_input_postgres import artifact_task
from tests.integration.test_worker_artifact_input_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_worker_artifact_input_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_worker_artifact_input_postgres import (
    work_environment as work_environment,
)
from tools.recovery_file_collection_fixture import (
    file_collection_actor_result,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_received_fixture import received_actor, received_call

pytestmark = [
    pytest.mark.acceptance("A19", "A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RECEIVED_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed received SDK, real peer/OIDC services, TLS PG, and custody",
    ),
]

CAPTURED_PROVIDER = {
    "acceptance": 60,
    "candidates": 3,
    "artifact_input": True,
    "capture_provider": True,
    "capture_provider_checkpoint": True,
    "custody_bytes": 67108864,
}


def _request(e: WorkEnvironment, *, derived: bool = False) -> tuple[dict[str, Any], dict[str, Any]]:
    """Obtain a real accepted task and its independently authorized artifact offer."""
    data = b"received-capture-private-value\n"
    source = None
    if derived:
        owner = e.disclosure.case[2]
        parent = e.disclosure.origins.register_original(
            owner,
            uuid4(),
            data,
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=2),
            allow_minimal_control=True,
        )
        source = e.disclosure.origins.register_derived(
            owner,
            uuid4(),
            data,
            sources=(parent.artifact_id,),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=2),
            allow_minimal_control=True,
        )
    task, source, offer = artifact_task(e, data, source=source)
    # Keep source publication under the named SDK process. The service's
    # maintenance publisher could otherwise complete an intentionally lost ACK.
    e.disclosure.case[0].fixture.docker("stop", "--time", "1", e.container)
    return task, {
        "privateValue": data.decode(),
        "binding": offer.binding,
        "decisions": offer.decisions,
        "retention": source.retention,
        "sourceRef": {
            "ownerAgentId": source.origin_ref["authorityAgentId"],
            "artifactId": source.origin_ref["artifactId"],
            "sha256": source.origin_ref["sha256"],
        },
    }


def _records(e: WorkEnvironment, kind: str) -> list[dict[str, Any]]:
    """Read bounded independent records without consulting source-local progress."""
    assert e.provider_journal is not None
    return [
        item
        for item in read_record_page(e.provider_journal, after_sequence=0, limit=64)["records"]
        if item["record"]["data"].get("kind") == kind
    ]


@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_collection_has_prior_intent_and_available_proof_before_acknowledgement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    task, request = _request(e)
    data = request["privateValue"].encode()
    with file_collection_volume(journal) as files:
        received = received_call(journal, e.container, files, request)
        assert received.get("readable") is True, received
        assert received["sizeBytes"] == len(data)
        assert received["receipt"]["taskRef"] == task["taskRef"]
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        intents = [
            item
            for item in records
            if item["record"]["data"].get("kind") == "received_collection_planned"
        ]
        completions = [
            item
            for item in records
            if item["record"]["data"].get("kind") == "received_collection_available"
        ]
        assert len(intents) == len(completions) == 1
        assert intents[0]["record"]["sequence"] < completions[0]["record"]["sequence"]
        assert completions[0]["record"]["data"]["intentHash"] == intents[0]["recordHash"]
        assert (
            received["retention"]["collectedAt"]
            == intents[0]["record"]["data"]["collectionPlan"]["collectedAt"]
        )
        assert data.decode() not in json.dumps(records)
        assert received_call(journal, e.container, files, request) == received
        with e.operator.begin() as connection:
            principal = connection.execute(
                text(
                    "SELECT principal_id FROM control.principals "
                    "WHERE kind='owner_service' AND enabled"
                )
            ).scalar_one()
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes="
                    "array_append(scopes,'owner:artifact:manage') WHERE principal_id=:id"
                ),
                {"id": principal},
            )
        derived = received_call(
            journal,
            e.container,
            files,
            {
                "operation": "derive",
                "principalId": str(principal),
                "contentId": str(uuid4()),
                "parentId": received["receipt"]["artifactRef"]["artifactId"],
                "privateValue": "received-derived-private-value",
                "classification": received["retention"]["classification"],
                "deleteBy": received["retention"]["deleteBy"],
            },
        )
        assert derived.get("readable") is True, derived
        assert derived["retention"]["deleteBy"] == received["retention"]["deleteBy"]
        assert all(
            ref in derived["retention"]["originRefs"] for ref in received["retention"]["originRefs"]
        )
        journal.restart_custodian()
        assert (
            read_restore_prefix(journal)["records"]
            == read_record_page(journal, after_sequence=0, limit=64)["records"]
        )
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        e.operator.dispose()
        fixture = e.disclosure.case[0].fixture
        fixture.docker("stop", "--time", "1", e.container)
        with fixture._disk_lock:
            fixture._disk_databases = [
                database
                for database in fixture._disk_databases
                if database.name != e.settings.database.name
            ]
            with fixture.connect() as connection:
                connection.execute(
                    psycopg.sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                        psycopg.sql.Identifier(e.settings.database.name)
                    )
                )
    # The private file volume and the provider database are now absent.
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_relays_go_only_after_their_content_is_removed(
    work_environment: WorkEnvironment,
) -> None:
    """The plan stays for the life of the content, and a late copy cannot start again."""
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _task, request = _request(e)

    def relays() -> tuple[int, int]:
        with e.operator.begin() as connection:
            received, staging = connection.execute(
                text(
                    "SELECT (SELECT count(*) FROM control.recovery_received_collections),"
                    "(SELECT count(*) FROM control.recovery_file_staging)"
                )
            ).one()
        return int(received), int(staging)

    def peer_charge() -> tuple[int, int]:
        """Return the sender's total, and the part that these two relays hold in it."""
        with e.operator.begin() as connection:
            total, held = connection.execute(
                text("""
                    SELECT (SELECT u.control_bytes FROM control.publication_usage u
                            JOIN control.principals p USING(principal_id)
                            WHERE p.agent_id=:agent),
                        (SELECT coalesce(sum(c.control_bytes),0)
                            FROM control.recovery_relay_charges c
                            JOIN control.principals p ON p.principal_id=c.publisher_id
                            WHERE p.agent_id=:agent
                                AND c.relay_kind IN ('received_collection','file_staging'))
                """),
                {"agent": UUID(request["binding"]["senderAgentId"])},
            ).one()
        return int(total), int(held)

    with file_collection_volume(journal) as files:
        received = received_call(journal, e.container, files, request)
        assert received.get("readable") is True, received
        reclaim = {"operation": "reclaim_content"}
        assert received_call(journal, e.container, files, reclaim) == {"reclaimed": True}
        assert relays() == (1, 1)
        # The sender caused both relays, so they count against its own limit.
        total, held = peer_charge()
        assert held == 65536 - 12288 + 24576
        due = datetime.fromisoformat(received["retention"]["deleteBy"])
        wait = (due - datetime.now(UTC)).total_seconds() + 1
        assert wait < 240
        time.sleep(max(0.0, wait))
        polled = received_call(journal, e.container, files, {"operation": "poll"})
        # The file is gone now. A poll reports 503 until its removal proof is published.
        assert polled.get("status") in {None, 503}, polled
        assert received_call(journal, e.container, files, {"operation": "publish"}) == {
            "pending": False
        }
        polled = received_call(journal, e.container, files, {"operation": "poll"})
        assert "error" not in polled, polled
        assert received_call(journal, e.container, files, reclaim) == {"reclaimed": True}
        assert relays() == (0, 0)
        assert peer_charge() == (total - held, 0)
        assert "error" in received_call(journal, e.container, files, request)
        assert relays() == (0, 0)
        assert len(_records(e, "received_collection_planned")) == 1


@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_failures_keep_first_bounds_and_publication_gates_concurrent_retry(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _task, request = _request(e)
    request["maximumBytes"] = 1024
    with file_collection_volume(journal) as files:
        journal.pause_custodian()
        try:
            refused = received_call(journal, e.container, files, request)
            assert refused.get("status") == 503, refused
            with e.operator.begin() as connection:
                assert (
                    connection.execute(text("SELECT count(*) FROM control.artifacts")).scalar_one()
                    == 0
                )
                first_plan = connection.execute(
                    text("SELECT collection_plan FROM control.recovery_received_collections")
                ).scalar_one()
        finally:
            journal.resume_custodian()
        with e.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.received_sql_fault() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_sql_abort'; END $$;
                CREATE TRIGGER received_sql_fault AFTER INSERT ON control.artifacts
                    FOR EACH ROW EXECUTE FUNCTION control.received_sql_fault();
            """)
            )
        refused = received_call(journal, e.container, files, request)
        assert refused == {"error": "artifact_storage_unavailable", "status": 503}, refused
        with e.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.artifacts")).scalar_one() == 0
            )
            connection.execute(
                text(
                    "DROP TRIGGER received_sql_fault ON control.artifacts; "
                    "DROP FUNCTION control.received_sql_fault()"
                )
            )
        refused = received_call(journal, e.container, files, request | {"corruptStream": True})
        assert refused == {"error": "artifact_digest_mismatch", "status": 400}, refused
        assert file_collection_entries(journal, files) == []
        failed = _records(e, "file_staging_finished")
        assert len(failed) == 1 and failed[0]["record"]["data"]["namespaceRemoved"] is True
        interrupted = received_call(
            journal, e.container, files, request | {"interruptBeforeTerminal": True}
        )
        assert interrupted == {"interruptedBeforeTerminal": True}, interrupted
        denied = received_call(journal, e.container, files, request | {"operation": "read"})
        assert denied == {"error": "journal_capture_pending", "status": 503}, denied
        assert len(_records(e, "received_collection_planned")) == 1
        assert _records(e, "received_collection_available") == []
        journal.restart_custodian()
        with ThreadPoolExecutor(max_workers=2) as callers:
            responses = list(
                callers.map(lambda _: received_call(journal, e.container, files, request), range(2))
            )
        succeeded = [response for response in responses if response.get("readable") is True]
        assert succeeded, responses
        assert all(
            response in succeeded
            or response
            == {
                "error": "artifact_capacity",
                "status": 429,
            }
            for response in responses
        ), responses
        assert received_call(journal, e.container, files, request) == succeeded[0]
        assert succeeded[0]["retention"]["collectedAt"] == first_plan["collectedAt"]
        assert len(_records(e, "received_collection_available")) == 1


@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_abandoned_received_copy_cleans_during_custody_outage_and_reuses_the_first_clock(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _task, request = _request(e)
    request["stagingSeconds"] = 5
    with file_collection_volume(journal) as files:
        with received_actor(
            journal, e.container, files, request | {"pauseAfterCreate": True}
        ) as actor:
            assert actor.process.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(actor.process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20)
                assert json.loads(actor.process.stdout.readline()) == {"stagingPaused": True}
            journal._run("kill", "--signal", "STOP", actor.name)
            try:
                with e.operator.begin() as connection:
                    token, due, content, reserved = connection.execute(
                        text(
                            "SELECT token,due_by,artifact_id,reserved_bytes FROM control.artifacts"
                        )
                    ).one()
                    first_plan = connection.execute(
                        text("SELECT collection_plan FROM control.recovery_received_collections")
                    ).scalar_one()
                assert reserved > 0
                time.sleep(max(0, (due - datetime.now(UTC)).total_seconds()) + 0.1)
                journal.pause_custodian()
                try:
                    refused = received_call(journal, e.container, files, {"operation": "poll"})
                    assert refused.get("status") == 503, refused
                    assert file_collection_entries(journal, files) == []
                    with e.operator.begin() as connection:
                        assert connection.execute(
                            text(
                                "SELECT state,reserved_bytes FROM control.artifacts "
                                "WHERE artifact_id=:id"
                            ),
                            {"id": content},
                        ).one() == ("failed", 0)
                finally:
                    journal.resume_custodian()
                assert received_call(journal, e.container, files, {"operation": "publish"}) == {
                    "pending": False
                }
                assert (
                    _records(e, "file_staging_finished")[0]["record"]["data"]["outcome"]
                    == "abandoned"
                )
                retried = received_call(journal, e.container, files, request)
                assert retried.get("readable") is True, retried
                assert retried["retention"]["collectedAt"] == first_plan["collectedAt"]
                with e.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT token FROM control.artifacts WHERE artifact_id=:id"),
                            {"id": content},
                        ).scalar_one()
                        != token
                    )
            finally:
                journal._run("kill", "--signal", "CONT", actor.name, check=False)
            old = file_collection_actor_result(actor)
            assert old.get("status") == 410, old


@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_retry_honours_the_current_sender_bound_without_replacing_first_metadata(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _task, request = _request(e)
    with file_collection_volume(journal) as files:
        refused = received_call(journal, e.container, files, request | {"corruptStream": True})
        assert refused == {"error": "artifact_digest_mismatch", "status": 400}, refused
        first = _records(e, "received_collection_planned")[0]["record"]["data"]["collectionPlan"]
        current_end = (datetime.now(UTC) + timedelta(seconds=20)).isoformat().replace("+00:00", "Z")
        assert datetime.fromisoformat(current_end) < datetime.fromisoformat(
            first["effectiveDeleteBy"]
        )
        tightened = request | {"retention": request["retention"] | {"deleteBy": current_end}}
        received = received_call(journal, e.container, files, tightened)
        assert received.get("readable") is True, received
        assert received["retention"]["collectedAt"] == first["collectedAt"]
        assert received["retention"]["deleteBy"] == current_end
        assert received["receipt"]["deleteBy"] == current_end
        terminal = _records(e, "received_collection_available")[0]["record"]["data"]
        assert terminal["collectionPlan"] == first
        assert terminal["effectiveDeleteBy"] == current_end
        stages = _records(e, "file_staging_finished")
        assert stages[-1]["record"]["data"]["effectiveDeleteBy"] == current_end
        with e.operator.begin() as connection:
            stored = connection.execute(
                text("SELECT p.origin_metadata->'retention'->>'deleteBy' FROM payload.artifacts p")
            ).scalar_one()
        assert stored == first["effectiveDeleteBy"]


@pytest.mark.parametrize("boundary", ["planning", "staging"])
@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_planning_locks_storage_before_task_and_allows_concurrent_owner_cancellation(
    work_environment: WorkEnvironment,
    boundary: str,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    task, request = _request(e)
    with file_collection_volume(journal) as files:
        with received_actor(
            journal, e.container, files, request | {"pauseAfterTaskGuard": boundary}
        ) as actor:
            assert actor.process.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(actor.process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20)
                assert json.loads(actor.process.stdout.readline()) == {"taskGuardPaused": boundary}
            try:
                with pytest.raises(DBAPIError) as locked:
                    with e.operator.begin() as connection:
                        connection.execute(
                            text("SELECT singleton FROM control.storage_usage FOR UPDATE NOWAIT")
                        )
                assert getattr(locked.value.orig, "sqlstate", None) == "55P03"
                with e.operator.begin() as connection:
                    principal = connection.execute(
                        text(
                            "SELECT principal_id FROM control.principals "
                            "WHERE kind='owner_service' AND enabled"
                        )
                    ).scalar_one()
                    revision = connection.execute(
                        text(
                            "SELECT (record->>'revision')::bigint FROM control.work_tasks "
                            "WHERE task_id=CAST(:id AS uuid)"
                        ),
                        {"id": task["taskRef"]["taskId"]},
                    ).scalar_one()
                command = {
                    "operation": "cancel",
                    "principalId": str(principal),
                    "taskId": task["taskRef"]["taskId"],
                    "command": {
                        "commandId": str(uuid4()),
                        "taskId": task["taskRef"]["taskId"],
                        "expectedRevision": revision,
                        "command": "cancel",
                        "reasonCode": "owner_cancelled",
                    },
                }
                with ThreadPoolExecutor(max_workers=1) as caller:
                    cancelled = caller.submit(received_call, journal, e.container, files, command)
                    deadline = time.monotonic() + 10
                    while True:
                        with e.operator.begin() as connection:
                            waiting = connection.execute(
                                text(
                                    "SELECT EXISTS(SELECT 1 FROM pg_locks l "
                                    "JOIN pg_stat_activity a USING(pid) "
                                    "WHERE a.usename=:role AND NOT l.granted)"
                                ),
                                {"role": e.settings.database.role},
                            ).scalar_one()
                        if waiting:
                            break
                        assert not cancelled.done(), cancelled.result()
                        assert time.monotonic() < deadline
                        time.sleep(0.05)
                    journal._run("kill", "--signal", "CONT", actor.name)
                    result = cancelled.result(timeout=20)
                assert result.get("cancellation", {}).get("state") in {
                    "requested",
                    "confirmed",
                    "unconfirmed",
                }, result
            finally:
                journal._run("kill", "--signal", "CONT", actor.name, check=False)
            finished = file_collection_actor_result(actor)
            # The receiver refuses the cancelled task, or refuses while the proof of the
            # cancellation is not published yet. Neither answer keeps a file.
            assert finished.get("status") in {403, 410} or finished == {
                "error": "journal_capture_pending",
                "status": 503,
            }, finished
            with e.operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.artifacts WHERE state='available'")
                    ).scalar_one()
                    == 0
                )
                assert (
                    connection.execute(
                        text(
                            "SELECT record->'cancellation'->>'state' FROM control.work_tasks "
                            "WHERE task_id=CAST(:id AS uuid)"
                        ),
                        {"id": task["taskRef"]["taskId"]},
                    ).scalar_one()
                    != "none"
                )
