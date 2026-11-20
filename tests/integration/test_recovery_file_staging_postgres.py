"""Capture staging failures and abandonment while preserving clocks and worker uncertainty."""

from __future__ import annotations

import json
import os
import platform
import selectors
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tools.recovery_file_collection_fixture import (
    file_collection_actor,
    file_collection_actor_result,
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A72", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FILE_STAGING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed staging SDK, private volume, TLS PG, and independent custody",
    ),
]


def _request(h: _Harness) -> dict[str, Any]:
    return {
        "principalId": str(h.principal),
        "contentId": str(uuid4()),
        "privateValue": "file-staging-private-" + uuid4().hex,
        "repeat": 64,
        "classification": "internal",
        "contentClass": "input",
        "allowControl": True,
        "mediaType": "application/octet-stream",
        "context": {
            "kind": "goal",
            "goalRef": {
                "agentId": h.journal.authority_id,
                "goalId": str(uuid4()),
            },
        },
        "deleteBy": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
    }


def _terminals(h: _Harness) -> list[dict[str, Any]]:
    return [
        entry["record"]["data"]
        for entry in h.records()
        if entry["record"]["data"].get("kind") == "file_staging_finished"
    ]


def _state(h: _Harness, content: str) -> tuple[str, int, datetime]:
    with h.operator.begin() as connection:
        state, reserved, due = connection.execute(
            text("SELECT state,reserved_bytes,due_by FROM control.artifacts WHERE artifact_id=:id"),
            {"id": UUID(content)},
        ).one()
    return str(state), int(reserved), due


def test_checksum_failure_has_an_independent_terminal_and_retry_keeps_first_clock() -> None:
    with _harness("staging_checksum") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        refused = file_collection_call(
            h.journal, h.volume, files, request | {"corruptStream": True}
        )
        assert refused == {"error": "artifact_digest_mismatch", "status": 400}
        failed = _terminals(h)
        assert len(failed) == 1
        assert failed[0]["outcome"] == "failed" and failed[0]["namespaceRemoved"] is True
        assert _state(h, request["contentId"])[:2] == ("failed", 0)
        assert file_collection_entries(h.journal, files) == []
        original_clock = failed[0]["stagingPlan"]["collectedAt"]
        retried = file_collection_call(h.journal, h.volume, files, request)
        assert retried.get("readable") is True, retried
        assert retried["manifest"]["retention"]["collectedAt"] == original_clock
        completed = _terminals(h)
        assert [item["outcome"] for item in completed] == ["failed", "available"]
        assert len({item["stagingPlan"]["stagingId"] for item in completed}) == 2
        assert len({item["stagingPlan"]["collectedAt"] for item in completed}) == 1
        assert request["privateValue"] not in json.dumps(h.records())
        prefix = read_restore_prefix(h.journal)
        assert "error" not in prefix, prefix
        assert prefix["checkpoint"]["coverageScopes"] == []


def test_failed_removal_keeps_quota_and_records_failure_before_later_namespace_removal() -> None:
    with _harness("staging_removal_fault") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        refused = file_collection_call(
            h.journal,
            h.volume,
            files,
            request
            | {
                "corruptStream": True,
                "failRemoval": True,
            },
        )
        assert refused == {"error": "artifact_storage_unavailable", "status": 503}
        state, reserved, _due = _state(h, request["contentId"])
        assert (
            state == "failed"
            and reserved == len(request["privateValue"].encode()) * request["repeat"]
        )
        assert _terminals(h) == []
        assert file_collection_entries(h.journal, files)
        cleaned = file_collection_call(
            h.journal, h.volume, files, request | {"operation": "reconcile"}
        )
        assert cleaned == {"cleaned": 1}, cleaned
        assert _state(h, request["contentId"])[:2] == ("failed", 0)
        assert file_collection_entries(h.journal, files) == []
        completed = _terminals(h)
        assert len(completed) == 1 and completed[0]["outcome"] == "failed"
        assert datetime.fromisoformat(completed[0]["outcomeObservedAt"]) <= datetime.fromisoformat(
            completed[0]["finishedAt"]
        )
        assert completed[0]["releasedBytes"] == reserved


@pytest.mark.parametrize("custody_outage", [False, True])
@pytest.mark.parametrize("cleanup", ["reconcile", "poll"])
def test_abandoned_source_cleanup_preserves_denial_and_fences_the_old_token(
    custody_outage: bool,
    cleanup: str,
) -> None:
    with _harness("staging_abandoned") as h, file_collection_volume(h.journal) as files:
        request = _request(h) | {"stagingSeconds": 5}
        with file_collection_actor(
            h.journal, h.volume, files, request | {"pauseAfterCreate": True}
        ) as actor:
            assert actor.process.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(actor.process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20)
                assert json.loads(actor.process.stdout.readline()) == {"stagingPaused": True}
            h.journal._run("kill", "--signal", "STOP", actor.name)
            try:
                state, reserved, due = _state(h, request["contentId"])
                assert state == "receiving" and reserved > 0
                time.sleep(max(0, (due - datetime.now(UTC)).total_seconds()) + 0.1)
                if custody_outage:
                    h.journal.pause_custodian()
                try:
                    cleaned = file_collection_call(
                        h.journal,
                        h.volume,
                        files,
                        request
                        | {
                            "operation": cleanup,
                        },
                    )
                    if custody_outage or cleanup == "poll":
                        assert cleaned.get("status") == 503, cleaned
                    else:
                        assert cleaned == {"cleaned": 1}, cleaned
                    assert _state(h, request["contentId"])[:2] == ("failed", 0)
                    assert file_collection_entries(h.journal, files) == []
                finally:
                    if custody_outage:
                        h.journal.resume_custodian()
                published = file_collection_call(
                    h.journal,
                    h.volume,
                    files,
                    request
                    | {
                        "operation": "publish",
                    },
                )
                assert published == {"pending": False}, published
                abandoned = _terminals(h)
                assert len(abandoned) == 1 and abandoned[0]["outcome"] == "abandoned"
                original_clock = abandoned[0]["stagingPlan"]["collectedAt"]
                retried = file_collection_call(h.journal, h.volume, files, request)
                assert retried.get("readable") is True, retried
                assert retried["manifest"]["retention"]["collectedAt"] == original_clock
            finally:
                h.journal._run("kill", "--signal", "CONT", actor.name, check=False)
            old = file_collection_actor_result(actor)
            assert old.get("status") == 410, old
            assert (
                file_collection_call(
                    h.journal,
                    h.volume,
                    files,
                    request
                    | {
                        "operation": "read",
                    },
                ).get("readable")
                is True
            )


def test_lost_intent_receipt_stays_pending_and_exact_retry_reuses_the_first_proposal() -> None:
    with _harness("staging_receipt_loss") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.staging_receipt_fault() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    IF OLD.intent_receipt IS NULL AND NEW.intent_receipt IS NOT NULL THEN
                        RAISE EXCEPTION 'fixture_receipt_write_failed';
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER staging_receipt_fault BEFORE UPDATE
                    ON control.recovery_file_staging FOR EACH ROW
                    EXECUTE FUNCTION control.staging_receipt_fault();
            """)
            )
        refused = file_collection_call(h.journal, h.volume, files, request)
        assert refused == {"error": "artifact_storage_unavailable", "status": 503}, refused
        records = h.records()
        with h.operator.begin() as connection:
            plan, receipt = connection.execute(
                text("SELECT staging_plan,intent_receipt FROM control.recovery_file_staging")
            ).one()
            assert receipt is None
            assert (
                connection.execute(text("SELECT count(*) FROM control.artifacts")).scalar_one() == 0
            )
            connection.execute(
                text(
                    "DROP TRIGGER staging_receipt_fault ON control.recovery_file_staging; "
                    "DROP FUNCTION control.staging_receipt_fault()"
                )
            )
        pending = file_collection_call(
            h.journal, h.volume, files, request | {"operation": "publish"}
        )
        assert pending == {"pending": True}, pending
        retried = file_collection_call(h.journal, h.volume, files, request)
        assert retried.get("readable") is True, retried
        assert retried["manifest"]["retention"]["collectedAt"] == plan["collectedAt"]
        current = h.records()
        assert current[: len(records)] == records
        assert _terminals(h)[0]["stagingPlan"] == plan


def test_source_loss_preserves_the_independently_pending_attempt_without_claiming_removal() -> None:
    with _harness("staging_source_loss") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.staging_admission_fault() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_admission_failed'; END $$;
                CREATE TRIGGER staging_admission_fault BEFORE INSERT ON control.artifacts
                    FOR EACH ROW EXECUTE FUNCTION control.staging_admission_fault();
            """)
            )
        refused = file_collection_call(h.journal, h.volume, files, request)
        assert refused == {"error": "artifact_storage_unavailable", "status": 503}, refused
        records = h.records()
        assert any(item["record"]["data"].get("kind") == "file_staging_planned" for item in records)
        assert _terminals(h) == []
        h.operator.dispose()
        h.source.destroy_database_volume()
        prefix = read_restore_prefix(h.journal)
        assert "error" not in prefix, prefix
        assert prefix["records"] == records
        assert prefix["checkpoint"]["coverageScopes"] == []
        assert request["privateValue"] not in json.dumps(records)


def test_concurrent_conflicting_inputs_cannot_replace_a_live_attempt() -> None:
    with _harness("staging_concurrent") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        with file_collection_actor(
            h.journal, h.volume, files, request | {"pauseAfterCreate": True}
        ) as actor:
            assert actor.process.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(actor.process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20)
                assert json.loads(actor.process.stdout.readline()) == {"stagingPaused": True}
            try:
                before = h.records()
                state = _state(h, request["contentId"])
                conflicting = file_collection_call(
                    h.journal, h.volume, files, request | {"privateValue": "other-content"}
                )
                assert conflicting.get("status") == 409, conflicting
                assert h.records() == before
                assert _state(h, request["contentId"]) == state
            finally:
                h.journal._run("kill", "--signal", "CONT", actor.name, check=False)
            assert file_collection_actor_result(actor).get("readable") is True


def test_retry_publishes_its_previous_terminal_before_a_new_attempt_intent() -> None:
    with _harness("staging_retry_barrier") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        with file_collection_actor(
            h.journal, h.volume, files, request | {"pauseAfterCreate": True, "corruptStream": True}
        ) as actor:
            assert actor.process.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(actor.process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20)
                assert json.loads(actor.process.stdout.readline()) == {"stagingPaused": True}
            h.journal.stop_custodian()
            h.journal._run("kill", "--signal", "CONT", actor.name)
            assert file_collection_actor_result(actor).get("status") == 503
        assert _terminals_without_custody(h) == 1
        h.journal.start_custodian()
        assert _terminals(h) == []
        # Simulate a caller after an unrelated full bounded reconciliation batch.
        # The attempt boundary must enforce its own predecessor barrier.
        retried = file_collection_call(
            h.journal, h.volume, files, request | {"skipReconcile": True}
        )
        assert retried.get("readable") is True, retried
        attempts = [
            item["record"]
            for item in h.records()
            if item["record"]["data"].get("kind")
            in {"file_staging_planned", "file_staging_finished"}
        ]
        assert [item["data"]["kind"] for item in attempts] == [
            "file_staging_planned",
            "file_staging_finished",
            "file_staging_planned",
            "file_staging_finished",
        ]


def _terminals_without_custody(h: _Harness) -> int:
    """Inspect local terminal progress without claiming independent publication."""
    with h.operator.begin() as connection:
        return int(
            connection.execute(
                text(
                    "SELECT count(*) FROM control.recovery_file_staging "
                    "WHERE completion IS NOT NULL AND terminal_receipt IS NULL"
                )
            ).scalar_one()
        )
