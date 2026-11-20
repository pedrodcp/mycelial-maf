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
def test_abandoned_source_cleanup_preserves_denial_and_fences_the_old_token(
    custody_outage: bool,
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
                            "operation": "reconcile",
                        },
                    )
                    if custody_outage:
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
