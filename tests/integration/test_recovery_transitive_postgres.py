"""Retain transitive local ancestry without granting authority to remote references."""

from __future__ import annotations

import json
import os
import platform
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_file_staging_postgres import _request
from tools.recovery_file_collection_fixture import file_collection_call, file_collection_volume
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_task_fixture import seed_accepted_task

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_TRANSITIVE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed provenance SDK, private files, TLS PG, and custody",
    ),
]


@pytest.mark.parametrize("parent_kind", ["inline", "file", "task"])
def test_transitive_ancestry_preserves_all_origins_and_first_bounds_after_source_loss(
    parent_kind: str,
) -> None:
    with _harness("transitive") as h, file_collection_volume(h.journal) as files:
        request: dict[str, Any] = _request(h) | {"operation": "register", "sources": []}
        if parent_kind == "file":
            root = file_collection_call(h.journal, h.volume, files, request | {"operation": "put"})
            assert root.get("readable") is True, root
            root_retention = root["manifest"]["retention"]
        else:
            if parent_kind == "task":
                now = datetime.now(UTC)
                task, _ = seed_accepted_task(
                    h.operator,
                    h.settings.instance_id,
                    collected_at=now - timedelta(seconds=10),
                    input_delete_by=now + timedelta(minutes=8),
                    provenance_delete_by=now + timedelta(minutes=7),
                )
                request |= {"operation": "register_task_derivation", "taskId": str(task)}
            root = h.call(request)
            assert root.get("readable") is True, root
            root_retention = root["retention"]
        root_id = request["contentId"]
        first_request = request | {
            "operation": "register_derived",
            "contentId": str(uuid4()),
            "sources": [root_id],
            "privateValue": "first-derived-private-" + uuid4().hex,
        }
        first = h.call(first_request)
        assert first.get("readable") is True, first
        child_request = first_request | {
            "contentId": str(uuid4()),
            "sources": [first_request["contentId"]],
            "privateValue": "transitive-private-" + uuid4().hex,
        }
        conflicting = child_request | {"privateValue": "conflicting-private-" + uuid4().hex}
        with ThreadPoolExecutor(max_workers=2) as callers:
            results = list(callers.map(h.call, [child_request, conflicting]))
        assert sum(result.get("readable") is True for result in results) == 1, results
        assert sum(result.get("status") == 409 for result in results) == 1, results
        winner = child_request if results[0].get("readable") else conflicting
        child = h.call(winner)
        assert child.get("readable") is True, child
        assert child["retention"]["deleteBy"] == first["retention"]["deleteBy"]
        assert child["retention"]["deleteBy"] == root_retention["deleteBy"]
        origins = child["retention"]["originRefs"]
        assert all(origin in origins for origin in root_retention["originRefs"])
        with h.operator.begin() as connection:
            ancestry = connection.execute(
                text("SELECT source_ids FROM control.retained_contents WHERE content_id=:id"),
                {"id": UUID(winner["contentId"])},
            ).scalar_one()
        assert set(ancestry) == {UUID(root_id), UUID(first_request["contentId"])}
        records = h.records()
        planned = [
            item["record"]["data"]
            for item in records
            if item["record"]["data"].get("kind") == "derived_collection_planned"
            and item["record"]["data"]["inputs"]["contentId"] == winner["contentId"]
        ]
        assert len(planned) == 1
        plan = planned[0]["collectionPlan"]
        assert plan["directSourceIds"] == winner["sources"]
        assert plan["sourceIds"] == sorted(str(value) for value in ancestry)
        assert plan["collectedAt"] == child["retention"]["collectedAt"]
        h.journal.restart_custodian()
        assert h.call(winner) == child
        for value in (
            request["privateValue"],
            first_request["privateValue"],
            winner["privateValue"],
        ):
            assert value not in json.dumps(records)
        h.operator.dispose()
        h.source.destroy_database_volume()
        prefix = read_restore_prefix(h.journal)
        assert "error" not in prefix, prefix
        assert prefix["records"] == records
        assert prefix["checkpoint"]["coverageScopes"] == []


def test_transitive_publication_interruption_blocks_fresh_use_until_exact_retry() -> None:
    with _harness("transitive_publication") as h:
        root, _value = h.original(allowed=True)
        request: dict[str, Any] = {
            "operation": "register_derived",
            "contentId": str(uuid4()),
            "sources": [str(root)],
            "classification": "consent-private-classification",
            "contentClass": "result",
            "privateValue": "transitive-publication-private",
            "allowControl": False,
            "deleteBy": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
        }
        parent = h.call(request)
        assert parent.get("readable") is True, parent
        request |= {"contentId": str(uuid4()), "sources": [request["contentId"]]}
        h.journal.stop_custodian()
        refused = h.call(request)
        assert refused.get("status") == 503, refused
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT 1 FROM control.origin_contents WHERE artifact_id=CAST(:id AS uuid)"
                    ),
                    {"id": request["contentId"]},
                ).scalar_one_or_none()
                is None
            )
        h.journal.start_custodian()
        interrupted = h.call(request | {"interruptBeforeTerminal": True})
        assert interrupted == {"interruptedBeforeTerminal": True}
        denied = h.call(request | {"operation": "read"})
        assert denied == {"error": "journal_capture_pending", "status": 503}
        records = h.records()
        planned = [
            item["record"]["data"]["collectionPlan"]
            for item in records
            if item["record"]["data"].get("kind") == "derived_collection_planned"
            and item["record"]["data"]["inputs"]["contentId"] == request["contentId"]
        ]
        assert len(planned) == 1
        h.journal.restart_custodian()
        recovered = h.call(request)
        assert recovered.get("readable") is True, recovered
        assert recovered["retention"]["collectedAt"] == planned[0]["collectedAt"]
