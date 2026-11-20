"""Exercise operator file floors through installed SDKs and durable local cleanup."""

from __future__ import annotations

import json
import os
import platform
import time
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_file_staging_postgres import _request
from tools.recovery_file_collection_fixture import (
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_floor_fixture import reconfigure_as_operator, retention_operator_profile

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FILE_FLOOR_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed operator SDK, private file volume, TLS PG, and custody",
    ),
]


@pytest.mark.parametrize("fault", ["none", "custody", "quota"])
def test_file_floor_keeps_first_clocks_and_denies_before_mandatory_cleanup(fault: str) -> None:
    with _harness("file_floor") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        original = file_collection_call(h.journal, h.volume, files, request)
        assert original.get("readable") is True, original
        collected = datetime.fromisoformat(original["manifest"]["retention"]["collectedAt"])
        with retention_operator_profile(h.journal, h.settings, h.migrator) as (admin, service):
            if fault == "custody":
                h.journal.pause_custodian()
            if fault == "quota":
                with h.operator.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE control.storage_usage SET control_bytes=134217728 "
                            "WHERE singleton"
                        )
                    )
            try:
                operation = str(uuid4())
                result = reconfigure_as_operator(
                    h.journal, admin, operation_id=operation, input_seconds=300
                )
                if fault == "none":
                    assert result.get("publicationState") == "published", result
                    manifest = file_collection_call(
                        h.journal, h.volume, files, request | {"operation": "manifest"}
                    )["manifest"]
                    assert manifest["retention"]["collectedAt"] == collected.isoformat().replace(
                        "+00:00", "Z"
                    )
                    assert datetime.fromisoformat(manifest["retention"]["deleteBy"]) == (
                        collected + timedelta(seconds=300)
                    )
                    records = h.records()
                    floor = [
                        item["record"]
                        for item in records
                        if item["record"]["data"].get("kind") == "original_retention_floor"
                    ]
                    assert len(floor) == 1
                    assert floor[0]["data"]["family"] == "original_and_file_collection"
                    assert floor[0]["producerServiceId"] == service
                    assert request["privateValue"] not in json.dumps(records)
                else:
                    assert result == {"error": "journal_capture_gap", "status": 503}, result
                    denied = file_collection_call(
                        h.journal, h.volume, files, request | {"operation": "read"}
                    )
                    assert denied.get("status") == 503, denied
                shortened = reconfigure_as_operator(
                    h.journal, admin, operation_id=str(uuid4()), input_seconds=1
                )
                assert (
                    shortened.get("publicationState") == "published"
                    if fault == "none"
                    else (shortened.get("error") == "journal_capture_gap")
                )
                time.sleep(0.1)
                for operation_name in ("manifest", "read"):
                    denied = file_collection_call(
                        h.journal, h.volume, files, request | {"operation": operation_name}
                    )
                    assert denied.get("status") == 410, denied
                # Mandatory cleanup uses only local proof during a custody gap.
                file_collection_call(h.journal, h.volume, files, request | {"operation": "poll"})
                assert file_collection_entries(h.journal, files) == []
                with h.operator.begin() as connection:
                    row = connection.execute(
                        text(
                            "SELECT r.collected_at,r.delete_by,a.reserved_bytes "
                            "FROM control.retained_contents r JOIN control.artifacts a "
                            "ON a.artifact_id=r.content_id WHERE r.content_id=CAST(:id AS uuid)"
                        ),
                        {"id": request["contentId"]},
                    ).one()
                    assert row == (collected, collected + timedelta(seconds=1), 0)
            finally:
                if fault == "custody":
                    h.journal.resume_custodian()


def test_unpublished_file_floor_also_denies_a_still_live_inline_descendant() -> None:
    with _harness("file_floor_descendant") as h, file_collection_volume(h.journal) as files:
        request = _request(h)
        assert file_collection_call(h.journal, h.volume, files, request).get("readable") is True
        child = request | {
            "operation": "register_derived",
            "contentId": str(uuid4()),
            "sources": [request["contentId"]],
            "privateValue": "file-floor-child-private",
        }
        assert h.call(child).get("readable") is True
        with retention_operator_profile(h.journal, h.settings, h.migrator) as (admin, _service):
            h.journal.pause_custodian()
            try:
                shortened = reconfigure_as_operator(
                    h.journal, admin, operation_id=str(uuid4()), input_seconds=300
                )
                assert shortened.get("error") == "journal_capture_gap", shortened
                denied = h.call(child | {"operation": "read"})
                assert denied == {"error": "journal_capture_pending", "status": 503}, denied
                health = file_collection_call(
                    h.journal, h.volume, files, request | {"operation": "publish"}
                )
                assert health == {"pending": True}, health
            finally:
                h.journal.resume_custodian()
