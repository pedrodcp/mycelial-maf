"""Publish actual removal of shortened original files and received files at source capacity."""

from __future__ import annotations

import json
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_file_staging_postgres import _request as file_request
from tests.integration.test_recovery_received_postgres import CAPTURED_PROVIDER, _request
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_worker_artifact_input_postgres import allocation_case as allocation_case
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
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_floor_fixture import reconfigure_as_operator, retention_operator_profile
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_received_fixture import received_call

pytestmark = [
    pytest.mark.acceptance("A19", "A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_AVAILABLE_REMOVAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed removal SDK, real files, TLS PG, and independent custody",
    ),
]


def _removal(records: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Select the one observed obligation and the actual local removal terminal."""
    obligations = [
        record["record"]["data"]
        for record in records
        if record["record"]["data"].get("kind") == "content_expiry_obligated"
    ]
    removals = [
        record["record"]["data"]
        for record in records
        if record["record"]["data"].get("kind") == "content_local_removed"
    ]
    assert len(obligations) == len(removals) == 1
    return obligations[0], removals[0]


@pytest.mark.parametrize("quota", [False, True])
def test_shortened_available_file_removal_retains_first_bounds_and_finishes_at_quota(
    quota: bool,
) -> None:
    with _harness("available_removal") as h, file_collection_volume(h.journal) as files:
        request = file_request(h)
        created = file_collection_call(h.journal, h.volume, files, request)
        assert created.get("readable") is True, created
        first = next(
            item["record"]["data"]["collectionPlan"]
            for item in h.records()
            if item["record"]["data"].get("kind") == "file_collection_planned"
        )
        with retention_operator_profile(h.journal, h.settings, h.migrator) as (admin, _service):
            floor = reconfigure_as_operator(
                h.journal,
                admin,
                operation_id=str(uuid4()),
                input_seconds=1,
            )
            assert floor.get("publicationState") == "published", floor
        if quota:
            with h.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
                )
        time.sleep(1.1)
        polled = file_collection_call(h.journal, h.volume, files, request | {"operation": "poll"})
        assert polled == {"error": "journal_capture_pending", "status": 503}, polled
        assert file_collection_entries(h.journal, files) == []
        published = file_collection_call(
            h.journal, h.volume, files, request | {"operation": "publish"}
        )
        assert published == {"pending": False}, published
        records = h.records()
        obligation, removal = _removal(records)
        assert obligation["collectedAt"] == first["collectedAt"]
        assert obligation["originalDeleteBy"] == first["originalDeleteBy"]
        assert datetime.fromisoformat(obligation["effectiveDeleteBy"]) < datetime.fromisoformat(
            first["effectiveDeleteBy"]
        )
        assert removal["deleteBy"] == obligation["effectiveDeleteBy"]
        assert request["privateValue"] not in json.dumps(records)
        h.journal.restart_custodian()
        assert (
            file_collection_call(h.journal, h.volume, files, request | {"operation": "publish"})
            == published
        )
        assert h.records() == records
        h.operator.dispose()
        h.source.destroy_database_volume()
        assert read_restore_prefix(h.journal)["records"] == records


@pytest.mark.parametrize("quota", [False, True])
@pytest.mark.parametrize("work_environment", [CAPTURED_PROVIDER], indirect=True)
def test_received_file_expiry_removes_bytes_during_custody_outage_and_publishes_at_quota(
    work_environment: WorkEnvironment,
    quota: bool,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _task, request = _request(e, derived=quota)
    assert len(request["retention"]["originRefs"]) == (2 if quota else 1)
    until = datetime.now(UTC) + timedelta(seconds=12)
    request["retention"] = request["retention"] | {
        "deleteBy": until.isoformat().replace("+00:00", "Z"),
    }
    with file_collection_volume(journal) as files:
        created = received_call(journal, e.container, files, request)
        assert created.get("readable") is True, created
        first = next(
            item["record"]["data"]["collectionPlan"]
            for item in read_record_page(journal, after_sequence=0, limit=64)["records"]
            if item["record"]["data"].get("kind") == "received_collection_planned"
        )
        if quota:
            with e.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
                )
        time.sleep(max(0, (until - datetime.now(UTC)).total_seconds()) + 0.1)
        journal.pause_custodian()
        try:
            polled = received_call(journal, e.container, files, {"operation": "poll"})
            assert polled == {"error": "journal_capture_pending", "status": 503}, polled
            assert file_collection_entries(journal, files) == []
            denied = received_call(journal, e.container, files, request | {"operation": "read"})
            assert denied.get("status") == 410, denied
        finally:
            journal.resume_custodian()
        published = received_call(journal, e.container, files, {"operation": "publish"})
        assert published == {"pending": False}, published
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        obligation, removal = _removal(records)
        assert obligation["collectedAt"] == first["collectedAt"]
        assert obligation["originalDeleteBy"] == first["originalDeleteBy"]
        assert removal["deleteBy"] == first["effectiveDeleteBy"]
        assert request["privateValue"] not in json.dumps(records)
