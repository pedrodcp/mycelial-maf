"""Capture real task input and worker output without starving actual stopping control."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import cast
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.record_removal_fixtures import all_records, erase_captured_records
from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tests.integration.test_workers_postgres import install_worker
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_worker_stop_fixture import release_stop_boundary, wait_stop_boundary
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.service_fixture import start_service

authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
pytestmark = [
    pytest.mark.acceptance("A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_WORKER_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual captured worker, TLS/OAuth peers, and independent custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "custody_bytes": 67108864,
        }
    ],
    indirect=True,
)
@pytest.mark.parametrize("quota", [False, True])
def test_real_worker_payloads_captured_parent_and_stopping_at_ordinary_quota(
    work_environment: WorkEnvironment,
    quota: bool,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    journal = e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        worker_stop_fault="pause_before_result_intent" if quota else None,
    )
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    if quota:
        assert wait_stop_boundary(fixture, e.container)["taskId"] == str(task_id)
        with e.operator.begin() as connection:
            # The first result proposal already pays its fixed source reservation.
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=130019328 WHERE singleton")
            )
        release_stop_boundary(fixture, e.container)
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as client:
        deadline = time.monotonic() + 25
        while True:
            try:
                task = client.task(task_id)
            except ServiceFault as error:
                assert (error.code, error.status) == ("temporarily_unavailable", 503)
                assert time.monotonic() < deadline, "worker_publication_still_pending"
                time.sleep(0.1)
                continue
            if task["lifecycle"] == "completed" or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        assert task["lifecycle"] == "completed", task
        assert json.loads(client.result(task_id)) == {"message": "hello"}
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    first = [
        r["record"]["data"]
        for r in records
        if r["record"]["data"].get("kind") == "first_retention_bound"
    ]
    assert {r["boundPlan"]["recordRef"]["recordKind"] for r in first} >= {
        "work_request",
        "task_input",
        "worker_result",
    }
    assert isinstance(e.policies.session, ServiceTokenClient)
    with e.operator.begin() as connection:
        assert connection.execute(
            text("SELECT running,return_reserved FROM control.work_capacity")
        ).one() == (0, 0)
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_worker_stops")
            ).scalar_one()
            == 1
        )
        owner = connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE client_id=:client RETURNING principal_id"
            ),
            {"client": e.policies.session.client_id},
        ).scalar_one()
    if quota:
        return
    with source_profile(journal, settings) as source:
        request = {
            "operation": "register_task_derivation",
            "principalId": str(owner),
            "taskId": str(task_id),
            "contentId": str(uuid4()),
            "privateValue": rfc8785.dumps({"message": "hello"}).decode(),
            "sources": [],
            "classification": "internal",
            "contentClass": "result",
            "allowControl": True,
            "deleteBy": (datetime.now(UTC) + timedelta(minutes=2)).isoformat(),
        }
        derived = collection_call(journal, source, request)
        assert derived.get("readable") is True, derived
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    parents = [
        r["record"]["data"]["collectionPlan"]["taskParent"]
        for r in records
        if r["record"]["data"].get("kind") == "task_derivation_planned"
    ]
    assert len(parents) == 1 and parents[0]["parentCaptured"] is True
    for container in tuple(fixture.containers):
        if not container.startswith("mycelial-identity-pg-"):
            fixture.docker("rm", "--force", "--volumes", container)
            fixture.containers.remove(container)
    if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
        with source_profile(journal, settings) as source:
            erase_captured_records(
                journal,
                source,
                e.operator,
                principal=str(owner),
                expected={"work_request", "task_input", "worker_result"},
            )
        removed = [
            entry["record"]["data"]
            for entry in all_records(journal)
            if entry["record"]["data"].get("kind") == "record_local_removed"
            and entry["record"]["data"]["removalPlan"]["firstBoundPlan"]["recordRef"]["recordKind"]
            == "task_input"
        ]
        assert len(removed) == 1 and len(removed[0]["parts"]) == 2
    records = all_records(journal)
    RestoreDrillDatabase.destroy_database_volume(cast(RestoreDrillDatabase, fixture))
    assert read_restore_prefix(journal)["records"] == records
