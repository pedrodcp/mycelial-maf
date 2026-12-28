"""Capture validated checkpoint control without retaining state bytes in custody."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.operator import configure_retention
from mycelial.services.recovery_checkpoint_quarantine import require_recorded_bound
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_recovery_worker_reconcile_postgres import RECONCILE_WORKER_SOURCE
from tests.integration.test_recovery_worker_session_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_session_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_session_postgres import prepared_session_driver
from tests.integration.test_recovery_worker_session_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_workers_postgres import install_worker
from tools.recovery_floor_fixture import reconfigure_as_operator, retention_operator_profile
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_worker_session_fixture import (
    WorkerSessionMode,
    release_session_boundary,
    wait_session_driver,
)
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A67", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_CHECKPOINT_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires genuine installed checkpoint observation and independent custody",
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
            "capture_provider_checkpoint": True,
        }
    ],
    indirect=True,
)
@pytest.mark.parametrize(
    "mode", ["checkpoint_created", "checkpoint_concurrent", "checkpoint_lost_reply"]
)
def test_checkpoint_acknowledgement_retains_control_after_real_stop_without_replay(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task_id = prepared_session_driver(e, mode, source=RECONCILE_WORKER_SOURCE)
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoint_acknowledged"
    assert boundary["observedExecution"] == "completed"
    assert boundary["acknowledgements"] == (2 if mode == "checkpoint_concurrent" else 1)
    checkpoint = boundary["checkpoint"]
    records = all_records(journal)
    checkpoints = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_checkpoint_created"
    ]
    assert len(checkpoints) == 1, (
        "checkpoint acknowledgement retained no independent checkpoint control evidence"
    )
    cap = checkpoints[0]["record"]["data"]
    assert cap["jobId"] == boundary["jobId"] and cap["generation"] == 1
    assert cap["taskRef"] == {"agentId": settings.instance_id, "taskId": str(task_id)}
    assert cap["checkpointId"] == checkpoint["checkpointId"]
    assert cap["stateSha256"] == checkpoint["stateSha256"]
    assert cap["createdAt"] == checkpoint["createdAt"]
    assert cap["handlerRef"] == checkpoint["handlerRef"]
    assert cap["validatorRef"] == checkpoint["validatorRef"]
    if mode == "checkpoint_lost_reply":
        assert boundary["lostReply"] and boundary["samePlanOnRetry"]
        assert cap["checkpointId"] == boundary["originalCheckpointId"]
        assert cap["createdAt"] == boundary["originalCreatedAt"]
        assert cap["deleteBy"] == boundary["originalDeleteBy"]
    assert "state" not in cap and "saved" not in cap
    # Custody must already have the terminal while the installed supervisor is
    # still blocked before return_pending or any later publication opportunity.
    release_session_boundary(fixture, e.container)
    result = wait_session_driver(fixture, e.container)
    assert result["status"] == "checkpointed", result
    assert result["checkpoint"] == checkpoint
    journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    view = e.client.task(task_id)
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "stopped" and "resultRef" not in view
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        capacity = owner.capacity()
        assert (
            capacity["pendingUsed"],
            capacity["runningUsed"],
            capacity["returnReservations"],
        ) == (1, 0, 0)
        with pytest.raises(ServiceFault) as missing_result:
            owner.result(task_id)
        assert missing_result.value.status == 404
    replay = read_restore_prefix(journal)
    assert replay["records"][: len(records)] == records
    assert replay["checkpoint"]["coverageScopes"] == []
    assert [
        item["record"]["data"]["kind"]
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("jobId") == result["jobId"]
    ] == ["worker_launch_claimed", "worker_checkpoint_created", "worker_returned"]
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-reconcile-observed').exists())",
        ).strip()
        == "False"
    )


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_checkpoint": True,
        }
    ],
    indirect=True,
)
@pytest.mark.parametrize(
    "mode",
    ["checkpoint_pause_before_terminal", "checkpoint_before_terminal", "checkpoint_after_terminal"],
)
def test_checkpoint_publication_failure_preserves_original_state_and_unknown_running_hold(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task_id = prepared_session_driver(e, mode, source=RECONCILE_WORKER_SOURCE)
    driver = e.container
    boundary = wait_session_driver(fixture, driver, boundary=True)
    assert boundary["phase"] == (
        "independent_commit" if mode == "checkpoint_after_terminal" else "source_commit"
    )
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == ("committed" if mode == "checkpoint_after_terminal" else "pending")
    if mode == "checkpoint_pause_before_terminal":
        journal.stop_custodian()
        release_session_boundary(fixture, driver)
        failed = wait_session_driver(fixture, driver)
        assert (failed["status"], failed["phase"], failed["code"], failed["httpStatus"]) == (
            "denied",
            "checkpoint",
            "journal_unavailable",
            503,
        )
        journal.start_custodian()
    else:
        deadline = time.monotonic() + 10
        while True:
            state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", driver))
            if not state["Running"]:
                break
            assert time.monotonic() < deadline, "checkpoint_source_exit_not_observed"
            time.sleep(0.05)
        assert state["ExitCode"] == 8
        journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    deadline = time.monotonic() + 20
    while True:
        current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
        view = e.client.task(task_id)
        # An already committed terminal can be observed before the restarted
        # worker poll notices the old holder. Wait for both independent facts.
        if (
            current["state"] == "committed"
            and view.get("progress") == "recovering"
            and view["executionObservation"]["state"] == "unknown"
        ):
            break
        assert time.monotonic() < deadline, "checkpoint_historical_publication_missing"
        time.sleep(0.1)
    assert current["intentReceipt"] == original["intentReceipt"]
    if mode == "checkpoint_after_terminal":
        assert current == original
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "unknown" and "resultRef" not in view
    assert view["acceptedTerms"]["completeBy"] == boundary["taskCompleteBy"]
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        capacity = owner.capacity()
        # Saving state never attests that the original worker stopped. Source
        # loss must retain both physical/return holds until trusted reconciliation.
        assert (
            capacity["pendingUsed"],
            capacity["runningUsed"],
            capacity["returnReservations"],
        ) == (0, 1, 1)
        assert capacity["uncertainRunning"] == 1
        with pytest.raises(ServiceFault) as missing_result:
            owner.result(task_id)
        assert missing_result.value.status == 404
    replay = read_restore_prefix(journal)
    commits = [
        item["record"]["data"]
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("jobId") == boundary["jobId"]
    ]
    assert [cap["kind"] for cap in commits] == [
        "worker_launch_claimed",
        "worker_checkpoint_created",
    ]
    cap = commits[-1]
    assert cap["checkpointId"] == boundary["checkpointId"]
    assert cap["createdAt"] == boundary["createdAt"] and cap["deleteBy"] == boundary["deleteBy"]
    assert cap["stateSha256"] == boundary["stateSha256"]
    assert replay["checkpoint"]["coverageScopes"] == []
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-reconcile-observed').exists())",
        ).strip()
        == "False"
    )


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_checkpoint": True,
        }
    ],
    indirect=True,
)
@pytest.mark.parametrize("authority_change", ["owner_cancel", "original_expiry"])
def test_checkpoint_source_recheck_denies_changed_authority_in_original_live_supervisor(
    work_environment: WorkEnvironment,
    authority_change: str,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo", source=RECONCILE_WORKER_SOURCE)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        worker_checkpoint_fault="pause_after_intent",
    )
    expiring = authority_change == "original_expiry"
    message, permission = request_with_disclosure(
        e,
        # The captured request, input and launch can take over 45 seconds.
        accept_seconds=60,
        input_seconds=75 if expiring else 60,
        complete_seconds=100 if expiring else 180,
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task_id = UUID(decision["taskRef"]["taskId"])
    accepted_task = e.client.task(task_id)
    original_complete_by = accepted_task["acceptedTerms"]["completeBy"]
    assert accepted_task["executionObservation"]["state"] == "not_started"
    input_message, input_permission = input_with_disclosure(e, accepted_task)
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "intent" and boundary["taskRef"] == decision["taskRef"]
    assert boundary["taskCompleteBy"] == original_complete_by
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == "pending"
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        before = owner.task(task_id)
        assert before["executionObservation"]["state"] == "running"
        assert before["cancellation"]["state"] == "none"
        assert before["revision"] == boundary["taskRevision"]
        if expiring:
            assert boundary["expiresAt"] == original_complete_by
            expires = datetime.fromisoformat(boundary["expiresAt"])
            deadline = time.monotonic() + 100
            # Wait against the accepted original bound; never move a clock,
            # extend a session, or renew content/owner permission for the test.
            while datetime.now(UTC) < expires:
                assert time.monotonic() < deadline, "checkpoint_original_expiry_not_reached"
                time.sleep(0.05)
        else:
            command = owner.cancel(task_id, before["revision"], command_id=uuid4())
            assert command["cancellation"]["state"] == "requested"
        release_session_boundary(fixture, e.container)
        failed = wait_session_driver(fixture, e.container)
        assert (failed["status"], failed["phase"], failed["code"], failed["httpStatus"]) == (
            "denied",
            "checkpoint",
            "job_authority_unavailable" if expiring else "task_stop_requested",
            403,
        )
        deadline = time.monotonic() + 20
        while True:
            view = owner.task(task_id)
            if view["executionObservation"]["state"] == "unknown":
                break
            assert time.monotonic() < deadline, "checkpoint_failed_supervisor_not_interrupted"
            time.sleep(0.1)
        if expiring:
            assert view["lifecycle"] == "expired" and view["outcomeReason"] == "deadline_elapsed"
        else:
            assert view["lifecycle"] == "open" and view["progress"] == "recovering"
        assert view["cancellation"]["state"] in {"requested", "unconfirmed"}
        assert view["acceptedTerms"]["completeBy"] == original_complete_by
        capacity = owner.capacity()
        assert (
            capacity["pendingUsed"],
            capacity["runningUsed"],
            capacity["returnReservations"],
        ) == (0, 1, 1)
        assert capacity["uncertainRunning"] == 1
        with pytest.raises(ServiceFault) as missing_result:
            owner.result(task_id)
        assert missing_result.value.status == 404
    journal.restart_custodian()
    current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert current == original
    replay = read_restore_prefix(journal)
    assert replay["checkpoint"]["coverageScopes"] == []
    assert replay["checkpoint"]["unresolvedCount"] >= 1
    assert not any(
        item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_checkpoint_created"
        for item in replay["records"]
    )


def _commits(journal: Any, kind: str) -> list[dict[str, Any]]:
    """Read independently retained commits of one kind through the public reader SDK."""
    found: list[dict[str, Any]] = []
    after = 0
    for _ in range(64):  # Bounded: at most 4,096 records in this fixture stream.
        page = read_record_page(journal, after_sequence=after, limit=64)
        assert "records" in page, page
        records = page["records"]
        found += [
            item
            for item in records
            if item["record"]["phase"] == "commit" and item["record"]["data"].get("kind") == kind
        ]
        if len(records) < 64:
            return found
        after = records[-1]["record"]["sequence"]
    raise AssertionError("journal_fixture_record_limit")


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_checkpoint": True,
        }
    ],
    indirect=True,
)
def test_checkpoint_state_expiry_publishes_removal_bound_to_original_creation(
    work_environment: WorkEnvironment,
) -> None:
    """Mandatory cleanup is independently observed; creation is never recreated."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task_id = prepared_session_driver(
        e, "checkpoint_created", source=RECONCILE_WORKER_SOURCE
    )
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoint_acknowledged"
    checkpoint = boundary["checkpoint"]
    release_session_boundary(fixture, e.container)
    assert wait_session_driver(fixture, e.container)["status"] == "checkpointed"
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    (creation,) = _commits(journal, "worker_checkpoint_created")
    assert creation["record"]["data"]["checkpointId"] == checkpoint["checkpointId"]
    checkpoint_id = UUID(checkpoint["checkpointId"])
    with e.operator.begin() as connection:
        stored = connection.execute(
            text(
                "SELECT octet_length(content) FROM payload.worker_checkpoints "
                "WHERE checkpoint_id=:id"
            ),
            {"id": checkpoint_id},
        ).scalar_one()
    assert stored == creation["record"]["data"]["stateBytes"]
    # A genuine operator retention restriction (not enrolled in captured floors
    # here) shortens the stored bound; the service's own maintenance then removes
    # the state. The test never deletes payload or writes custody itself.
    with e.operator.begin() as connection:
        configure_retention(
            connection, settings.model_copy(update={"knowledge_retention_seconds": 1})
        )
        assert connection.execute(
            text("SELECT checkpoint_id FROM control.recovery_checkpoint_bound_gaps")
        ).scalars().all() == [checkpoint_id]
    deadline = time.monotonic() + 150
    removals: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        removals = _commits(journal, "worker_checkpoint_state_removed")
        if removals:
            break
        time.sleep(2)
    with e.operator.begin() as connection:
        remaining = connection.execute(
            text("SELECT count(*) FROM payload.worker_checkpoints WHERE checkpoint_id=:id"),
            {"id": checkpoint_id},
        ).scalar_one()
        removal_proof = connection.execute(
            text(
                "SELECT count(*) FROM control.retention_removals "
                "WHERE kind='checkpoint' AND record_key=:key"
            ),
            {"key": str(checkpoint_id)},
        ).scalar_one()
    assert (remaining, removal_proof) == (0, 1), "mandatory checkpoint cleanup did not run"
    assert len(removals) == 1, "checkpoint state removal retained no independent evidence"
    data = removals[0]["record"]["data"]
    assert data["checkpointId"] == checkpoint["checkpointId"]
    assert data["jobId"] == creation["record"]["data"]["jobId"]
    assert data["creationRecordHash"] == creation["recordHash"]
    assert data["stateSha256"] == checkpoint["stateSha256"]
    assert data["payloadBytesReclaimed"] == stored
    assert data["originalDeleteBy"] == creation["record"]["data"]["deleteBy"]
    assert removals[0]["record"]["scopes"] == ["deletion"]
    assert "state" not in data and "content" not in data
    # Publication after removal never recreates or re-signs the original creation.
    assert _commits(journal, "worker_checkpoint_created") == [creation]
    view = e.client.task(task_id)
    assert view["lifecycle"] == "open" and "resultRef" not in view


_LIMITS_ENVIRONMENT = {
    "acceptance": 60,
    "candidates": 3,
    "capture_provider": True,
    "capture_provider_worker": True,
    "capture_provider_checkpoint": True,
}


def lose_source_evidence(e: WorkEnvironment) -> None:
    """Damage the task's own input clock, which no product path may ever do."""
    with e.operator.begin() as connection:
        for statement in (
            "ALTER TABLE control.work_tasks DISABLE TRIGGER pin_task_input_first_clock",
            "UPDATE control.work_tasks SET input_delete_by=NULL",
            "ALTER TABLE control.work_tasks ENABLE TRIGGER pin_task_input_first_clock",
        ):
            connection.execute(text(statement))


def _saved_checkpoint(e: WorkEnvironment) -> tuple[Any, UUID, dict[str, Any]]:
    """Save one real checkpoint, end its worker and run the installed service again."""
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, _ = prepared_session_driver(e, "checkpoint_created", source=RECONCILE_WORKER_SOURCE)
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoint_acknowledged"
    release_session_boundary(fixture, e.container)
    assert wait_session_driver(fixture, e.container)["status"] == "checkpointed"
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    (creation,) = _commits(journal, "worker_checkpoint_created")
    return settings, UUID(boundary["checkpoint"]["checkpointId"]), creation


@pytest.mark.parametrize("work_environment", [_LIMITS_ENVIRONMENT], indirect=True)
@pytest.mark.parametrize("outage", [False, True])
def test_checkpoint_quarantine_is_recorded_and_never_waits_for_custody(
    work_environment: WorkEnvironment, outage: bool
) -> None:
    """Ticket 61: the real sweep quarantines a checkpoint whose source evidence is lost."""
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    settings, checkpoint, creation = _saved_checkpoint(e)

    def relay() -> dict[str, Any] | None:
        with e.operator.begin() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT p.*,q.recorded_at,q.reason FROM control.retention_quarantine q "
                        "LEFT JOIN control.recovery_worker_checkpoint_quarantines p "
                        "ON p.checkpoint_id::text=q.record_key "
                        "WHERE q.kind='worker_checkpoints' AND q.record_key=:key"
                    ),
                    {"key": str(checkpoint)},
                )
                .mappings()
                .one_or_none()
            )
        return None if row is None else dict(row)

    def wait(published: bool) -> dict[str, Any]:
        deadline = time.monotonic() + 90
        while True:
            row = relay()
            if row is not None and (not published or row["terminal_receipt"] is not None):
                return row
            assert time.monotonic() < deadline, f"checkpoint_quarantine_missing: {row}"
            time.sleep(0.5)

    if outage:
        journal.stop_custodian()
    lose_source_evidence(e)
    if outage:
        pending = wait(published=False)
        # The missing relay is the gap. No charge ran, so accounting has no gap.
        assert pending["checkpoint_id"] is None
        with e.operator.begin() as connection:
            assert not connection.execute(
                text("SELECT count(*) FROM control.recovery_accounting_gaps")
            ).scalar_one()
        journal.start_custodian()
    row = wait(published=True)
    assert row["capture_gap"] is outage and row["reason"] == "source_evidence_missing"
    (record,) = _commits(journal, "worker_checkpoint_quarantined")
    data = record["record"]["data"]
    assert data == row["capsule"]
    assert record["record"]["scopes"] == ["deletion"]
    assert data["checkpointId"] == str(checkpoint)
    assert data["providerAgentId"] == settings.instance_id
    assert data["creationRecordHash"] == creation["recordHash"]
    assert data["originalDeleteBy"] == creation["record"]["data"]["deleteBy"]
    assert datetime.fromisoformat(data["quarantinedAt"]) == row["recorded_at"]
    # The restore reader authenticates the same prefix and its creation join.
    kinds = [item["record"]["data"].get("kind") for item in read_restore_prefix(journal)["records"]]
    assert kinds.count("worker_checkpoint_quarantined") == 1
    with e.operator.begin() as connection:
        # The quarantine denies only: the state, its bound and consumption stay.
        kept = connection.execute(
            text(
                "SELECT c.consumed,p.content IS NOT NULL FROM control.worker_checkpoints c "
                "JOIN payload.worker_checkpoints p USING(checkpoint_id) WHERE checkpoint_id=:id"
            ),
            {"id": checkpoint},
        ).one()
    assert tuple(kept) == (False, True)
    for statement in (
        "UPDATE control.recovery_worker_checkpoint_quarantines SET capture_gap=NOT capture_gap",
        "UPDATE control.recovery_worker_checkpoint_quarantines SET terminal_receipt=NULL",
        "DELETE FROM control.recovery_worker_checkpoint_quarantines",
        "TRUNCATE control.recovery_worker_checkpoint_quarantines",
    ):
        with pytest.raises(DBAPIError, match="immutable_worker_checkpoint_quarantine"):
            with e.operator.begin() as connection:
                connection.execute(text(statement))


@pytest.mark.parametrize("work_environment", [_LIMITS_ENVIRONMENT], indirect=True)
def test_shorter_checkpoint_bound_needs_its_published_floor(
    work_environment: WorkEnvironment,
) -> None:
    """Ticket 61: the real v0025 trigger runs with a floor, then without custody."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, checkpoint, creation = _saved_checkpoint(e)
    created = datetime.fromisoformat(creation["record"]["data"]["createdAt"])
    # Both decreases must be shorter than the bound inherited from the task input.
    original = datetime.fromisoformat(creation["record"]["data"]["deleteBy"])
    assert original > created + timedelta(seconds=400)

    def state() -> tuple[datetime, int]:
        with e.operator.begin() as connection:
            row = connection.execute(
                text(
                    "SELECT delete_by,(SELECT count(*) FROM control.recovery_checkpoint_bound_gaps "
                    "WHERE checkpoint_id=:id) FROM control.worker_checkpoints "
                    "WHERE checkpoint_id=:id"
                ),
                {"id": checkpoint},
            ).one()
        return row[0], row[1]

    suffix = settings.database.name.removeprefix("service_")
    migrator = fixture.operator_settings().model_copy(
        update={
            "name": settings.database.name,
            "role": f"migrator_{suffix}",
            "password_file": str(fixture.directory / f"{suffix}.migrator.password"),
        }
    )
    with retention_operator_profile(journal, settings, migrator) as (admin, _):
        result = reconfigure_as_operator(
            journal, admin, operation_id=str(uuid4()), knowledge_seconds=400
        )
        assert result.get("publicationState") == "published", result
        assert state() == (created + timedelta(seconds=400), 0)
        with e.operator.begin() as connection:
            require_recorded_bound(connection, checkpoint)
        (floor,) = _commits(journal, "original_retention_floor")
        assert floor["record"]["data"]["floors"] == [
            {"contentClass": "knowledge", "maximumSeconds": 400}
        ]
        journal.stop_custodian()
        try:
            lost = reconfigure_as_operator(
                journal, admin, operation_id=str(uuid4()), knowledge_seconds=300
            )
            # The decrease is mandatory, so it applies; its missing record is permanent.
            assert lost.get("error") == "journal_capture_gap", lost
            assert state() == (created + timedelta(seconds=300), 1)
        finally:
            journal.start_custodian()
    with e.operator.begin() as connection:
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            require_recorded_bound(connection, checkpoint)
    with pytest.raises(DBAPIError, match="immutable_checkpoint_bound_gap"):
        with e.operator.begin() as connection:
            connection.execute(text("DELETE FROM control.recovery_checkpoint_bound_gaps"))
