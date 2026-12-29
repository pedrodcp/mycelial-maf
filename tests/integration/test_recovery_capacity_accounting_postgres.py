"""Exercise provider capacity publication through the installed peer and owner APIs."""

from __future__ import annotations

import json
import os
import platform
import re
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import sql

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_work_fixture import (
    allow_capacity_sql,
    capacity_refusals,
    release_acceptance_boundary,
    wait_capacity_boundary,
)
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A44", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed provider, PostgreSQL and independent accounting custody",
    ),
]

_PROFILE = {
    "acceptance": 120,
    "candidates": 3,
    "custody_bytes": 67108864,
    "capture_provider": True,
    "capture_provider_accounting": True,
}


def _owner(e: WorkEnvironment) -> WorkerClient:
    return WorkerClient(
        e.settings.control_origin,
        UUID(e.settings.instance_id),
        e.policies.session,
        tls=e.disclosure.case[0].fixture.tls,
    )


def _request(e: WorkEnvironment) -> tuple[dict[str, Any], UUID]:
    return request_with_disclosure(e, accept_seconds=120, input_seconds=150, complete_seconds=210)


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            **_PROFILE,
            "provider_acceptance_seconds": 60,
            "provider_acceptance_fault": "block_capacity_admission_terminal",
        }
    ],
    indirect=True,
)
def test_capacity_admission_waits_for_proof_before_acknowledgement_and_reuse(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    original, receipt = _request(e)
    competing, competing_receipt = _request(e)
    request_id = UUID(original["payload"]["requestId"])
    competing_id = UUID(competing["payload"]["requestId"])
    with closing(_owner(e)) as owner:
        before = owner.capacity()
        journal.stop_custodian()
        try:
            with pytest.raises(ServiceFault, match="temporarily_unavailable"):
                e.client.deliver(original, disclosure_receipt=receipt)
            with pytest.raises(ServiceFault, match="not_found"):
                e.client.request(request_id)
            assert owner.capacity()["revision"] == before["revision"]
        finally:
            journal.start_custodian()

        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(original, disclosure_receipt=receipt)
        intent = wait_capacity_boundary(fixture, e.container, intent=True)
        assert intent["requestId"] == str(request_id)
        transaction = intent["transactionId"]
        pending = journal.sdk("transaction", role="reader", transactionId=transaction)
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        first_plan = pending["accountingPlan"]
        reserved = first_plan["proposal"]
        assert reserved["requestId"] == str(request_id)
        assert reserved["offeredAcceptBy"] == original["payload"]["acceptBy"]
        first_received = datetime.fromisoformat(reserved["receivedAt"])
        first_acceptance = datetime.fromisoformat(reserved["acceptEndsAt"])
        assert first_acceptance - first_received == timedelta(seconds=60)
        assert first_acceptance < datetime.fromisoformat(reserved["offeredAcceptBy"])
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(request_id)
        assert owner.capacity()["revision"] == before["revision"]

        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(
            fixture,
            e.settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            recovery_journal=journal,
            accounting_journal=journal,
            work_acceptance_fault="block_capacity_admission_terminal",
        )
        allow_capacity_sql(fixture, e.container)
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(original, disclosure_receipt=receipt)
        marker = wait_capacity_boundary(fixture, e.container)
        assert marker == intent
        pending = journal.sdk("transaction", role="reader", transactionId=marker["transactionId"])
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        held = owner.capacity()
        assert held["revision"] == before["revision"] + 1
        assert held["pendingUsed"] == before["pendingUsed"] + 1
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.request(request_id)
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(competing, disclosure_receipt=competing_receipt)
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(competing_id)
        assert owner.capacity()["revision"] == held["revision"]

        release_acceptance_boundary(fixture, e.container)
        journal.restart_custodian()
        with ThreadPoolExecutor(max_workers=2) as callers:
            first_retry = callers.submit(e.client.deliver, original, disclosure_receipt=receipt)
            second_retry = callers.submit(e.client.deliver, original, disclosure_receipt=receipt)
            acknowledged = first_retry.result(timeout=12)
            assert second_retry.result(timeout=12) == acknowledged
        assert acknowledged["state"] == "recorded"
        assert e.client.deliver(original, disclosure_receipt=receipt) == acknowledged
        assert owner.capacity()["revision"] == held["revision"]
        # The admission fixture holds the provider scheduler. The original hold
        # stays occupied while the same eligible contender retries.
        assert e.client.request(request_id)["decision"] == "pending"
        try:
            contender_acknowledged = e.client.deliver(
                competing, disclosure_receipt=competing_receipt
            )
        except ServiceFault as error:
            codes = capacity_refusals(fixture, e.container)
            pytest.fail(f"competing_capacity_delivery_refused_{error.status}, categories={codes}")
        assert contender_acknowledged["state"] == "recorded"
        assert owner.capacity()["pendingUsed"] == held["pendingUsed"] + 1

    fixture.docker("stop", "--time", "1", e.container)
    before_loss = read_restore_prefix(journal)["records"]
    e.operator.dispose()
    database = e.settings.database.name
    assert re.fullmatch(r"service_workprovider_[0-9a-f]{8}", database)
    with fixture._disk_lock:
        (source,) = [item for item in fixture._disk_databases if item.name == database]
        assert source.port == fixture.database_port
        with fixture.connect() as connection:
            connection.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database))
            )
            assert (
                connection.execute(
                    "SELECT 1 FROM pg_database WHERE datname=%s", (database,)
                ).fetchone()
                is None
            )
        fixture._disk_databases.remove(source)
    independent = read_restore_prefix(journal)
    assert independent["records"] == before_loss
    (first,) = [
        item["record"]["data"]
        for item in independent["records"]
        if item["record"]["phase"] == "commit" and item["record"]["transactionId"] == transaction
    ]
    assert first["plan"] == first_plan
    assert first["after"] == reserved
    assert first["after"]["pending"] == first["plan"]["before"]["pending"] + 1
    assert not {"decisionMetadata", "constraints", "input"} & set(first["after"])
    assert "decisionMetadata" not in json.dumps(first)
    assert independent["checkpoint"]["coverageScopes"] == []
    assert independent["checkpoint"]["stateRoot"] is None


@pytest.mark.parametrize(
    "work_environment",
    [{**_PROFILE, "provider_acceptance_fault": "block_capacity_release_terminal"}],
    indirect=True,
)
def test_confirmed_cancellation_cannot_reuse_pending_capacity_until_publication(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    original, receipt = _request(e)
    competing, competing_receipt = _request(e)
    request_id = UUID(original["payload"]["requestId"])
    competing_id = UUID(competing["payload"]["requestId"])
    with closing(_owner(e)) as owner:
        assert e.client.deliver(original, disclosure_receipt=receipt)["state"] == "recorded"
        decision = published_decision(e, request_id)
        assert decision["decision"] == "accepted"
        task = UUID(decision["taskRef"]["taskId"])
        held = owner.capacity()
        assert (
            e.client.deliver(
                {
                    **original,
                    "kind": "task.cancel",
                    "messageId": str(uuid4()),
                    "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    "payload": {"taskRef": decision["taskRef"]},
                }
            )["state"]
            == "recorded"
        )
        intent = wait_capacity_boundary(fixture, e.container, intent=True)
        assert intent["requestId"] == str(request_id)
        stopped = e.client.task(task)
        assert stopped["lifecycle"] == "cancelled"
        assert stopped["cancellation"]["state"] == "confirmed"
        assert stopped["executionObservation"]["state"] == "not_started"
        assert owner.capacity()["revision"] == held["revision"]
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(competing, disclosure_receipt=competing_receipt)
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(competing_id)
        allow_capacity_sql(fixture, e.container)
        marker = wait_capacity_boundary(fixture, e.container)
        assert marker == intent
        pending = journal.sdk("transaction", role="reader", transactionId=marker["transactionId"])
        assert pending["state"] == "pending"
        released = owner.capacity()
        assert released["pendingUsed"] == held["pendingUsed"] - 1
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(competing, disclosure_receipt=competing_receipt)
        with pytest.raises(ServiceFault, match="not_found"):
            e.client.request(competing_id)
        assert owner.capacity()["revision"] == released["revision"]

        release_acceptance_boundary(fixture, e.container)
        until = time.monotonic() + 20
        while (
            journal.sdk("transaction", role="reader", transactionId=marker["transactionId"])[
                "state"
            ]
            != "committed"
        ):
            if time.monotonic() >= until:
                pytest.fail("capacity_release_not_published")
            time.sleep(0.1)
        assert (
            e.client.deliver(competing, disclosure_receipt=competing_receipt)["state"] == "recorded"
        )
        assert owner.capacity()["pendingUsed"] == held["pendingUsed"]


@pytest.mark.parametrize(
    "work_environment",
    [{**_PROFILE, "provider_acceptance_fault": "block_capacity_release_terminal"}],
    indirect=True,
)
def test_capacity_release_is_published_once_after_outage_and_service_restarts(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None

    def restart(*, faulty: bool) -> None:
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(
            fixture,
            e.settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            recovery_journal=journal,
            accounting_journal=journal,
            work_acceptance_fault="block_capacity_release_terminal" if faulty else None,
        )

    def until(ready: Callable[[], bool], reason: str) -> None:
        deadline = time.monotonic() + 40
        while not ready():
            if time.monotonic() >= deadline:
                pytest.fail(reason)
            time.sleep(0.2)

    original, receipt = _request(e)
    request_id = UUID(original["payload"]["requestId"])
    with closing(_owner(e)) as owner:
        assert e.client.deliver(original, disclosure_receipt=receipt)["state"] == "recorded"
        decision = published_decision(e, request_id)
        assert decision["decision"] == "accepted"
        held = owner.capacity()
        cancellation = {
            **original,
            "kind": "task.cancel",
            "messageId": str(uuid4()),
            "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "payload": {"taskRef": decision["taskRef"]},
        }
        assert e.client.deliver(cancellation)["state"] == "recorded"
        intent = wait_capacity_boundary(fixture, e.container, intent=True)
        assert intent["requestId"] == str(request_id)
        transaction = intent["transactionId"]
        assert owner.capacity()["revision"] == held["revision"]

        # A service that ends before SQL keeps the hold and repeats the same intent.
        restart(faulty=True)
        assert wait_capacity_boundary(fixture, e.container, intent=True) == intent
        assert owner.capacity()["revision"] == held["revision"]

        # A service that ends before publication leaves the release pending.
        allow_capacity_sql(fixture, e.container)
        until(lambda: owner.capacity()["revision"] != held["revision"], "release_not_committed")
        marker = wait_capacity_boundary(fixture, e.container)
        assert marker == intent
        released = owner.capacity()
        assert released["pendingUsed"] == held["pendingUsed"] - 1
        journal.stop_custodian()
        try:
            restart(faulty=True)
            assert owner.capacity()["revision"] == released["revision"]
        finally:
            journal.start_custodian()
        pending = journal.sdk("transaction", role="reader", transactionId=transaction)
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        competing, competing_receipt = _request(e)
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(competing, disclosure_receipt=competing_receipt)
        assert owner.capacity()["revision"] == released["revision"]

        restart(faulty=False)
        until(
            lambda: (
                journal.sdk("transaction", role="reader", transactionId=transaction)["state"]
                == "committed"
            ),
            "capacity_release_not_published",
        )
        assert owner.capacity()["revision"] == released["revision"]
        assert (
            e.client.deliver(competing, disclosure_receipt=competing_receipt)["state"] == "recorded"
        )
    records = [
        item["record"]
        for item in read_restore_prefix(journal)["records"]
        if (item["record"]["data"].get("plan") or {}).get("operation")
        == "work_reservation_released"
        and item["record"]["data"]["plan"]["before"]["requestId"] == str(request_id)
    ]
    assert [record["phase"] for record in records] == ["intent", "commit"]
    assert {record["transactionId"] for record in records} == {transaction}
