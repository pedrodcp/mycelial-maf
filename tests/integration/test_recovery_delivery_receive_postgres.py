"""Inbox receipts keep independent delivery proof before acknowledgement (ticket 48 WP1).

Installed cases for delivery matrix rows V1-V5 (and the receipt part of X5):

- V1 owner events through the installed collection driver (the same source
  process the history-bound cases use), with a real custodian: the
  ``receipt_recorded`` terminal exists before the receipt returns, an outage
  refuses with no row or slot, a source exit after SQL and before the terminal
  is completed by the exact retry, and source-volume loss keeps the spent
  identity in authenticated custody.
- V2/V3/V4 work messages through the peer SDK (``WorkClient.deliver``)
  against the installed provider service.
- V5 the owner receipt read through the owner SDK (``DeliveryClient``).

Every case first registers the ``delivery`` and ``accounting`` producer scopes
(``_allow_delivery``): delivery capture is active for every agent with a
recovery journal profile, and the custodian refuses intents whose scopes are
not registered.
"""

from __future__ import annotations

import json
import os
import platform
import threading
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Engine, text

from mycelial.services.database import create_pool
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.recovery_delivery_change_types import publisher_digest
from mycelial.services.recovery_delivery_changes import MAX_PRINCIPAL_GAPS
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from mycelial.services.settings import ServiceFault
from mycelial.services.work_client import WorkClient
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_history_bound_postgres import _event
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.lossy_transport import LossyTransport
from tools.race_fixture import hold_receipts
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELIVERY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed delivery SDK, TLS PostgreSQL and separate custody",
    ),
]

PROVIDER = {"acceptance": 60, "candidates": 3, "outstanding": 8, "capture_provider": True}
ACCOUNTED = PROVIDER | {"capture_provider_accounting": True}


def _allow_delivery(journal: RecoveryJournalFixture) -> None:
    """Register the delivery and accounting producer scopes, then restart custody."""
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for producer in registry["authorities"][0]["sources"]:
        producer["scopes"] = sorted(set(producer["scopes"]) | {"accounting", "delivery"})
    journal.replace_registry(registry)
    journal.restart_custodian()


def _relays(operator: Engine, row: UUID | None = None) -> list[dict[str, Any]]:
    """Return the inbox delivery relays (all, or one receipt's) in commit order."""
    with operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT row_id,change_id,mutation_xid,capsule,"
                "terminal_receipt IS NOT NULL AS published "
                "FROM control.recovery_delivery_changes WHERE family='inbox' "
                "AND (CAST(:row AS uuid) IS NULL OR row_id=CAST(:row AS uuid)) ORDER BY ordinal"
            ),
            {"row": None if row is None else str(row)},
        ).mappings()
        return [dict(item) for item in rows]


def _confirmed(journal: RecoveryJournalFixture, receipt: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Return the changes of one receipt that custody confirmed.

    The running service deletes the relays of a closed receipt (ticket 62), so a
    service case reads the custodian, which keeps every change.
    """
    return [
        item["record"]["data"]
        for item in all_records(journal)
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "delivery_changed"
        and item["record"]["data"]["after"].get("receiptId") == receipt["receiptId"]
    ]


def _gaps(operator: Engine) -> list[dict[str, Any]]:
    with operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT row_id,first_change_id,principal_id "
                "FROM control.recovery_delivery_gaps WHERE family='inbox'"
            )
        ).mappings()
        return [dict(item) for item in rows]


def _inbox(operator: Engine) -> tuple[int, int]:
    """Return the inbox row count and the aggregate inbox queue counter."""
    with operator.begin() as connection:
        rows = connection.execute(text("SELECT count(*) FROM control.inbox")).scalar_one()
        usage = connection.execute(
            text("SELECT inbox FROM control.delivery_usage WHERE singleton")
        ).scalar_one()
    return int(rows), int(usage)


# -- V1: owner event receipts ---------------------------------------------------------


def test_v1_owner_event_terminal_precedes_the_receipt_and_keeps_digests_only() -> None:
    with _harness("delivery_v1_normal", captured_policy=False) as h:
        _allow_delivery(h.journal)
        event = _event(h)
        receipt = h.call({"operation": "receive_event", "event": event})
        assert receipt.get("processingState") == "pending", receipt
        (relay,) = _relays(h.operator)
        # N: the terminal exists before the receipt was returned.
        assert relay["published"] and str(relay["row_id"]) == receipt["receiptId"]
        after = relay["capsule"]["after"]
        assert relay["capsule"]["plan"]["operation"] == "receipt_recorded"
        assert after["receiptSequence"] == receipt["receiptSequence"]
        assert after["queue"]["delta"] == 1 and after["state"] == "pending"
        assert after["sourceSha256"] == publisher_digest(event["sourceId"])
        assert after["eventSha256"] == publisher_digest(event["eventId"])
        captured = json.dumps(relay["capsule"])
        for secret in (event["sourceId"], event["eventId"], event["payload"]):
            assert secret not in captured
        # R/C: the exact retry returns the identical receipt and records nothing new.
        assert h.call({"operation": "receive_event", "event": event}) == receipt
        assert len(_relays(h.operator)) == 1 and _inbox(h.operator) == (1, 1)


def test_v1_custody_outage_refuses_the_event_with_no_row_or_slot() -> None:
    with _harness("delivery_v1_outage", captured_policy=False) as h:
        _allow_delivery(h.journal)
        event = _event(h)
        h.journal.pause_custodian()
        try:
            refused = h.call({"operation": "receive_event", "event": event})
        finally:
            h.journal.resume_custodian()
        assert refused.get("status") == 503, refused
        assert _inbox(h.operator) == (0, 0) and _relays(h.operator) == []
        # Once custody returns the same event is admitted exactly once.
        receipt = h.call({"operation": "receive_event", "event": event})
        assert receipt.get("processingState") == "pending", receipt
        assert _inbox(h.operator) == (1, 1)


def test_v1_source_exit_before_terminal_is_completed_by_the_exact_retry() -> None:
    with _harness("delivery_v1_interrupt", captured_policy=False) as h:
        _allow_delivery(h.journal)
        event = _event(h)
        assert h.call(
            {
                "operation": "receive_event",
                "event": event,
                "interruptBeforeTerminal": True,
                "interruptKind": "delivery_changed",
            }
        ) == {"interruptedBeforeTerminal": True}
        (pending,) = _relays(h.operator)
        assert not pending["published"] and _inbox(h.operator) == (1, 1)
        # S/V4: the retry reserves nothing new, publishes the original relay first,
        # and returns the original receipt with its original sequence and clock.
        receipt = h.call({"operation": "receive_event", "event": event})
        (published,) = _relays(h.operator)
        assert published["published"] and published["change_id"] == pending["change_id"]
        after = published["capsule"]["after"]
        assert receipt["receiptId"] == after["receiptId"]
        assert receipt["receiptSequence"] == after["receiptSequence"]
        assert receipt["receivedAt"] == after["receivedAt"]
        assert _inbox(h.operator) == (1, 1)


def test_v1_source_volume_loss_keeps_the_spent_event_identity() -> None:
    with _harness("delivery_v1_loss", captured_policy=False) as h:
        _allow_delivery(h.journal)
        event = _event(h)
        receipt = h.call({"operation": "receive_event", "event": event})
        assert receipt.get("processingState") == "pending", receipt
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert "records" in restored, restored
        # L: the restore reader authenticates the receipt chain (deferred, never
        # projected): the spent identity survives as digests only, and the
        # checkpoint grants no delivery coverage.
        delivered = [
            entry["record"]
            for entry in restored["records"]
            if entry["record"]["data"].get("kind") == "delivery_changed"
            or entry["record"]["data"].get("plan", {}).get("operation") == "receipt_recorded"
        ]
        assert {record["phase"] for record in delivered} == {"intent", "commit"}
        assert all("delivery" in record["scopes"] for record in delivered)
        assert event["eventId"] not in json.dumps(delivered)
        assert restored["checkpoint"]["coverageScopes"] == []


def test_v1_two_processes_race_for_the_last_publisher_slot() -> None:
    with _harness("delivery_v1_slot", captured_policy=False) as h:
        _allow_delivery(h.journal)
        first = _event(h)
        assert "receiptId" in h.call({"operation": "receive_event", "event": first})
        with h.operator.begin() as connection:
            connection.execute(text("UPDATE control.delivery_publishers SET inbox=999"))
        rivals = [first | {"eventId": "rival-" + uuid4().hex} for _ in range(2)]
        administrator = h.source.operator_settings().model_copy(
            update={"name": h.settings.database.name}
        )
        start = time.time() + 12
        with ThreadPoolExecutor(2) as pool:
            calls = [
                pool.submit(
                    h.call, {"operation": "receive_event", "event": rival, "startAt": start}
                )
                for rival in rivals
            ]
            time.sleep(max(0, start - 0.5 - time.time()))
            # Both processes wait for the same lock before one of them can take the slot.
            with hold_receipts(administrator) as held:
                held.wait_for(2)
            answers = [call.result(timeout=60) for call in calls]
        winners = [answer for answer in answers if "receiptId" in answer]
        losers = [answer for answer in answers if "receiptId" not in answer]
        assert len(winners) == 1, answers
        assert losers == [{"error": "rate_limited", "status": 429}]
        assert _inbox(h.operator) == (2, 2)
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT inbox FROM control.delivery_publishers")).scalar()
                == 1000
            )
        assert [relay["published"] for relay in _relays(h.operator)] == [True, True]
        assert len(_confirmed(h.journal, winners[0])) == 1


def _peer_event(event_id: str) -> bytes:
    return rfc8785.dumps(
        {
            "sourceId": "peer-history-source",
            "eventId": event_id,
            "typeRef": {"name": "changed", "version": "1"},
            "payload": "operator-selected-signal",
        }
    )


@pytest.mark.parametrize(
    "work_environment", [PROVIDER | {"peer_event_source": True}], indirect=True
)
def test_v1_peer_event_terminal_precedes_the_receipt_and_an_outage_admits_nothing(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _allow_delivery(journal)
    fixture = e.disclosure.case[0].fixture
    before = _inbox(e.operator)
    peer = DeliveryClient(
        e.settings.public_origin, UUID(e.settings.instance_id), e.requester, tls=fixture.tls
    )
    try:
        refused = _peer_event(str(uuid4()))
        journal.pause_custodian()
        try:
            with pytest.raises(ServiceFault) as outage:
                peer.publish_peer_event(refused)
        finally:
            journal.resume_custodian()
        assert outage.value.status == 503
        assert _inbox(e.operator) == before
        name = str(uuid4())
        receipt = peer.publish_peer_event(_peer_event(name))
        assert receipt["processingState"] == "pending"
        # The custodian confirmed the receipt of this publisher, with digests only.
        (change,) = [
            item
            for item in _confirmed(journal, receipt)
            if item["plan"]["operation"] == "receipt_recorded"
        ]
        after = change["after"]
        assert after["principalId"] == fixture.agent_principal_id
        assert after["channel"] == "event" and after["queue"]["delta"] == 1
        assert after["eventSha256"] == publisher_digest(name)
        captured = json.dumps(change)
        assert name not in captured and "peer-history-source" not in captured
        assert "operator-selected-signal" not in captured
        # The same event gets the same receipt, and no new row.
        assert peer.publish_peer_event(_peer_event(name)) == receipt
        assert _inbox(e.operator)[0] == before[0] + 1
    finally:
        peer.close()


# -- V2: work message receipts --------------------------------------------------------


@pytest.mark.parametrize("work_environment", [ACCOUNTED], indirect=True)
def test_v2_work_request_receipt_commits_with_capacity_accounting_and_dedups(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    (relay,) = _relays(e.operator, UUID(receipt["receiptId"]))
    assert relay["published"] and relay["capsule"]["plan"]["operation"] == "message_received"
    after = relay["capsule"]["after"]
    assert after["state"] == "processed" and after["queue"]["delta"] == 0
    assert after["messageId"] == message["messageId"] and "statusPath" not in json.dumps(after)
    with e.operator.begin() as connection:
        # Ticket 44 C1 capacity accounting committed in the same SQL transaction.
        same = connection.execute(
            text(
                "SELECT count(*) FROM control.recovery_accounting_changes WHERE mutation_xid=:xid"
            ),
            {"xid": relay["mutation_xid"]},
        ).scalar_one()
    assert same >= 1
    # R (lost 202 reply) and C (duplicate messageId): the identical receipt, one relay.
    assert e.client.deliver(message, disclosure_receipt=permission) == receipt
    assert len(_relays(e.operator, UUID(receipt["receiptId"]))) == 1


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v2_custody_outage_refuses_the_request_with_no_receipt(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    before = _inbox(e.operator)
    e.provider_journal.pause_custodian()
    try:
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            e.client.deliver(message, disclosure_receipt=permission)
    finally:
        e.provider_journal.resume_custodian()
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.work_requests WHERE request_id=:id"),
                {"id": UUID(message["payload"]["requestId"])},
            ).scalar_one()
            == 0
        )
    assert _inbox(e.operator) == before
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    assert len(_confirmed(e.provider_journal, receipt)) == 1


def _requester_client(e: WorkEnvironment, transport: LossyTransport | None = None) -> WorkClient:
    """Make one more client of the same requester."""
    return WorkClient(
        e.settings.public_origin,
        UUID(e.settings.instance_id),
        UUID(e.disclosure.case[0].fixture.agent_id),
        e.requester,
        tls=e.disclosure.case[0].fixture.tls,
        transport=transport,
    )


def _requests(e: WorkEnvironment, message: Mapping[str, Any]) -> int:
    with e.operator.begin() as connection:
        return int(
            connection.execute(
                text("SELECT count(*) FROM control.work_requests WHERE request_id=:id"),
                {"id": UUID(message["payload"]["requestId"])},
            ).scalar_one()
        )


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v2_lost_answer_and_its_retry_keep_one_receipt(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _allow_delivery(journal)
    fixture = e.disclosure.case[0].fixture
    transport = LossyTransport(fixture.tls)
    client = _requester_client(e, transport)
    try:
        # R: the service answers 202, but the requester never gets the answer.
        message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
        transport.lose = 1
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            client.deliver(message, disclosure_receipt=permission)
        assert transport.lost == [202] and _requests(e, message) == 1
        receipt = client.deliver(message, disclosure_receipt=permission)
        assert client.receipt(UUID(message["messageId"])) == receipt
        assert len(_confirmed(journal, receipt)) == 1 and _requests(e, message) == 1
    finally:
        client.close()


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v2_race_of_one_message_keeps_one_receipt(work_environment: WorkEnvironment) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _allow_delivery(journal)
    together = threading.Barrier(2)
    transports = [
        LossyTransport(e.disclosure.case[0].fixture.tls, together=together) for _ in range(2)
    ]
    clients = [_requester_client(e, transport) for transport in transports]

    def deliver(client: WorkClient, message: dict[str, Any], permission: UUID) -> dict[str, Any]:
        # The service checks one application schema at a time and refuses a second check with
        # 429. The copy then comes again while the service still works on the first one.
        until = time.monotonic() + 10
        while True:
            try:
                return client.deliver(message, disclosure_receipt=permission)
            except ServiceFault as error:
                if error.status != 429 or time.monotonic() >= until:
                    raise
            time.sleep(0.02)

    overlapped = 0
    try:
        for _ in range(3):
            message, permission = request_with_disclosure(
                e, accept_seconds=60, complete_seconds=180
            )
            before = _inbox(e.operator)[0]
            together.reset()
            for transport in transports:
                transport.together = together
            with ThreadPoolExecutor(2) as pool:
                calls = [pool.submit(deliver, client, message, permission) for client in clients]
                answers = [call.result(timeout=30) for call in calls]
            # C: the service had both accepted copies before it answered one of them.
            overlapped += max(item.sent for item in transports) < min(
                item.answered for item in transports
            )
            assert answers[0] == answers[1]
            assert _inbox(e.operator)[0] == before + 1 and _requests(e, message) == 1
            assert len(_confirmed(journal, answers[0])) == 1
        assert overlapped
    finally:
        for client in clients:
            client.close()


# -- V3: requester stop receipts ------------------------------------------------------


def _stop(e: WorkEnvironment, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    base = e.disclosure.case[0]
    return {
        "protocolVersion": "1",
        "kind": kind,
        "messageId": str(uuid4()),
        "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "networkId": e.settings.network_id,
        "senderAgentId": base.agent_settings.instance_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": payload,
    }


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v3_withdrawal_commits_with_a_gap_during_outage_and_stays_refused_until_recovery(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    e.client.deliver(message, disclosure_receipt=permission)
    request = UUID(message["payload"]["requestId"])
    withdrawal = _stop(e, "work.withdraw", {"requestId": str(request)})
    e.provider_journal.pause_custodian()
    try:
        # M: the stop commits; without proof it cannot be acknowledged.
        with pytest.raises(ServiceFault):
            e.client.deliver(withdrawal)
    finally:
        e.provider_journal.resume_custodian()
    gaps = _gaps(e.operator)
    assert len(gaps) == 1 and gaps[0]["principal_id"] is None
    relays_before = _relays(e.operator)
    with e.operator.begin() as connection:
        decision = connection.execute(
            text("SELECT decision->>'decision' FROM control.work_requests WHERE request_id=:id"),
            {"id": request},
        ).scalar_one()
    assert decision == "withdrawn"
    # Decision 44: the outage stop also marked the ticket 41 sticky record gap,
    # so every later first-bound capture, including this redelivery, stays
    # refused and retryable until ticket 49 closes the gap. The stop effect is
    # already committed, no receipt is invented, and the gap stays as evidence.
    with e.operator.begin() as connection:
        assert connection.execute(
            text("SELECT capture_gap FROM control.retention_health WHERE singleton")
        ).scalar_one()
    for _ in range(2):
        with pytest.raises(ServiceFault) as refused:
            e.client.deliver(withdrawal)
        assert refused.value.status == 503
    # The refused retries add no relay. The service may meanwhile delete a relay of
    # the closed request (ticket 62), so an earlier relay need not stay.
    assert all(relay in relays_before for relay in _relays(e.operator))
    assert _gaps(e.operator) == gaps


def _close_gaps_as_a_planned_stop(e: WorkEnvironment) -> None:
    """Remove the gaps that the baseline of a planned stop replaces."""
    administrator = create_pool(
        e.disclosure.case[0]
        .fixture.operator_settings()
        .model_copy(update={"name": e.settings.database.name}),
        1,
        control=False,
    )
    try:
        with administrator.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            close_gaps(connection, closable_gaps(connection))
    finally:
        administrator.dispose()


def _record_gap(operator: Engine) -> bool:
    with operator.begin() as connection:
        return bool(
            connection.execute(
                text("SELECT capture_gap FROM control.retention_health WHERE singleton")
            ).scalar_one()
        )


def _delivered_after(e: WorkEnvironment, message: dict[str, Any], seconds: int) -> dict[str, Any]:
    """Repeat one stop until the service answers. Only "try again later" is repeated."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return e.client.deliver(message)
        except ServiceFault as error:
            if error.status != 503 or time.monotonic() >= deadline:
                raise
        time.sleep(0.5)


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v3_task_cancel_in_an_outage_gets_an_after_gap_receipt_after_a_planned_stop(
    work_environment: WorkEnvironment,
) -> None:
    from tests.integration.test_recovery_provider_acceptance_postgres import published_decision

    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _allow_delivery(journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task = UUID(decision["taskRef"]["taskId"])
    cancel = _stop(e, "task.cancel", {"taskRef": decision["taskRef"]})
    journal.pause_custodian()
    try:
        with pytest.raises(ServiceFault):
            e.client.deliver(cancel)
    finally:
        journal.resume_custodian()
    # M: the task stops although the service cannot prove or acknowledge the message.
    with e.operator.begin() as connection:
        stopped = connection.execute(
            text(
                "SELECT record->'cancellation'->>'state' FROM control.work_tasks WHERE task_id=:id"
            ),
            {"id": task},
        ).scalar_one()
    assert stopped != "none"
    (gap,) = _gaps(e.operator)
    assert gap["principal_id"] is None and _record_gap(e.operator)
    # Decision 44: with custody back, the same message stays refused.
    for _ in range(2):
        with pytest.raises(ServiceFault) as refused:
            e.client.deliver(cancel)
        assert refused.value.status == 503
    assert _gaps(e.operator) == [gap]
    # Decision 20: a planned stop closes the record gap. The stop message has no row, so its
    # own gap stays, and the next delivery records a receipt that names it.
    _close_gaps_as_a_planned_stop(e)
    assert not _record_gap(e.operator) and _gaps(e.operator) == [gap]
    receipt = _delivered_after(e, cancel, 20)
    assert receipt["receiptId"] == str(gap["row_id"])
    (change,) = _confirmed(journal, receipt)
    assert change["plan"]["afterGapChangeId"] == str(gap["first_change_id"])
    assert change["plan"]["mandatory"] is False and change["after"]["safety"] is True
    assert e.client.deliver(cancel) == receipt
    assert len(_confirmed(journal, receipt)) == 1 and _gaps(e.operator) == [gap]


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v3_failure_of_only_the_delivery_record_stops_no_other_work(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _allow_delivery(journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    e.client.deliver(message, disclosure_receipt=permission)
    withdrawal = _stop(e, "work.withdraw", {"requestId": message["payload"]["requestId"]})
    # The custodian is in service, but it refuses each delivery record of this agent.
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for producer in registry["authorities"][0]["sources"]:
        producer["scopes"] = [scope for scope in producer["scopes"] if scope != "delivery"]
    journal.replace_registry(registry)
    journal.restart_custodian()
    with pytest.raises(ServiceFault) as refused:
        e.client.deliver(withdrawal)
    assert refused.value.status == 503
    # The stop has its receipt row. Only the delivery proof is absent.
    (gap,) = _gaps(e.operator)
    assert gap["principal_id"] is None and not _record_gap(e.operator)
    with e.operator.begin() as connection:
        state = connection.execute(
            text("SELECT state FROM control.inbox WHERE receipt_id=:id"), {"id": gap["row_id"]}
        ).scalar_one()
    assert state == "processed"
    _allow_delivery(journal)
    with pytest.raises(ServiceFault) as repeated:
        e.client.deliver(withdrawal)
    assert repeated.value.status == 503
    # No record gap exists, so a different request is received as usual.
    other, other_permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    received = e.client.deliver(other, disclosure_receipt=other_permission)
    assert len(_confirmed(journal, received)) == 1
    # A planned stop closes the gap, the agent records the row, and the receipt is returned.
    _close_gaps_as_a_planned_stop(e)
    assert _gaps(e.operator) == []
    receipt = _delivered_after(e, withdrawal, 60)
    assert receipt["receiptId"] == str(gap["row_id"])
    (change,) = _confirmed(journal, receipt)
    assert change["plan"]["operation"] == "delivery_adopted"


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v3_unknown_subject_stop_gaps_are_bounded_per_principal(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    e.provider_journal.pause_custodian()
    try:
        for _ in range(MAX_PRINCIPAL_GAPS):
            with pytest.raises(ServiceFault):
                e.client.deliver(_stop(e, "work.withdraw", {"requestId": str(uuid4())}))
        with pytest.raises(ServiceFault) as refused:
            e.client.deliver(_stop(e, "work.withdraw", {"requestId": str(uuid4())}))
        assert refused.value.status == 429
    finally:
        e.provider_journal.resume_custodian()
    gaps = _gaps(e.operator)
    assert len(gaps) == MAX_PRINCIPAL_GAPS and len({gap["principal_id"] for gap in gaps}) == 1


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v2_task_input_and_v3_task_cancel_receipts_publish_before_acknowledgement(
    work_environment: WorkEnvironment,
) -> None:
    """V2 ``task.input`` and V3 ``task.cancel`` on one accepted task, custody up."""
    from tests.integration.test_recovery_provider_acceptance_postgres import (
        published_decision,
    )
    from tests.integration.test_work_postgres import input_with_disclosure

    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task = e.client.task(UUID(decision["taskRef"]["taskId"]))
    # V2: the input receipt is processed in its own transaction (net delta 0)
    # and its terminal exists before the 202; the redelivery is identical.
    input_message, input_permission = input_with_disclosure(e, task)
    received = e.client.deliver(input_message, disclosure_receipt=input_permission)
    (relay,) = _confirmed(e.provider_journal, received)
    after = relay["after"]
    assert relay["plan"]["operation"] == "message_received"
    assert after["messageKind"] == "task.input" and after["state"] == "processed"
    assert after["queue"]["delta"] == 0 and after["safety"] is False
    assert "hello" not in json.dumps(relay)
    assert e.client.deliver(input_message, disclosure_receipt=input_permission) == received
    assert len(_confirmed(e.provider_journal, received)) == 1
    # V3: the cancel stop is a mandatory safety receipt, published before the 202.
    cancel = _stop(e, "task.cancel", {"taskRef": decision["taskRef"]})
    stopped = e.client.deliver(cancel)
    (stop,) = _confirmed(e.provider_journal, stopped)
    after = stop["after"]
    assert stop["plan"]["operation"] == "stop_received"
    assert after["messageKind"] == "task.cancel" and after["safety"] is True
    assert after["state"] == "processed" and after["queue"]["delta"] == 0
    assert e.client.deliver(cancel) == stopped
    assert len(_confirmed(e.provider_journal, stopped)) == 1
    assert e.client.task(UUID(decision["taskRef"]["taskId"]))["cancellation"]["state"] in {
        "requested",
        "confirmed",
    }
    assert _gaps(e.operator) == []


# -- V4/V5: deduplicated returns and receipt reads ------------------------------------


@pytest.mark.parametrize("work_environment", [PROVIDER], indirect=True)
def test_v4_conflicting_digest_is_409_and_v5_owner_read_needs_the_terminal(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    receipt = e.client.deliver(message, disclosure_receipt=permission)
    changed = dict(message, sentAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"))
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.deliver(changed, disclosure_receipt=permission)
    fixture = e.disclosure.case[0].fixture
    # The provider's enabled owner service principal (``owner:records:read``;
    # the fixture disables the provisioned owner principals) reads the receipt
    # through the owner SDK on the control origin, only after its terminal.
    owner = DeliveryClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        assert owner.read_receipt(UUID(message["messageId"])) == receipt
    finally:
        owner.close()
    assert len(_confirmed(e.provider_journal, receipt)) == 1
