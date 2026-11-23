"""Capture genuine source generation transitions before acknowledging fresh authority.

These installed SDK cases use actual PostgreSQL/TLS and independently registered
Unix identities. They do not exercise OIDC or need a running identity provider.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.database import create_pool
from mycelial.services.operator import register_event_source
from tests.integration.test_delivery_postgres import event, message
from tools.recovery_capture_fixture import (
    acquire_as_producer,
    run_captured_source_sdk,
    source_profile,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CAPTURE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source SDK, private TLS PG and distinct-UID custody",
    ),
]

_COORDINATOR_SOURCE = """
import hashlib
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore

settings = ServiceSettings.model_validate_json(Path('/source/settings.json').read_bytes())
settings = settings.model_copy(update={'recovery_journal_profile': '/producer/profile.json'})
pools = DatabasePools(settings.database, settings.kind)
delivery = DeliveryStore(ControlStore(pools, settings))


def coordinator():
    return DeliveryCoordinator(delivery, compatibility_only=True)


def attempt(operation):
    try:
        return operation()
    except ServiceFault as error:
        return error.code


def lease():
    with pools.ordinary.begin() as connection:
        return tuple(connection.execute(text(
            'SELECT generation,holder::text,expires_at::text,expires_at>clock_timestamp() '
            'FROM control.coordinator WHERE singleton'
        )).one())


def wait_until_expired():
    deadline = time.monotonic() + 15
    while lease()[3]:
        if time.monotonic() >= deadline:
            raise RuntimeError('fixture_lease_did_not_expire')
        time.sleep(0.05)


def relay(generation):
    with pools.ordinary.begin() as connection:
        return tuple(connection.execute(text(
            'SELECT transaction_id::text,terminal_receipt IS NOT NULL '
            'FROM control.recovery_journal_outbox WHERE after_generation=:generation'
        ), {'generation': generation}).one())
"""

_PENDING_DELIVERY = """
from mycelial.services import coordinator as coordinator_runtime


def run():
    request = json.loads(sys.stdin.read(65537))
    # Delivery records accept only UUIDv4 principals (as every journal entity).
    principal = UUID('00000000-0000-4000-8000-000000000301')
    identity = AuthenticatedIdentity(principal, UUID(settings.instance_id), 'harness', 'fresh')
    delivery.receive_event(identity, rfc8785.dumps(request['event']))
    previous = coordinator()
    acquired = attempt(previous.acquire)
    if acquired is not True:
        return {'fixtureAcquisition': acquired}

    queued = OutgoingDelivery(uuid4(), principal, request['queued'])
    fresh = OutgoingDelivery(uuid4(), principal, request['fresh'])

    def enqueue(holder, intent):
        with pools.ordinary.begin() as connection:
            connection.execute(text('SELECT singleton FROM control.storage_usage FOR UPDATE'))
            holder.enqueue(connection, intent)

    # The fresh intent has its own valid first-bound proof before the fence fault.
    previous.prepare_outgoing((queued, fresh))
    enqueue(previous, queued)
    previous.publish_outgoing((queued,))
    # Model a live SQL generation with a missing relay. Roll back only the
    # fixture fault so the same eligible intent can exercise the real next lease.
    with pools.ordinary.begin() as connection:
        connection.execute(text('SELECT singleton FROM control.coordinator FOR UPDATE'))
        connection.execute(text('SELECT singleton FROM control.storage_usage FOR UPDATE'))
        with connection.begin_nested() as probe:
            connection.execute(text('UPDATE control.coordinator SET generation=generation+1'))
            missing = attempt(lambda: previous.enqueue(connection, fresh))
            leaked = connection.execute(text(
                'SELECT count(*) FROM control.outbox WHERE intent_id=:id'
            ), {'id': fresh.intent_id}).scalar_one()
            probe.rollback()
    wait_until_expired()
    expired = attempt(previous.renew)
    holder = coordinator()
    handled, sent = [], []

    def handle(body, connection):
        handled.append(body['payload'])
        return []

    def send(body):
        sent.append(body['messageId'])
        return {
            'receiptId': str(uuid4()),
            'commandId': body['messageId'],
            'bodySha256': hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
            'recordedAt': datetime.now(UTC).isoformat().replace('+00:00', 'Z'),
            'state': 'recorded',
            'statusPath': f"/v1/agents/{body['recipientAgentId']}/receipts/{body['messageId']}",
        }

    def snapshot():
        with pools.ordinary.begin() as connection:
            return tuple(connection.execute(text(statement)).all() for statement in (
                'SELECT state,claim_generation,claim_until::text FROM control.inbox',
                'SELECT intent_id,state,claim_generation,attempt_generation,claim_until::text '
                'FROM control.outbox ORDER BY intent_id',
                'SELECT inbox,outbox FROM control.delivery_usage WHERE singleton',
                'SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton',
                'SELECT count(*) FROM payload.deliveries',
            ))

    actual_commit = JournalClient.commit_intent

    def hold_terminal(client, intent, capsule):
        # Ticket 48: the coordinator first publishes its own committed delivery
        # relays (decision 30); custody is up for them. Only the fence is held.
        if capsule.kind == 'delivery_changed':
            return actual_commit(client, intent, capsule)
        if capsule.kind != 'coordinator_fenced':
            raise RuntimeError('fixture_unexpected_terminal')
        raise ServiceFault('journal_unavailable')

    with patch.object(JournalClient, 'commit_intent', hold_terminal):
        failed = attempt(holder.acquire)
        source = lease()
        pending = relay(source[0])
        before = snapshot()
        blocked = {
            'process': attempt(lambda: holder.process_one(handle)),
            'dispatch': attempt(lambda: holder.dispatch_one(send)),
            'renew': attempt(holder.renew),
            'enqueue': attempt(lambda: enqueue(holder, fresh)),
            'otherHolder': attempt(coordinator().acquire),
        }
        untouched = snapshot() == before and lease()[:3] == source[:3] and not handled and not sent

    resumed = attempt(holder.acquire)
    after_retry = {'lease': lease(), 'relay': relay(source[0])}
    result = {
        'missingProof': {'enqueue': missing, 'outboxRows': leaked},
        'expired': expired,
        'failed': failed,
        'source': source,
        'pending': pending,
        'blocked': blocked,
        'untouched': untouched,
        'resumed': resumed,
        'afterRetry': after_retry,
    }
    if resumed is True:
        renewal = attempt(holder.renew)
        renewed = lease()
        with pools.ordinary.begin() as connection:
            renewed_later = connection.execute(text(
                'SELECT expires_at>CAST(:original AS timestamptz) '
                'FROM control.coordinator WHERE singleton'
            ), {'original': source[2]}).scalar_one()
        def reserve_and_enqueue(owner, intent):
            # Ticket 48 decision 29: a D1 intent reserved before SQL is held by
            # the coordinator instance that reserved it and dropped when any of
            # its operations exits, so the holder reserves it right before.
            owner.prepare_outgoing((intent,))
            enqueue(owner, intent)

        result['publishedOperations'] = {
            'renew': renewal,
            'renewedLater': renewed_later,
            'sameLease': renewed[:2] == source[:2],
            'process': attempt(lambda: holder.process_one(handle)),
            'dispatch': attempt(lambda: holder.dispatch_one(send)),
            'enqueue': attempt(lambda: reserve_and_enqueue(holder, fresh)),
        }
        holder.publish_outgoing((fresh,))
        with pools.ordinary.begin() as connection:
            result['inbox'] = [list(row) for row in connection.execute(text(
                'SELECT state,claim_generation FROM control.inbox'
            ))]
            result['outbox'] = [list(row) for row in connection.execute(text(
                'SELECT state,claim_generation,attempt_generation FROM control.outbox '
                'ORDER BY state'
            ))]
        require_record = coordinator_runtime.require_record

        def reacquire_before_transport(store, connection, kind, key):
            # Inject source lease loss after the attempt commits. Reacquisition
            # uses the same object and the actual coordinator and custody owners.
            with pools.ordinary.begin() as other:
                other.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
            result['reacquired'] = attempt(holder.acquire)
            require_record(store, connection, kind, key)

        with patch.object(coordinator_runtime, 'require_record', reacquire_before_transport):
            result['staleDispatch'] = attempt(lambda: holder.dispatch_one(send))
        with pools.ordinary.begin() as connection:
            result['staleClaim'] = list(connection.execute(text(
                'SELECT state,claim_generation,attempt_generation FROM control.outbox '
                'WHERE intent_id=:id'
            ), {'id': fresh.intent_id}).one())
        result['replacementGeneration'] = lease()[0]
    return dict(result, handled=handled, sent=sent)


try:
    print(json.dumps(run()))
except ServiceFault as error:
    print(json.dumps({'fixtureError': error.code}))
finally:
    pools.close()
"""

_RESERVATION_RETRY = """
def run():
    holder = coordinator()
    reservations = []
    reserve = JournalClient.reserve_intent

    def observe_reservation(client, request):
        receipt = reserve(client, request)
        reservations.append(receipt.model_dump(mode='json'))
        if len(reservations) == 1:
            raise ServiceFault('journal_unavailable')
        return receipt

    def hold_terminal(client, intent, capsule):
        raise ServiceFault('journal_unavailable')

    initial = lease()
    with (
        patch.object(JournalClient, 'reserve_intent', observe_reservation),
        patch.object(JournalClient, 'commit_intent', hold_terminal),
    ):
        lost_reply = attempt(holder.acquire)
        after_lost_reply = lease()
        lost_terminal = attempt(holder.acquire)
        pending = lease()
        wait_until_expired()
        denied = attempt(holder.renew)
        expired = lease()
        return {
            'lostReply': lost_reply,
            'lostTerminal': lost_terminal,
            'initial': initial,
            'afterLostReply': after_lost_reply,
            'pending': pending,
            'expired': expired,
            'renew': denied,
            'relay': relay(1),
            'reservations': reservations,
        }


try:
    print(json.dumps(run()))
finally:
    pools.close()
"""

_ELAPSED_ACQUISITION_RACE = """
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

from mycelial.services import recovery_capture


def run():
    elapsed_holder = coordinator()
    original_holder = str(elapsed_holder.holder)
    reserve = JournalClient.reserve_intent
    lost_intents = []

    def lose_reply(client, request):
        lost_intents.append(reserve(client, request).transactionId)
        raise ServiceFault('journal_unavailable')

    initial = lease()
    with patch.object(JournalClient, 'reserve_intent', lose_reply):
        lost_reply = attempt(elapsed_holder.acquire)
        # Advance only the producer's monotonic guard clock. Custody request
        # deadlines and PostgreSQL lease time remain real.
        elapsed = SimpleNamespace(monotonic=lambda: time.monotonic() + 11)
        with patch.object(recovery_capture, 'time', elapsed):
            retry = attempt(elapsed_holder.acquire)
    result = {
        'lostReply': lost_reply,
        'retry': retry,
        'unmodifiedLease': initial == lease(),
        'lostIntents': lost_intents,
    }

    commit = JournalClient.commit_intent
    holders_before_ack = []

    def observe_holder_before_ack(client, intent, capsule):
        holders_before_ack.append(str(elapsed_holder.holder))
        return commit(client, intent, capsule)

    with patch.object(JournalClient, 'commit_intent', observe_holder_before_ack):
        result['nextPoll'] = attempt(elapsed_holder.poll)
    result['originalHolder'] = original_holder
    result['holdersBeforeAck'] = holders_before_ack
    result['resumedHolder'] = str(elapsed_holder.holder)
    if result['nextPoll'] is not None:
        return result
    with pools.ordinary.begin() as connection:
        result['resumedGeneration'] = elapsed_holder.fence(connection)
    result['resumedLease'] = lease()
    result['resumedRelay'] = relay(1)
    wait_until_expired()

    both_reserved = Barrier(2)
    intents = []

    def reserve_before_race(client, request):
        receipt = reserve(client, request)
        intents.append(receipt.transactionId)
        both_reserved.wait(timeout=5)
        return receipt

    def acquire(holder):
        return {'holder': str(holder.holder), 'result': attempt(holder.acquire)}

    with patch.object(JournalClient, 'reserve_intent', reserve_before_race):
        with ThreadPoolExecutor(max_workers=2) as executor:
            attempts = list(executor.map(acquire, (coordinator(), coordinator())))
    return dict(result, attempts=attempts, intents=intents, lease=lease(), relay=relay(2))


try:
    print(json.dumps(run()))
finally:
    pools.close()
"""


_DELIVERY_PRINCIPAL = UUID("00000000-0000-4000-8000-000000000301")


@contextmanager
def _fencing_source(
    suffix: str, *, delivery_scope: bool = False
) -> Iterator[tuple[RecoveryJournalFixture, RestoreDrillDatabase, str, str, str]]:
    with ExitStack() as cleanup:
        journal = RecoveryJournalFixture.start()
        cleanup.callback(journal.close)
        if delivery_scope:
            registry = journal.read_registry()
            registry["registryRevision"] += 1
            for registration in registry["authorities"][0]["sources"]:
                # Ticket 48: the received event and coordinator work are also
                # captured as ``delivery`` records with ``accounting`` queue facts.
                registration["scopes"] = ["accounting", "deletion", "delivery", "fencing"]
            journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        cleanup.callback(source.close)
        settings, migrator = source.provision(
            suffix, agent=UUID(journal.authority_id).int, network=uuid4().int
        )
        if delivery_scope:
            operator = create_pool(migrator, 1, control=False)
            try:
                with operator.begin() as connection:
                    # Ticket 48: delivery records carry the publisher as a UUIDv4,
                    # so the provisioned owner gets a v4 identity (as in the
                    # delivery cases) before it publishes the event.
                    connection.execute(
                        text(
                            "UPDATE control.principals SET principal_id=:new,"
                            "scopes=array_append(scopes,'owner:event:publish') "
                            "WHERE principal_id=:id"
                        ),
                        {"id": UUID(int=301), "new": _DELIVERY_PRINCIPAL},
                    )
                register_event_source(
                    operator, _DELIVERY_PRINCIPAL, "source", "changed", "1", {"enum": [1, 2]}
                )
            finally:
                operator.dispose()
        volume = cleanup.enter_context(source_profile(journal, settings))
        yield journal, source, volume, settings.instance_id, settings.network_id


def test_pending_coordinator_publication_blocks_eligible_delivery_and_renewal() -> None:
    """Pending proof blocks live lease use and delivery before any dependent SQL or RPC."""
    with _fencing_source("fence_delivery_trace", delivery_scope=True) as fixture:
        journal, _, volume, agent, network = fixture
        queued, fresh = message(agent, network), message(agent, network)
        result = run_captured_source_sdk(
            journal,
            volume,
            _COORDINATOR_SOURCE + _PENDING_DELIVERY,
            content=json.dumps({"event": json.loads(event()), "queued": queued, "fresh": fresh}),
            timeout=45,
        )
        assert result.get("missingProof") == {
            "enqueue": "journal_capture_pending",
            "outboxRows": 0,
        }, result
        assert result.get("expired") == "coordinator_fenced", result
        assert result["failed"] == "journal_unavailable"
        assert result["source"][0] == 2 and result["source"][3] is True
        transaction, published = result["pending"]
        assert published is False
        assert result["blocked"] == {
            "process": "journal_capture_pending",
            "dispatch": "journal_capture_pending",
            "renew": "journal_capture_pending",
            "enqueue": "journal_capture_pending",
            "otherHolder": "journal_unavailable",
        }, result
        assert result["untouched"] is True
        assert result["resumed"] is True, result
        assert result["afterRetry"] == {"lease": result["source"], "relay": [transaction, True]}
        assert result["publishedOperations"] == {
            "renew": None,
            "renewedLater": True,
            "sameLease": True,
            "process": True,
            "dispatch": True,
            "enqueue": None,
        }
        assert result["handled"] == [1]
        assert result["sent"] == [queued["messageId"]]
        assert result["inbox"] == [["processed", 2]]
        assert result["outbox"] == [["pending", 0, 0], ["recorded", 2, 1]]
        assert result["reacquired"] is True and result["replacementGeneration"] == 3
        assert result["staleDispatch"] == "coordinator_fenced"
        assert result["staleClaim"] == ["uncertain", 2, 1]
        retained = journal.sdk("transaction", role="reader", transactionId=transaction)
        assert retained["state"] == "committed"
        assert (
            retained["intentReceipt"]["bindingSha256"]
            == (retained["terminalReceipt"]["bindingSha256"])
        )
        for intent in (queued, fresh):
            assert intent["payload"]["requestId"] not in json.dumps(retained)


def test_coordinator_reuses_intent_after_reservation_reply_loss() -> None:
    """Exact retry keeps independent intent identity and expiry preserves uncertainty."""
    with _fencing_source("fence_reservation_retry") as fixture:
        journal, source, volume, _, _ = fixture
        result = run_captured_source_sdk(
            journal, volume, _COORDINATOR_SOURCE + _RESERVATION_RETRY, timeout=45
        )
        assert result["lostReply"] == result["lostTerminal"] == "journal_unavailable", result
        assert result["initial"] == result["afterLostReply"]
        assert result["pending"][0] == 1 and result["pending"][3] is True
        assert result["expired"] == [*result["pending"][:3], False]
        assert result["renew"] == "journal_capture_pending"
        first, repeated = result["reservations"]
        assert first == repeated, "same owning attempt reserved a second independent intent"
        transaction = first["transactionId"]
        assert result["relay"] == [transaction, False]
        pending = journal.sdk("transaction", role="reader", transactionId=transaction)
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        assert pending["intentReceipt"] == first
        source.destroy_database_volume()
        assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
        checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert checkpoint["unresolvedCount"] == 1 and checkpoint["coverageScopes"] == []


def test_elapsed_coordinator_retry_and_concurrent_winner_preserve_unresolved_intents() -> None:
    """Expired replay and a conflicting holder cannot claim work or erase custody evidence."""
    with _fencing_source("fence_concurrent_race") as fixture:
        journal, _, volume, _, _ = fixture
        result = run_captured_source_sdk(
            journal, volume, _COORDINATOR_SOURCE + _ELAPSED_ACQUISITION_RACE, timeout=45
        )
        assert result["lostReply"] == "journal_unavailable"
        assert result["retry"] == "coordinator_fenced", result
        assert result["unmodifiedLease"] is True
        (elapsed,) = result["lostIntents"]
        assert result["nextPoll"] is None, result
        assert result["holdersBeforeAck"] == [result["originalHolder"]]
        assert result["resumedHolder"] != result["originalHolder"]
        assert result["resumedGeneration"] == 1
        assert result["resumedLease"][:2] == [1, result["resumedHolder"]]
        resumed, resumed_terminal = result["resumedRelay"]
        assert resumed_terminal is True and resumed != elapsed
        assert journal.sdk("transaction", role="reader", transactionId=resumed)["state"] == (
            "committed"
        )
        winner = [entry["holder"] for entry in result["attempts"] if entry["result"] is True]
        assert len(winner) == 1
        (denial,) = [entry["result"] for entry in result["attempts"] if entry["result"] is not True]
        assert denial is False or denial == "journal_capture_pending"
        assert result["lease"][:2] == [2, winner[0]]
        committed, terminal_present = result["relay"]
        assert terminal_present is True
        intents = set(result["intents"])
        assert len(intents) == 2 and committed in intents and elapsed not in intents
        (loser,) = intents - {committed}
        assert journal.sdk("transaction", role="reader", transactionId=committed)["state"] == (
            "committed"
        )
        for transaction in (elapsed, loser):
            pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert checkpoint["unresolvedCount"] == 2 and checkpoint["coverageScopes"] == []


def test_coordinator_acquire_requires_independent_intent_and_terminal_custody() -> None:
    """Unavailable custody denies source mutation; acknowledged custody permits one fence."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        settings, migrator = fixture.provision(
            "capture_acquire",
            agent=UUID(journal.authority_id).int,
            network=UUID("00000000-0000-4000-8000-000000000001").int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            before = dict(
                connection.execute(
                    text(
                        "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                        "FROM control.coordinator WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
        with source_profile(journal, settings) as volume:
            denied = acquire_as_producer(journal, volume)
            assert denied == {"error": "journal_unavailable", "generation": 0}
            with operator.begin() as connection:
                unchanged = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert unchanged == before
            journal.start_custodian()
            accepted = acquire_as_producer(journal, volume)
            assert accepted["acquired"] is True and accepted["fenced"] is True
            with operator.begin() as connection:
                after = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                transaction = str(
                    connection.execute(
                        text("SELECT transaction_id FROM control.recovery_journal_outbox")
                    ).scalar_one()
                )
            assert after["generation"] == before["generation"] + 1 == accepted["generation"]
            assert str(after["holder"]) == accepted["holder"]
            captured = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert captured["state"] == "committed"
            intent, terminal = captured["intentReceipt"], captured["terminalReceipt"]
            expected_binding = hashlib.sha256(
                rfc8785.dumps(
                    {
                        "kind": "coordinator_fenced",
                        "beforeGeneration": before["generation"],
                        "afterGeneration": after["generation"],
                        "holderId": accepted["holder"],
                    }
                )
            ).hexdigest()
            assert intent["bindingSha256"] == terminal["bindingSha256"] == expected_binding
            assert intent["phase"] == "intent" and terminal["phase"] == "commit"
            assert intent["sequence"] < terminal["sequence"]
            assert terminal["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 0
            assert checkpoint["coverageScopes"] == []
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


@pytest.mark.parametrize(
    "corrupt_terminal,legacy_history",
    [
        (False, False),
        (True, False),
        pytest.param(
            True,
            True,
            marks=pytest.mark.skipif(
                not os.environ.get("MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"),
                reason="requires genuine pre-fix b9ac054 image for upgrade history",
            ),
        ),
    ],
)
def test_committed_source_replays_exact_terminal_after_custody_failure(
    corrupt_terminal: bool,
    legacy_history: bool,
) -> None:
    """A genuine stopped custodian denies acknowledgement after source SQL commits."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    gate = None
    gate_key = 73203101
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        settings, migrator = fixture.provision(
            "capture_terminal",
            agent=UUID(journal.authority_id).int,
            network=UUID("00000000-0000-4000-8000-000000000001").int,
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.capture_fault_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock(73203101);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER capture_terminal_fault AFTER INSERT
                    ON control.recovery_journal_outbox FOR EACH ROW
                    EXECUTE FUNCTION control.capture_fault_gate();
            """)
            )
        gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
        gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
        journal.start_custodian()
        with source_profile(journal, settings) as volume:
            with ThreadPoolExecutor(max_workers=1) as executor:
                attempt = executor.submit(acquire_as_producer, journal, volume, gated=True)
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a "
                                    "ON a.pid=l.pid WHERE l.locktype='advisory' "
                                    "AND l.objid=:key AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        if attempt.done():
                            pytest.fail("source exited before the observed SQL fault gate")
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach the SQL fault gate"
                    pending = journal.sdk(
                        "checkpoint", role="reader", challenge=secrets.token_hex(32)
                    )
                    assert pending["unresolvedCount"] == 1
                    assert pending["coverageScopes"] == []
                    journal.stop_custodian()
                finally:
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                failed = attempt.result(timeout=20)
            assert failed == {"error": "journal_unavailable", "generation": 0}
            with operator.begin() as connection:
                source = dict(
                    connection.execute(
                        text(
                            "SELECT holder::text,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                relay = dict(
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_journal_outbox"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert source["generation"] == 1
            assert relay["terminal_receipt"] is None
            transaction = str(relay["transaction_id"])
            assert relay["capsule"]["beforeGeneration"] == 0
            assert relay["capsule"]["afterGeneration"] == 1
            assert relay["capsule"]["holderId"] == source["holder"]
            journal.start_custodian()
            recovered_pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert recovered_pending["state"] == "pending"
            assert recovered_pending["intentReceipt"] == relay["intent_receipt"]
            if corrupt_terminal:
                # Observe actual lease expiry; never rewrite its clock or infer
                # that the older independently pending transition was aborted.
                def wait_for_actual_expiry() -> None:
                    deadline = time.monotonic() + 15
                    while True:
                        with operator.begin() as connection:
                            elapsed = connection.execute(
                                text(
                                    "SELECT expires_at<=clock_timestamp() "
                                    "FROM control.coordinator WHERE singleton"
                                )
                            ).scalar_one()
                        if elapsed:
                            break
                        assert time.monotonic() < deadline, "source lease did not actually expire"
                        time.sleep(0.02)

                wait_for_actual_expiry()
                if legacy_history:
                    # Create the pre-fix history through the actual installed
                    # old runtime, never synthetic receipts or SQL after-images.
                    previous = acquire_as_producer(
                        journal,
                        volume,
                        corrupt_terminal_receipt=True,
                        image=os.environ["MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"],
                    )
                    assert previous["acquired"] is True and previous["generation"] == 2
                    assert previous["fenced"] is True
                    wait_for_actual_expiry()
                rejected = acquire_as_producer(
                    journal, volume, corrupt_terminal_receipt=not legacy_history
                )
                assert rejected == {"error": "journal_identity_mismatch", "generation": 0}, (
                    "unsigned local progress was accepted by the coordinator barrier",
                    rejected,
                )
                assert (
                    journal.sdk("transaction", role="reader", transactionId=transaction)
                    == recovered_pending
                )
                if legacy_history:
                    # The authentic old holder/generation is supplied, but no
                    # process-local lease validity is invented in this reader.
                    fenced = acquire_as_producer(
                        journal, volume, fence=(previous["holder"], previous["generation"])
                    )
                    assert fenced == {"error": "journal_identity_mismatch", "generation": 2}
                with operator.begin() as connection:
                    assert connection.execute(
                        text("SELECT generation FROM control.coordinator WHERE singleton")
                    ).scalar_one() == (2 if legacy_history else 1)
                return
            retried = acquire_as_producer(journal, volume)
            assert "error" not in retried
            # Acquire may legitimately create a *new*, independently bound fence
            # if the old ten-second lease expired during the real fault/restart.
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed"
            assert committed["intentReceipt"] == relay["intent_receipt"]
            assert (
                committed["terminalReceipt"]["bindingSha256"]
                == relay["intent_receipt"]["bindingSha256"]
            )
            with operator.begin() as connection:
                unchanged = dict(
                    connection.execute(
                        text(
                            "SELECT holder::text,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                rows = (
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_journal_outbox"
                        )
                    )
                    .mappings()
                    .all()
                )
            original = next(row for row in rows if row["transaction_id"] == relay["transaction_id"])
            assert original["intent_receipt"] == relay["intent_receipt"]
            assert original["capsule"] == relay["capsule"]
            assert original["terminal_receipt"] == committed["terminalReceipt"]
            if retried["acquired"]:
                assert retried["fenced"] is True and retried["generation"] == 2
                assert unchanged["generation"] == 2
                assert unchanged["holder"] == retried["holder"]
                assert len(rows) == 2
                fresh = next(
                    row for row in rows if row["transaction_id"] != relay["transaction_id"]
                )
                expected = {
                    "kind": "coordinator_fenced",
                    "beforeGeneration": 1,
                    "afterGeneration": 2,
                    "holderId": retried["holder"],
                }
                fresh_binding = hashlib.sha256(rfc8785.dumps(expected)).hexdigest()
                independent = journal.sdk(
                    "transaction", role="reader", transactionId=str(fresh["transaction_id"])
                )
                assert independent["state"] == "committed"
                assert independent["intentReceipt"] == fresh["intent_receipt"]
                assert independent["terminalReceipt"] == fresh["terminal_receipt"]
                assert fresh["capsule"] == {
                    **expected,
                    "intentHash": fresh["intent_receipt"]["recordHash"],
                }
                assert fresh["intent_receipt"]["bindingSha256"] == fresh_binding
                assert fresh_binding != relay["intent_receipt"]["bindingSha256"]
                assert fresh["terminal_receipt"]["bindingSha256"] == fresh_binding
            else:
                assert retried["generation"] == 0 and retried["fenced"] is False
                assert unchanged == source and len(rows) == 1
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 0 and checkpoint["coverageScopes"] == []
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


def test_first_fence_intent_prevents_profile_omission_before_sql() -> None:
    """A source restart cannot acquire uncaptured authority after its first reserved intent."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        settings, migrator = fixture.provision(
            "first_fence_omission",
            agent=UUID(journal.authority_id).int,
            network=UUID("00000000-0000-4000-8000-000000000001").int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            before = dict(
                connection.execute(
                    text(
                        "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                        "FROM control.coordinator WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
        assert before["generation"] == 0
        journal.start_custodian()
        with source_profile(journal, settings) as volume:
            interrupted = acquire_as_producer(journal, volume, interrupt_after_intent=True)
            assert interrupted == {"interruptedAfterIntent": True}
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            intents = [
                entry
                for entry in records
                if entry["record"]["phase"] == "intent"
                and entry["record"]["scopes"] == ["fencing"]
                and entry["record"]["producerServiceId"] == journal.producer_service_id
            ]
            assert len(intents) == 1
            intent = intents[0]
            pending = journal.sdk(
                "transaction", role="reader", transactionId=intent["record"]["transactionId"]
            )
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
            assert pending["intentReceipt"]["recordHash"] == intent["recordHash"]
            with operator.begin() as connection:
                unchanged = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_journal_outbox")
                    ).scalar_one()
                    == 0
                )
            assert unchanged == before
            # A genuinely new runtime process uses the same database credential
            # but explicitly omits its protected journal profile. The old intent
            # must survive, and no legacy generation may be acquired or renewed.
            omitted = acquire_as_producer(journal, volume, omit_profile=True)
            assert omitted == {"error": "journal_profile_required", "generation": 0}
            with operator.begin() as connection:
                after = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_journal_outbox")
                    ).scalar_one()
                    == 0
                )
            assert after == before
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
            assert (
                journal.sdk(
                    "transaction", role="reader", transactionId=intent["record"]["transactionId"]
                )
                == pending
            )
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 1
            assert checkpoint["completeThrough"] < pending["intentReceipt"]["sequence"]
            assert checkpoint["coverageScopes"] == []
            # A later profiled process has a different holder and may reserve a
            # separate fence. This orphan remains uncertain, never a fake abort.
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


def test_fencing_rejects_settings_that_relabel_another_actual_database() -> None:
    """Matching journal/settings authority cannot relabel a different live source DB."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        actual_agent = uuid4()
        assert str(actual_agent) != journal.authority_id
        settings, migrator = fixture.provision(
            "fence_source_binding",
            owner=uuid4().int,
            agent=actual_agent.int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            actual = connection.execute(
                text(
                    "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                    "FROM control.instance WHERE singleton"
                )
            ).one()
            before = dict(
                connection.execute(
                    text(
                        "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                        "FROM control.coordinator WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
            quota = connection.execute(
                text(
                    "SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton"
                )
            ).one()
        assert actual == ("agent", str(actual_agent), settings.owner_id, settings.network_id)
        assert before["generation"] == 0
        # Only the configured instance ID is forged. The real B database,
        # credential, owner and network stay intact, while this profile names A.
        forged = settings.model_copy(update={"instance_id": journal.authority_id})
        assert forged.database == settings.database
        assert forged.owner_id == settings.owner_id and forged.network_id == settings.network_id
        journal.start_custodian()
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        with source_profile(journal, forged) as volume:
            denied = acquire_as_producer(journal, volume)
        assert denied == {"error": "journal_identity_mismatch", "generation": 0}
        with operator.begin() as connection:
            unchanged_actual = connection.execute(
                text(
                    "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                    "FROM control.instance WHERE singleton"
                )
            ).one()
            after = dict(
                connection.execute(
                    text(
                        "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                        "FROM control.coordinator WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
            after_quota = connection.execute(
                text(
                    "SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton"
                )
            ).one()
            enrolled, relayed = connection.execute(
                text(
                    "SELECT (SELECT count(*) FROM control.recovery_capture_enrollment),"
                    "(SELECT count(*) FROM control.recovery_journal_outbox)"
                )
            ).one()
        assert unchanged_actual == actual
        assert after == before and after_quota == quota
        assert enrolled == relayed == 0
        assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()
