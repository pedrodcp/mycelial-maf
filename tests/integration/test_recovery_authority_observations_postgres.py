"""Exercise authority capture through the installed agent and independent reader."""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from sqlalchemy import text

from tests.integration.test_goals_postgres import prepare_allocation_case, request_binding
from tests.integration.test_live_authority import Environment, environment, membership_event
from tests.integration.test_restore_epoch_postgres import _closed, _exporter, _planned_stop
from tools.network_fixture import NETWORK_SERVICE_ID
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed agent, PostgreSQL, network and independent custody",
    ),
]

_SOURCE = """
import json,os,ssl,sys
from pathlib import Path
from uuid import UUID
from joserfc.jwk import ECKey,RSAKey
from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.network_client import NetworkClient
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceFault,ServiceSettings
from mycelial.services.store import ControlStore

request=json.loads(sys.stdin.read(65537))
settings=ServiceSettings.model_validate_json(Path('/source/settings.json').read_bytes())
settings=settings.model_copy(update={'recovery_authority_journal_profile':'/producer/profile.json'})
profile=json.loads(Path('/network/profile.json').read_text())
tls=ssl.create_default_context(cafile='/network/ca.crt')
session=ServiceTokenClient(profile['clientId'],profile['tokenEndpoint'],
    RSAKey.import_key(json.loads(Path('/network/assertion.jwk').read_text())),
    ECKey.import_key(json.loads(Path('/network/proof.jwk').read_text())),tls=tls)
network=NetworkClient(profile['networkOrigin'],UUID(settings.network_id),session,tls=tls)
pools=DatabasePools(settings.database,settings.kind)
state=AuthorityStore(ControlStore(pools,settings))
gate=LiveAuthority(state,network,issuer=profile['issuer'],principal=UUID(profile['principalId']))
agent=UUID(settings.instance_id)

def dependent_operations():
    import hashlib
    from datetime import UTC,datetime
    from uuid import uuid4
    import rfc8785
    from sqlalchemy import text
    from mycelial.services.allocations import AllocationStore
    from mycelial.services.coordinator import DeliveryCoordinator,OutgoingDelivery
    from mycelial.services.delivery import DeliveryStore
    from mycelial.services.goals import GoalStore

    allocations=AllocationStore(GoalStore(state.store),gate)
    coordinator=DeliveryCoordinator(DeliveryStore(state.store),authority=gate,compatibility_only=True)
    caller=AuthenticatedIdentity(UUID(request['principal']),agent,'fixture','authenticated')
    if request['operation'] == 'prepare-dependents':
        allocation=allocations.allocate(caller,rfc8785.dumps({'binding':request['binding']}))
        outgoing=OutgoingDelivery(UUID(request['intent']),UUID(request['owner']),request['message'])
        with pools.ordinary.begin() as connection:
            connection.execute(text('SELECT singleton FROM control.storage_usage FOR UPDATE'))
            coordinator.enqueue(connection,outgoing)
        return {'allocationId':allocation['allocationId'],'state':allocation['state']}

    if not coordinator.acquire():
        raise RuntimeError('dependent_fixture_coordinator_unavailable')
    claim=rfc8785.dumps({'allocationId':request['allocationId'],'binding':request['binding']})
    try:
        claim_result=allocations.claim(caller,claim)['state']
    except ServiceFault as error:
        claim_result=error.code

    sent=[]
    def transport(message):
        sent.append(message)
        message_id=message['messageId']
        return {
            'receiptId':str(uuid4()),'commandId':message_id,
            'bodySha256':hashlib.sha256(rfc8785.dumps(message)).hexdigest(),
            'recordedAt':datetime.now(UTC).isoformat().replace('+00:00','Z'),'state':'recorded',
            'statusPath':f"/v1/agents/{message['recipientAgentId']}/receipts/{message_id}",
        }
    try:
        dispatch_result=coordinator.dispatch_one(transport)
    except ServiceFault as error:
        dispatch_result=error.code
    return {'claim':claim_result,'dispatch':dispatch_result,'sent':sent}

try:
    if request['operation'] in {'prepare-dependents','attempt-dependents'}:
        result=dependent_operations()
    elif request['operation'] == 'event':
        if request.get('interrupt'):
            original=gate.verify(agent,agent)
            reserve=JournalClient.reserve_intent
            def check_denial_before_reservation(client,intent):
                with pools.control.begin() as connection:
                    try:
                        gate.assert_current(connection,original)
                    except ServiceFault as error:
                        if error.code != 'membership_not_approved':
                            raise
                    else:
                        raise RuntimeError('hold_missing_before_custody')
                return reserve(client,intent)
            JournalClient.reserve_intent=check_denial_before_reservation
            def interrupt(client,intent,capsule):
                if capsule.kind != 'membership_observed':
                    raise RuntimeError('unexpected_fixture_capsule')
                print(json.dumps({'interrupted':True}),flush=True)
                os._exit(8)
            JournalClient.commit_intent=interrupt
        if request.get('weaker_outage'):
            reserve=JournalClient.reserve_intent
            def commit_weaker_denial(client,intent):
                receipt=reserve(client,intent)
                JournalClient.reserve_intent=reserve
                gate.unavailable([agent])
                try:
                    gate.verify(agent,agent)
                except ServiceFault as error:
                    if error.code != 'journal_capture_pending':
                        raise
                else:
                    raise RuntimeError('outage_released_conflict_hold')
                return receipt
            JournalClient.reserve_intent=commit_weaker_denial
        identity=AuthenticatedIdentity(UUID(request['publisher']),agent,'fixture','authenticated')
        result=state.receive_event(identity,request['event'].encode())
    elif request['operation'] == 'cycle':
        previous=gate.verify(agent,agent)
        gate.unavailable([agent])
        current=gate.verify(agent,agent)
        with pools.control.begin() as connection:
            gate.assert_current(connection,current)
        with pools.control.begin() as connection:
            try:
                gate.assert_current(connection,previous)
            except ServiceFault as error:
                result={'oldPermitError':error.code}
            else:
                result={'oldPermitError':None}
    elif request['operation'] == 'verify':
        gate.verify(agent,agent)
        result={'verified':True}
    elif request['operation'] == 'denial-cas':
        reserve=JournalClient.reserve_intent
        identity=AuthenticatedIdentity(UUID(request['publisher']),agent,'fixture','authenticated')
        def advance_after_reservation(client,intent):
            receipt=reserve(client,intent)
            JournalClient.reserve_intent=reserve
            state.receive_event(identity,request['event'].encode())
            return receipt
        JournalClient.reserve_intent=advance_after_reservation
        gate.unavailable([agent])
        result={'blocked':True}
    elif request['operation'] == 'older-status':
        live_status=network.status
        def add_denial(*args,**kwargs):
            response=live_status(*args,**kwargs)
            gate.unavailable([agent])
            return response
        network.status=add_denial
        gate.verify(agent,agent)
        result={'verified':True}
    elif request['operation'] == 'outage':
        gate.unavailable([agent])
        result={'unavailable':True}
    elif request['operation'] == 'interrupt-outage':
        reserve=JournalClient.reserve_intent
        def interrupt_before_sql(client,intent):
            receipt=reserve(client,intent)
            print(json.dumps({'transactionId':receipt.transactionId}),flush=True)
            os._exit(8)
        JournalClient.reserve_intent=interrupt_before_sql
        gate.unavailable([UUID(request['subject'])])
        raise RuntimeError('expected_outage_reservation')
    elif request['operation'] == 'maintain':
        state.capture.publish_pending()
        result={'pending':'journal_capture_pending' in state.faults()}
    else:
        raise RuntimeError('unknown_fixture_operation')
    print(json.dumps(result))
except ServiceFault as error:
    facts=state.facts()
    print(json.dumps({'error':error.code,
                      'blocked':any(row['agent_id']==agent and row['blocked'] for row in facts)}))
    raise SystemExit(7)
finally:
    pools.close()
    network.close()
    session.close()
"""


def _call(
    journal: RecoveryJournalFixture,
    source: str,
    network: str,
    operation: str,
    **fields: Any,
) -> dict[str, Any]:
    result = journal._run(
        "run",
        "--rm",
        "--interactive",
        "--pull",
        "never",
        "--network",
        "host",
        "--read-only",
        "--user",
        f"{PRODUCER_UID}:{PRODUCER_UID}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--memory",
        "256m",
        "--pids-limit",
        "64",
        "--volume",
        f"{source}:/source:ro",
        "--volume",
        f"{network}:/network:ro",
        "--volume",
        f"{journal.volumes[2]}:/socket:ro",
        "--volume",
        f"{journal.volumes[3]}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
        content=json.dumps({"operation": operation, **fields}),
        check=False,
    )
    assert result.returncode in {0, 7, 8}, "installed authority fixture failed"
    assert len(result.stdout.encode()) <= 65536
    response: dict[str, Any] = json.loads(result.stdout)
    return response


def _dependent_state(
    environment: Environment, allocation_id: str, intent_id: str
) -> tuple[str, int, str, int]:
    with environment.operator.begin() as connection:
        allocation = connection.execute(
            text(
                "SELECT record->>'state' AS state,(record->>'revision')::int AS revision "
                "FROM control.request_allocations WHERE allocation_id=:id"
            ),
            {"id": UUID(allocation_id)},
        ).one()
        outgoing = connection.execute(
            text("SELECT state,attempt_generation FROM control.outbox WHERE intent_id=:id"),
            {"id": UUID(intent_id)},
        ).one()
    return allocation.state, allocation.revision, outgoing.state, outgoing.attempt_generation


def _recover_after_a_planned_stop(
    e: Environment,
    journal: RecoveryJournalFixture,
    source: str,
    network: str,
    directory: Path,
) -> None:
    """Block the member while custody is away, then permit it again in the next epoch."""
    pending = {"error": "journal_capture_pending", "blocked": True}
    journal.stop_custodian()
    assert _call(journal, source, network, "outage") == pending
    journal.start_custodian()
    # A new live approval cannot start from a denial that custody does not know.
    assert _call(journal, source, network, "verify") == pending
    operator, exporter = _exporter(e.fixture, e.agent_settings)
    e.pools.close()
    e.operator.dispose()
    _planned_stop(journal, operator, exporter, directory)
    assert _closed(journal) == 1
    with e.operator.begin() as connection:
        # The stop itself permits nothing.
        assert connection.execute(
            text(
                "SELECT blocked AND NOT recovery_gap AND NOT recovery_hold "
                "FROM control.membership_observations WHERE agent_id=:agent"
            ),
            {"agent": UUID(e.agent_settings.instance_id)},
        ).scalar_one()
    assert _call(journal, source, network, "verify") == {"verified": True}


@pytest.mark.parametrize("environment", ["recovery-authority"], indirect=True, scope="module")
def test_membership_capture_fences_event_acknowledgement_and_same_revision_permits(
    environment: Environment, tmp_path: Path
) -> None:
    e = environment
    _, _, owner, requester, provider, goal = prepare_allocation_case(e, acceptance_seconds=60)
    # Keep the installed subprocess as the only coordinator during the send probe.
    e.fixture.docker("stop", "--time", "1", e.service_container)
    # Represent a previously approved peer for the local outage restart probe.
    interrupted_peer = uuid4()
    with e.operator.begin() as connection:
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        e.authority.observe(connection, interrupted_peer, 1, "approved", live=True)
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = sorted(set(registration["scopes"]) | {"revocation"})
            if registration["role"] == "producer":
                registration["revocationFamilies"] = ["membership_observations"]
        journal.replace_registry(registry)
        journal.start_custodian()
        with (
            source_profile(journal, e.agent_settings) as source,
            source_network_profile(
                journal,
                e.gate.session,
                network_origin=e.gate.network.origin,
                issuer=e.gate.issuer,
                principal=e.gate.principal,
                ca_file=Path(e.agent_settings.database.ca_file),
            ) as network,
        ):
            assert _call(journal, source, network, "verify") == {"verified": True}
            binding = request_binding(e, goal)
            binding["acceptBy"] = (
                (datetime.now(UTC) + timedelta(seconds=45)).isoformat().replace("+00:00", "Z")
            )
            intent_id = str(uuid4())
            message = {
                "protocolVersion": "1",
                "kind": "work.withdraw",
                "messageId": str(uuid4()),
                "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "networkId": e.agent_settings.network_id,
                "senderAgentId": e.fixture.agent_id,
                "recipientAgentId": e.fixture.second_agent_id,
                "payload": {"requestId": binding["requestId"]},
            }
            issued = _call(
                journal,
                source,
                network,
                "prepare-dependents",
                principal=str(requester.principal_id),
                owner=str(owner.principal_id),
                binding=binding,
                intent=intent_id,
                message=message,
            )
            assert issued.get("state") == "issued", issued
            allocation_id = issued["allocationId"]

            def attempt_dependents() -> dict[str, Any]:
                # Each subprocess acquires a new fixture lease. The queue state stays durable.
                with e.operator.begin() as connection:
                    connection.execute(
                        text("UPDATE control.coordinator SET expires_at='-infinity'")
                    )
                return _call(
                    journal,
                    source,
                    network,
                    "attempt-dependents",
                    principal=str(provider.principal_id),
                    allocationId=allocation_id,
                    binding=binding,
                )

            event_id = "private-event-identifier-" + uuid4().hex
            event = {
                "publisher": NETWORK_SERVICE_ID,
                "event": membership_event(e, "approved", 2, event_id=event_id).decode(),
            }
            original_event_time = json.loads(event["event"])["payload"]["changedAt"]
            assert _call(journal, source, network, "event", interrupt=True, **event) == {
                "interrupted": True
            }
            assert _call(journal, source, network, "verify") == {
                "error": "journal_capture_pending",
                "blocked": True,
            }
            assert attempt_dependents() == {
                "claim": "journal_capture_pending",
                "dispatch": "journal_capture_pending",
                "sent": [],
            }
            assert _dependent_state(e, allocation_id, intent_id) == ("issued", 1, "pending", 0)
            equivalent = {
                "publisher": NETWORK_SERVICE_ID,
                "event": membership_event(e, "approved", 2).decode(),
            }
            assert _call(journal, source, network, "event", **equivalent) == {
                "error": "journal_capture_pending",
                "blocked": True,
            }
            receipt = _call(journal, source, network, "event", **event)
            assert receipt["processingState"] == "processed"
            assert receipt["eventRef"]["eventId"] == event_id
            assert _call(journal, source, network, "event", **event) == receipt
            assert _call(journal, source, network, "event", **equivalent)["processingState"] == (
                "processed"
            )
            assert _call(journal, source, network, "verify") == {"verified": True}
            assert attempt_dependents() == {"claim": "claimed", "dispatch": True, "sent": [message]}
            assert _dependent_state(e, allocation_id, intent_id) == ("claimed", 2, "recorded", 1)
            concurrent = {
                "publisher": NETWORK_SERVICE_ID,
                "event": membership_event(e, "approved", 2).decode(),
            }
            assert _call(journal, source, network, "denial-cas", **concurrent) == {
                "error": "journal_capture_pending",
                "blocked": True,
            }
            assert _call(journal, source, network, "verify") == {"verified": True}
            assert _call(journal, source, network, "cycle") == {
                "oldPermitError": "membership_not_approved",
            }
            assert _call(journal, source, network, "older-status") == {
                "error": "stale_membership_authority",
                "blocked": True,
            }
            assert _call(journal, source, network, "verify") == {"verified": True}
            _recover_after_a_planned_stop(e, journal, source, network, tmp_path / "baseline")
            event["event"] = membership_event(e, "suspended", 2).decode()
            conflict = {"error": "membership_revision_conflict", "blocked": True}
            assert _call(journal, source, network, "event", weaker_outage=True, **event) == conflict
            assert _call(journal, source, network, "event", **event) == conflict
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            changes = [
                entry["record"]["data"]
                for entry in records
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"]["kind"] == "membership_observed"
                and entry["record"]["data"]["agentId"] == e.fixture.agent_id
            ]
            assert [change["observationKind"] for change in changes] == [
                "live",
                "event",
                "live",
                "event",
                "live",
                "unavailable",
                "live",
                "unavailable",
                "live",
                # The outage of custody has no record; this approval ends it after the stop.
                "live",
                "unavailable",
                "event_conflict",
            ]
            assert event_id not in json.dumps(records)
            assert changes[1]["observedAt"] == original_event_time
            assert all(
                change["queryId"] and change["observedAt"]
                for change in changes
                if change["observationKind"] == "live"
            )
            journal.stop_custodian()
            event["event"] = membership_event(e, "suspended", 3).decode()
            assert _call(journal, source, network, "event", **event) == {
                "error": "journal_capture_pending",
                "blocked": True,
            }
            journal.start_custodian()
            assert _call(journal, source, network, "event", **event) == {
                "error": "journal_capture_pending",
                "blocked": True,
            }
            assert _call(journal, source, network, "verify")["blocked"] is True
            interrupted = _call(
                journal, source, network, "interrupt-outage", subject=str(interrupted_peer)
            )
            transaction = interrupted["transactionId"]
            pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert pending["state"] == "pending"
            with e.operator.begin() as connection:
                # Advance only the disposable fixture's deadline.
                connection.execute(
                    text(
                        "UPDATE control.membership_observations SET "
                        "recovery_hold_expires_at=clock_timestamp() WHERE agent_id=:peer"
                    ),
                    {"peer": interrupted_peer},
                )
            assert _call(journal, source, network, "maintain") == {"pending": True}
            with e.operator.begin() as connection:
                assert connection.execute(
                    text(
                        "SELECT blocked AND recovery_gap FROM control.membership_observations "
                        "WHERE agent_id=:peer"
                    ),
                    {"peer": interrupted_peer},
                ).scalar_one()
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
        before_loss = read_record_page(journal, after_sequence=0, limit=64)
        assert "records" in before_loss, before_loss
        e.pools.close()
        e.operator.dispose()
        with e.fixture.connect() as admin:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                    sql.Identifier(e.agent_settings.database.name)
                )
            )
        assert read_record_page(journal, after_sequence=0, limit=64) == before_loss
    finally:
        journal.close()
