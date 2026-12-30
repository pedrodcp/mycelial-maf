"""Drive the captured coordinator seam inside the installed source (ticket 48 WP2).

``DeliveryCoordinator.process_one``, ``enqueue`` and ``dispatch_one`` are the
documented compatibility seam: the production poll installs no handler or
transport (decision 15). Captured delivery changes need the producer custody
profile and socket, which only the registered source UID holds, so this
driver runs every source step in a disposable container as that UID (the
ticket 47 decision 51 shape). The host checks only committed rows and the
public journal pages.

Each call runs one fresh process (a restart), acquires the fenced lease and
performs one operation:

- ``adopt``: the bounded X1 adoption sweep (``adopt_due``).
- ``publish_due``: resume pending delivery relays.
- ``process``: P1 with a trusted SQL-only handler that stages the requested
  D1 intents and counts its own runs in ``retention_health.cleaned``.
- ``process_two_holders``: a second coordinator without the lease tries P1
  while the first holds it (C).
- ``dispatch``: D2/D3 with a fixed transport: ``deliver`` (a valid
  ``ApiReceipt``), ``lost_reply`` (the send happens, its reply is lost) or
  ``invalid`` (a reply whose ``statusPath`` does not match).
- ``dispatch_fenced``: a valid reply arrives after another holder took the
  lease, so the old holder's D3 is fenced.
- ``reclaim``: one bounded poll of the registered relay families (ticket 62).

``captureAccounting`` also enrolls ticket 44 accounting, as production does.
``interruptBeforeTerminal`` names one delivery operation; the process exits
(code 8) at that change's terminal publication, after its owning commit.

The driver prints exactly one bounded JSON line. It holds typed IDs, counts,
booleans and fixed fault codes only, never a message body, ``statusPath``,
credential or SQL parameter.
"""

from __future__ import annotations

import json
from typing import Any, Literal

from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

DeliveryOperation = Literal[
    "adopt",
    "publish_due",
    "process",
    "process_two_holders",
    "dispatch",
    "dispatch_fenced",
    "reclaim",
]
DELIVERY_OPERATIONS: frozenset[str] = frozenset(
    {
        "adopt",
        "publish_due",
        "process",
        "process_two_holders",
        "dispatch",
        "dispatch_fenced",
        "reclaim",
    }
)
TRANSPORTS: frozenset[str] = frozenset({"deliver", "lost_reply", "invalid"})
INTERRUPTIBLE: frozenset[str] = frozenset(
    {"delivery_adopted", "inbox_processed", "intent_enqueued", "send_claimed", "send_recorded"}
)
MAX_RESPONSE_BYTES = 65_536

_SOURCE = """
import hashlib,json,os,sys,time
from datetime import UTC,datetime
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from mycelial.services.coordinator import DeliveryCoordinator,OutgoingDelivery
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.recovery_journal import DeliveryChangeCapsule,JournalClient
from mycelial.services.settings import ServiceFault,ServiceSettings
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={'recovery_journal_profile':
    None if value.get('omitProfile') else '/producer/profile.json'})
if value.get('captureAccounting'):
    settings=settings.model_copy(update={'recovery_accounting_journal_profile':
        '/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
interrupt=value.get('interruptBeforeTerminal')
if interrupt:
    actual_commit=JournalClient.commit_intent
    def interrupted_commit(client,receipt,capsule):
        # Exit after the owning commit, before this exact change's terminal.
        if isinstance(capsule,DeliveryChangeCapsule) and capsule.plan.operation==interrupt:
            print(json.dumps({'interruptedBeforeTerminal':interrupt}),flush=True)
            os._exit(8)
        return actual_commit(client,receipt,capsule)
    JournalClient.commit_intent=interrupted_commit
sent=[]
def handler_runs():
    with pools.ordinary.begin() as connection:
        return int(connection.execute(text(
            'SELECT cleaned FROM control.retention_health WHERE singleton')).scalar_one())
def acquired(coordinator):
    deadline=time.monotonic()+15
    while not coordinator.acquire():
        if time.monotonic()>=deadline:
            raise ServiceFault('fixture_lease_busy')
        time.sleep(.1)
    return coordinator
def intents():
    return [OutgoingDelivery(UUID(item['intentId']),UUID(value['principalId']),item['message'])
            for item in value.get('intents',[])]
def handler(body,connection):
    # Trusted SQL-only handler: one counted local effect plus the planned intents.
    connection.execute(text('UPDATE control.retention_health SET cleaned=cleaned+1 '
                            'WHERE singleton'))
    return intents()
def reply(body):
    digest=hashlib.sha256(rfc8785.dumps(body)).hexdigest()
    path=f"/v1/agents/{body['recipientAgentId']}/receipts/{body['messageId']}"
    if value.get('transport')=='invalid':
        path='/v1/agents/elsewhere'
    return {'receiptId':str(uuid4()),'commandId':body['messageId'],'bodySha256':digest,
        'recordedAt':datetime.now(UTC).isoformat().replace('+00:00','Z'),'state':'recorded',
        'statusPath':path}
def transport(body):
    # The message is handed to the recipient here; only its identity is counted.
    sent.append(body['messageId'])
    if value.get('transport')=='lost_reply':
        raise OSError('reply_lost')
    return reply(body)
result={}
try:
    operation=value['operation']
    if operation=='adopt':
        result={'adopted':store.delivery_changes.adopt_due()}
    elif operation=='publish_due':
        store.delivery_changes.publish_due()
        result={'published':True}
    elif operation=='reclaim':
        store.relays.reclaim_due()
        result={'reclaimed':True}
    elif operation=='process':
        coordinator=acquired(DeliveryCoordinator(DeliveryStore(store),compatibility_only=True))
        planned=tuple(intents())
        result={'processed':coordinator.process_one(handler,outgoing=planned)}
    elif operation=='process_two_holders':
        first=acquired(DeliveryCoordinator(DeliveryStore(store),compatibility_only=True))
        second=DeliveryCoordinator(DeliveryStore(store),compatibility_only=True)
        result={'secondAcquired':second.acquire()}
        try:
            second.process_one(handler)
            result['secondProcessed']=True
        except ServiceFault as error:
            result['secondError']=error.code
        result['firstProcessed']=first.process_one(handler,outgoing=tuple(intents()))
    elif operation=='dispatch':
        coordinator=acquired(DeliveryCoordinator(DeliveryStore(store),compatibility_only=True))
        try:
            result={'dispatched':coordinator.dispatch_one(transport)}
        except OSError:
            result={'lostReply':True}
    elif operation=='dispatch_fenced':
        old=acquired(DeliveryCoordinator(DeliveryStore(store),compatibility_only=True))
        newer=DeliveryCoordinator(DeliveryStore(store),compatibility_only=True)
        def overtaken(body):
            # The old lease ends and another holder acquires before the reply.
            sent.append(body['messageId'])
            with pools.ordinary.begin() as connection:
                connection.execute(text(
                    "UPDATE control.coordinator SET expires_at='-infinity' WHERE singleton"))
            result['newerAcquired']=newer.acquire()
            return reply(body)
        try:
            old.dispatch_one(overtaken)
            result['oldRecorded']=True
        except ServiceFault as error:
            result['oldError']=error.code
    else:
        raise ValueError('delivery_fixture_operation_invalid')
    result['sent']=len(sent)
    result['handlerRuns']=handler_runs()
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status,'sent':len(sent)}))
    raise SystemExit(7)
except SQLAlchemyError as error:
    # Report only a bounded diagnostic class, never SQL parameters.
    cause=getattr(error,'orig',None)
    print(json.dumps({'storageError':type(cause or error).__name__,'sent':len(sent)}))
    raise SystemExit(7)
finally:
    pools.close()
"""


def _arguments(journal: RecoveryJournalFixture, volume: str) -> list[str]:
    """Run the fixed driver as the registered source UID with least privilege."""
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
    return [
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
        "--cpus",
        "1",
        "--pids-limit",
        "64",
        "--volume",
        f"{volume}:/source:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
    ]


def _validate(request: dict[str, Any]) -> None:
    """Accept only the fixed operations, transports and interruption points."""
    if request.get("operation") not in DELIVERY_OPERATIONS:
        raise ValueError("delivery_fixture_operation_invalid")
    transport = request.get("transport", "deliver")
    if transport not in TRANSPORTS:
        raise ValueError("delivery_fixture_transport_invalid")
    interrupt = request.get("interruptBeforeTerminal")
    if interrupt is not None and interrupt not in INTERRUPTIBLE:
        raise ValueError("delivery_fixture_interrupt_invalid")
    if len(request.get("intents", [])) > 25:
        raise ValueError("delivery_fixture_intent_limit")


def delivery_call(
    journal: RecoveryJournalFixture, volume: str, request: dict[str, Any]
) -> dict[str, Any]:
    """Run one coordinator operation in a fresh installed source process."""
    _validate(request)
    result = journal._run(
        *_arguments(journal, volume), content=json.dumps(request), check=False, timeout=120
    )
    allowed = {0, 7, 8} if request.get("interruptBeforeTerminal") else {0, 7}
    if result.returncode not in allowed:
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > MAX_RESPONSE_BYTES:
        raise RuntimeError("delivery_fixture_response_limit")
    value = json.loads(result.stdout.strip().splitlines()[-1])
    if not isinstance(value, dict):
        raise RuntimeError("delivery_fixture_invalid_response")
    return value
