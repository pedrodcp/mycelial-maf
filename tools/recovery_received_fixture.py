"""Run received SDK calls with the real provider identity, task store, and original authorities."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

from tools.recovery_collection_fixture import CollectionActor
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SOURCE = """
import hashlib,json,os,signal,sys,threading,time
from datetime import datetime
from pathlib import Path
from uuid import UUID
import rfc8785
from sqlalchemy import text
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifacts import ArtifactStore,ArtifactLimits,PrivateVolume
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.disclosure_broker import DisclosureOffer,InlineDisclosureStream
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.received_artifacts import ReceivedArtifacts
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import load_settings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.work import WorkStore
from mycelial.services.work_contracts import WorkContracts
value=json.loads(sys.stdin.read(1048577))
settings=load_settings(Path('/service/service.toml')).model_copy(update={'artifact_volume':'/files'})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
peers=PeerAuthorityClients(store)
coordinator=DeliveryCoordinator(DeliveryStore(store))
disclosures=DisclosureInbox(store,peers.clients,None,outgoing_guard=peers.assert_current)
work=WorkStore(store,WorkContracts(settings.instance_id,settings.work_contract_profile),
               disclosures,peers,None,fence=coordinator.fence)
artifacts=ArtifactStore(store,Path('/files'),
    limits=ArtifactLimits(total_seconds=value.get('stagingSeconds',120)))
receiver=ReceivedArtifacts(artifacts,disclosures.recipient,work.continuation)
try:
    operation=value.get('operation','receive')
    if operation=='publish':
        result=RetentionStore(store).publish_recovery()
    elif operation=='reclaim_content':
        from mycelial.services import recovery_content_reclaim as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,reclaim.content_relays(store)).reclaim_due()
        result={'reclaimed':True}
    elif operation=='poll':
        result=RetentionStore(store).poll()
    elif operation=='derive':
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                       'harness','fresh')
        registered=artifacts.origins.register_derived(identity,UUID(value['contentId']),
            value['privateValue'].encode(),sources=(UUID(value['parentId']),),
            classification=value['classification'],
            delete_by=datetime.fromisoformat(value['deleteBy']),allow_minimal_control=False)
        read=artifacts.origins.read(identity,registered.artifact_id)
        result={'readable':read.data==value['privateValue'].encode(),
                'retention':read.retention}
    elif operation=='cancel':
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                       'harness','fresh')
        result=work.cancellation.command(identity,UUID(value['taskId']),rfc8785.dumps(value['command']))
    else:
        offer=DisclosureOffer(rfc8785.dumps(value['binding']),rfc8785.dumps(value['decisions']))
        source=value['sourceRef']
        task=UUID(offer.binding['context']['taskRef']['taskId'])
        def task_guard():
            with pools.ordinary.begin() as connection:
                current=connection.execute(text(
                    "SELECT t.*,p.input FROM control.work_tasks t "
                    "LEFT JOIN payload.work_tasks p USING(task_id) WHERE t.task_id=:id"),
                    {'id':task}).mappings().one()
                work.continuation(connection,dict(current))
        if operation=='receive':
            if value.get('pauseAfterTaskGuard'):
                from mycelial.services.recovery_received_collection import (
                    ReceivedCollectionCapture,_ReceivedStaging)
                def pause_guard():
                    continued=threading.Event()
                    signal.signal(signal.SIGCONT,lambda _signal,_frame:continued.set())
                    print(json.dumps({'taskGuardPaused':value['pauseAfterTaskGuard']}),flush=True)
                    continued.wait(30)
                phase=None
                paused=False
                original_prepare=ReceivedCollectionCapture.prepare
                def marked_prepare(capture,sender,maximum):
                    global phase
                    phase='planning'
                    try:
                        return original_prepare(capture,sender,maximum)
                    finally:
                        phase=None
                ReceivedCollectionCapture.prepare=marked_prepare
                original_authorize=_ReceivedStaging._authorize
                def marked_authorize(staging,connection):
                    global phase
                    phase='staging'
                    try:
                        return original_authorize(staging,connection)
                    finally:
                        phase=None
                _ReceivedStaging._authorize=marked_authorize
                def checked_task_authority(connection,task):
                    global paused
                    if not paused and phase==value['pauseAfterTaskGuard']:
                        paused=True
                        connection.exec_driver_sql(
                            "SET LOCAL idle_in_transaction_session_timeout='25s'")
                        pause_guard()
                    return work.continuation(connection,task)
                receiver.task_authority=checked_task_authority
            if value.get('pauseAfterCreate'):
                original_create=PrivateVolume.create
                def paused_create(volume,token):
                    descriptor=original_create(volume,token)
                    continued=threading.Event()
                    signal.signal(signal.SIGCONT,lambda _signal,_frame:continued.set())
                    print(json.dumps({'stagingPaused':True}),flush=True)
                    continued.wait(30)
                    return descriptor
                PrivateVolume.create=paused_create
            if value.get('failRemoval'):
                def failed_removal(volume,token):
                    raise OSError('fixture_received_removal')
                PrivateVolume.remove=failed_removal
            data=value['privateValue'].encode()
            if value.get('corruptStream') and data:
                data=bytes([data[0]^1])+data[1:]
            def original_guard():
                disclosures.recipient.verify(offer)
            if value.get('interruptBeforeTerminal'):
                from mycelial.services.recovery_journal import JournalClient
                commit=JournalClient.commit_intent
                def interrupted(client,receipt,capsule):
                    if capsule.kind=='received_collection_available':
                        print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
                        os._exit(8)
                    return commit(client,receipt,capsule)
                JournalClient.commit_intent=interrupted
            if value.get('gated'):
                with pools.ordinary.connect() as connection:
                    connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
                    connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
                    connection.commit()
            receipt=receiver.receive(offer,InlineDisclosureStream(data,value['retention'],original_guard),
                max_bytes=value.get('maximumBytes',65536),source_artifact=UUID(source['artifactId']))
        else:
            receipt=None
        digest=hashlib.sha256()
        count=0
        with receiver.open_for_task(task,source,task_guard) as stream:
            while chunk:=stream.read():
                digest.update(chunk)
                count+=len(chunk)
            retention=stream.retention
        result={'readable':digest.hexdigest()==source['sha256'],
                'sizeBytes':count,'retention':retention}
        if receipt is not None:
            result['receipt']=receipt
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    artifacts.close()
    work.close()
    peers.close()
    pools.close()
"""


def _arguments(
    journal: RecoveryJournalFixture,
    provider_container: str,
    file_volume: str,
) -> list[str]:
    """Mount only this provider's source configuration and producer socket."""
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
        "--volumes-from",
        provider_container + ":ro",
        "--volume",
        f"{file_volume}:/files",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
    ]


def received_call(
    journal: RecoveryJournalFixture,
    provider_container: str,
    file_volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Run the installed SDK with real task and original-authority checks."""
    result = journal._run(
        *_arguments(journal, provider_container, file_volume),
        content=json.dumps(request),
        check=False,
        timeout=45,
    )
    if result.returncode not in {0, 7, 8} or len(result.stdout.encode()) > 1048576:
        raise RuntimeError("received_capture_fixture_sdk_failed")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("received_capture_fixture_response_invalid")
    return value


@contextmanager
def received_actor(
    journal: RecoveryJournalFixture,
    provider_container: str,
    file_volume: str,
    request: dict[str, Any],
) -> Iterator[CollectionActor]:
    """Expose one named disposable source process for a precise process-loss test."""
    name = "mycelial-received-actor-" + uuid4().hex
    arguments = _arguments(journal, provider_container, file_volume)
    arguments[1:1] = ["--name", name]
    process = subprocess.Popen(
        [journal.engine, *arguments],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    actor = CollectionActor(journal, name, process)
    try:
        if process.stdin is None:
            raise RuntimeError("received_fixture_missing_pipe")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()
