"""Run genuine owner file SDK actors with independent source and custody volumes.

Only the UID-10001 source mounts its own writable mode-0700 file volume and
runtime database/profile references. Custodian storage and signing keys remain
unmounted. Filesystem inspection returns bounded names/modes/sizes, never bytes.
"""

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
import hashlib,io,json,os,signal,sys,threading
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid5
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifacts import ArtifactLimits,ArtifactStore,PrivateVolume
from mycelial.services.database import DatabasePools
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
profile='/producer/profile.json'
settings=settings.model_copy(update={
    'recovery_journal_profile': (
        None if value.get('omitProfile') or value.get('accountingOnly') else profile
    ),
    'artifact_volume':'/files',
})
if value.get('captureAccounting') and not value.get('omitProfile'):
    settings=settings.model_copy(update={'recovery_accounting_journal_profile':profile})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),'harness','fresh')
artifacts=None
if value.get('interruptBeforeTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    def interrupted_completion(client,receipt,completion):
        print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
        os._exit(8)
    JournalClient.commit_file_collection=interrupted_completion
if quota_phase:=value.get('interruptQuotaPhase'):
    from mycelial.services.recovery_journal import JournalClient
    original_commit=JournalClient.commit_intent
    owner=str(uuid5(UUID(value['contentId']),f'artifact-{quota_phase}'))
    def interrupted_quota_completion(client,receipt,completion):
        if completion.kind=='accounting_changed' and completion.plan.ownerOperationId==owner:
            print(json.dumps({'interruptedBeforeQuotaTerminal':quota_phase}),flush=True)
            os._exit(8)
        return original_commit(client,receipt,completion)
    JournalClient.commit_intent=interrupted_quota_completion
try:
    if value.get('gated'):
        with pools.ordinary.connect() as connection:
            connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
            connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
            connection.commit()
    operation=value.get('operation','put')
    if operation=='poll':
        result=RetentionStore(store).poll()
    elif operation=='publish':
        result=RetentionStore(store).publish_recovery()
    elif operation=='corruptPublicationMarker':
        from sqlalchemy import text
        # Alter only source-local progress using the source runtime role. The
        # independent pending file plan and its signatures stay unchanged.
        with pools.ordinary.begin() as connection:
            connection.execute(text(
                "UPDATE control.recovery_file_collection_outbox SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE content_id=CAST(:id AS uuid) AND terminal_receipt IS NULL"),
                {'id':value['contentId']})
        result={'corrupted':True}
    elif operation=='status':
        result=RetentionStore(store).status(identity)
    else:
        artifacts=ArtifactStore(store,Path('/files'),
            limits=ArtifactLimits(total_seconds=value.get('stagingSeconds',120)))
        if value.get('skipReconcile'):
            artifacts.reconcile=lambda _identity:0
        if value.get('failRemoval'):
            def failed_removal(volume,token):
                raise OSError('fixture_staging_removal')
            PrivateVolume.remove=failed_removal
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
        if operation=='manifest':
            result={'manifest':artifacts.manifest(identity,UUID(value['contentId']))}
        elif operation=='reconcile':
            result={'cleaned':artifacts.reconcile(identity)}
        elif operation in {'put','read'}:
            data=value['privateValue'].encode('utf-8')*value['repeat']
            if operation=='put':
                copied=data
                if value.get('corruptStream') and data:
                    copied=bytes([data[0]^1])+data[1:]
                manifest=artifacts.put(identity,UUID(value['contentId']),io.BytesIO(copied),
                    size=len(data),sha256=hashlib.sha256(data).hexdigest(),
                    media_type=value['mediaType'],classification=value['classification'],
                    context=value['context'],delete_by=datetime.fromisoformat(value['deleteBy']),
                    allow_minimal_control=value['allowControl'],content_class=value['contentClass'])
            else:
                manifest=None
            digest=hashlib.sha256()
            received=0
            with artifacts.open(identity,UUID(value['contentId'])) as reader:
                while chunk:=reader.read():
                    digest.update(chunk)
                    received+=len(chunk)
                complete=reader.complete
            result={'complete':complete,'sizeBytes':received,'contentSha256':digest.hexdigest(),
                    'readable':received==len(data) and
                               digest.hexdigest()==hashlib.sha256(data).hexdigest()}
            if manifest is not None:
                result['manifest']=manifest
        else:
            raise ValueError('file_collection_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    if artifacts is not None:
        artifacts.close()
    pools.close()
"""


def _arguments(
    journal: RecoveryJournalFixture,
    source_volume: str,
    file_volume: str,
    *,
    read_only_volume: bool = False,
) -> list[str]:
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
        f"{source_volume}:/source:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--volume",
        f"{file_volume}:/files" + (":ro" if read_only_volume else ""),
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
    ]


@contextmanager
def file_collection_volume(journal: RecoveryJournalFixture) -> Iterator[str]:
    """Provision only this test's named private source volume under its actual UID."""
    suffix = uuid4().hex
    volume = "mycelial-file-collection-" + suffix
    journal._run("volume", "create", "--label", f"mycelial.fixture={suffix}", volume)
    try:
        journal._run(
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            "--read-only",
            "--user",
            "0:0",
            "--cap-drop",
            "ALL",
            "--cap-add",
            "CHOWN",
            "--cap-add",
            "FOWNER",
            "--security-opt",
            "no-new-privileges",
            "--volume",
            f"{volume}:/files",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            "import os; os.chown('/files',10001,10001); os.chmod('/files',0o700)",
        )
        yield volume
    finally:
        journal._run("volume", "rm", volume)


def file_collection_entries(journal: RecoveryJournalFixture, volume: str) -> list[dict[str, Any]]:
    """Inspect actual files without granting a reader access to their content."""
    result = journal._run(
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--read-only",
        "--user",
        f"{PRODUCER_UID}:{PRODUCER_UID}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--volume",
        f"{volume}:/files:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        """
import json,os,stat
entries=[]
with os.scandir('/files') as directory:
    for entry in directory:
        info=entry.stat(follow_symlinks=False)
        entries.append({'name':entry.name,'mode':stat.S_IMODE(info.st_mode),
                        'size':info.st_size,'regular':stat.S_ISREG(info.st_mode)})
        if len(entries)>64:
            raise RuntimeError('file_fixture_entry_limit')
print(json.dumps(sorted(entries,key=lambda entry:entry['name'])))
""",
    )
    value = json.loads(result.stdout)
    if not isinstance(value, list) or len(value) > 64:
        raise RuntimeError("file_collection_fixture_invalid_inventory")
    return value


def file_collection_call(
    journal: RecoveryJournalFixture,
    source_volume: str,
    file_volume: str,
    request: dict[str, Any],
    *,
    read_only_volume: bool = False,
) -> dict[str, Any]:
    """Use the public SDK; optional read-only mounting creates a real removal fault."""
    result = journal._run(
        *_arguments(journal, source_volume, file_volume, read_only_volume=read_only_volume),
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in {0, 7, 8} or len(result.stdout.encode()) > 1048576:
        raise RuntimeError("file_collection_fixture_sdk_failed")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("file_collection_fixture_invalid_response")
    return value


def file_collection_actor_result(actor: CollectionActor) -> dict[str, Any]:
    """Collect a completed real actor response without stopping its source transaction."""
    stdout, _stderr = actor.process.communicate(timeout=20)
    if actor.process.returncode not in {0, 7} or len(stdout.encode()) > 1048576:
        raise RuntimeError("file_collection_fixture_sdk_failed")
    value = json.loads(stdout)
    if not isinstance(value, dict):
        raise RuntimeError("file_collection_fixture_invalid_response")
    return value


@contextmanager
def file_collection_actor(
    journal: RecoveryJournalFixture, source_volume: str, file_volume: str, request: dict[str, Any]
) -> Iterator[CollectionActor]:
    """Name the exact disposable source actor that may be killed before SQL commit."""
    name = "mycelial-file-collection-actor-" + uuid4().hex
    arguments = _arguments(journal, source_volume, file_volume)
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
            raise RuntimeError("file_collection_fixture_missing_pipe")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()
