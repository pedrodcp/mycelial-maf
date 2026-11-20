"""Call event-schema provisioning as the existing separate operator producer UID."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

from tools.recovery_collection_fixture import CollectionActor
from tools.recovery_floor_fixture import OPERATOR_UID
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_CALL = """
import json,os,sys,signal,threading
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from mycelial.services.database import create_pool
from mycelial.services.operator import register_event_source
from mycelial.services.settings import ServiceSettings,ServiceFault
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/operator/settings.json').read_text()))
engine=create_pool(settings.database,2,control=False)
profile=None if value.get('omitProfile') else Path('/operator/profile.json')
if value.get('pauseAfterLegacyPrepare'):
    from mycelial.services.recovery_first_bound import FirstBoundCapture
    actual_prepare=FirstBoundCapture.prepare
    def paused_prepare(capture,*args,**kwargs):
        result=actual_prepare(capture,*args,**kwargs)
        assert result is None
        continued=threading.Event()
        signal.signal(signal.SIGCONT,lambda _signal,_frame:continued.set())
        print(json.dumps({'preparedLegacy':True}),flush=True)
        if not continued.wait(30):
            raise RuntimeError('event_legacy_prepare_fixture_timeout')
        return result
    FirstBoundCapture.prepare=paused_prepare
if value.get('interruptBeforeTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    def interrupted_commit(client,receipt,capsule):
        print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
        os._exit(8)
    JournalClient.commit_intent=interrupted_commit
try:
    parameters={'principal':UUID(value['principalId']),'source':value['sourceId'],
                'name':value['typeName'],'version':value['typeVersion']}
    if value.get('operation')=='publish_removals':
        from mycelial.services.operator import publish_event_source_removals
        if profile is None:
            raise ServiceFault('journal_capture_pending')
        result=publish_event_source_removals(engine,journal_profile=profile)
    elif value.get('operation')=='uncaptured_sql':
        try:
            with engine.begin() as connection:
                connection.execute(text('SELECT singleton FROM control.storage_usage FOR UPDATE'))
                connection.execute(text(
                    'INSERT INTO control.event_sources VALUES '
                    '(:principal,:source,:name,:version,CAST(:schema AS jsonb))'),
                    {**parameters,'schema':rfc8785.dumps(value['payloadSchema']).decode()})
                connection.execute(text(
                    'INSERT INTO control.event_source_retention '
                    '(body_id,principal_id,source_id,type_name,type_version,sha256,collected_at,'
                    'original_delete_by,effective_delete_by) VALUES '
                    "(:id,:principal,:source,:name,:version,repeat('a',64),clock_timestamp(),"
                    "clock_timestamp()+interval '1 hour',clock_timestamp()+interval '1 hour')"),
                    {**parameters,'id':uuid4()})
        except SQLAlchemyError:
            result={'refused':True}
        else:
            result={'refused':False}
    else:
        register_event_source(engine,parameters['principal'],parameters['source'],
                              parameters['name'],parameters['version'],value['payloadSchema'],
                              journal_profile=profile)
        with engine.begin() as connection:
            identifier=connection.execute(text(
                'SELECT body_id FROM control.event_source_retention WHERE principal_id=:principal '
                'AND source_id=:source AND type_name=:name AND type_version=:version'),
                parameters).scalar_one()
        result={'registered':True,'bodyId':str(identifier)}
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    engine.dispose()
"""


def _arguments(journal: RecoveryJournalFixture, volume: str) -> list[str]:
    """Select only the operator profile, source database, and shared custody socket."""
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
        f"{OPERATOR_UID}:{PRODUCER_UID}",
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
        f"{volume}:/operator:ro",
        "--volume",
        f"{journal.volumes[2]}:/socket:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _CALL,
    ]


def event_configuration_call(
    journal: RecoveryJournalFixture,
    volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Use only the operator's protected volume, SQL account, and registered kernel UID."""
    result = journal._run(*_arguments(journal, volume), content=json.dumps(request), check=False)
    if result.returncode not in ({0, 7, 8} if request.get("interruptBeforeTerminal") else {0, 7}):
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("event_configuration_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("event_configuration_fixture_invalid_response")
    return value


@contextmanager
def event_configuration_actor(
    journal: RecoveryJournalFixture,
    volume: str,
    request: dict[str, Any],
) -> Iterator[CollectionActor]:
    """Pause one actual operator process between closed planning and its owning SQL."""
    name = "mycelial-event-actor-" + uuid4().hex
    arguments = _arguments(journal, volume)
    process = subprocess.Popen(
        [journal.engine, arguments[0], "--name", name, *arguments[1:]],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    actor = CollectionActor(journal, name, process)
    try:
        if process.stdin is None:
            raise RuntimeError("event_actor_input_unavailable")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()
