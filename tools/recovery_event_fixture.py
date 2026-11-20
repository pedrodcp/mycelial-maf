"""Call event-schema provisioning as the existing separate operator producer UID."""

from __future__ import annotations

import json
from typing import Any

from tools.recovery_floor_fixture import OPERATOR_UID
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_CALL = """
import json,os,sys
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
if value.get('interruptBeforeTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    def interrupted_commit(client,receipt,capsule):
        print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
        os._exit(8)
    JournalClient.commit_intent=interrupted_commit
try:
    parameters={'principal':UUID(value['principalId']),'source':value['sourceId'],
                'name':value['typeName'],'version':value['typeVersion']}
    if value.get('operation')=='uncaptured_sql':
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


def event_configuration_call(
    journal: RecoveryJournalFixture,
    volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Use only the operator's protected volume, TLS SQL account, and registered kernel UID."""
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
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in ({0, 7, 8} if request.get("interruptBeforeTerminal") else {0, 7}):
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("event_configuration_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("event_configuration_fixture_invalid_response")
    return value
