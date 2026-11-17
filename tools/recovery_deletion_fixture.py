"""Run actual owner-content and retention SDK calls as the registered producer UID."""

from __future__ import annotations

import json
import select
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_OWNER = """
import json,sys
from datetime import UTC,datetime,timedelta
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import DatabasePools
from mycelial.services.origins import OriginStore
from mycelial.services.policy import PolicyStore
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
profile=None if value.get('omitJournalProfile') else '/producer/profile.json'
settings=settings.model_copy(update={'recovery_journal_profile':profile})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),'harness','fresh')
origins=OriginStore(store)
try:
    if value['operation']=='register':
        body=value['policy']
        policies=PolicyStore(store)
        policies.register(identity,rfc8785.dumps({'commandId':str(uuid4()),'kind':'policy','body':body}))
        policies.change(identity,rfc8785.dumps({'commandId':str(uuid4()),'expectedRevision':0,
            'kind':'policy','definitionRef':definition_reference(body),'command':'activate'}))
        data=value['privateValue'].encode()
        origins.register_original(identity,UUID(value['contentId']),data,classification='internal',
            delete_by=datetime.now(UTC)+timedelta(seconds=3),allow_minimal_control=True)
        result={'readable':origins.read(identity,UUID(value['contentId'])).data==data}
    elif value['operation']=='read':
        origins.read(identity,UUID(value['contentId']))
        result={'readable':True}
    elif value['operation']=='publish':
        result=RetentionStore(store).publish_recovery()
    elif value['operation']=='poll':
        if value.get('announcePoll'):
            print(json.dumps({'pollStarted':True}),flush=True)
        result=RetentionStore(store).poll()
    else:
        raise ValueError('deletion_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    pools.close()
"""


def _owner_arguments(journal: RecoveryJournalFixture, volume: str) -> list[str]:
    """Keep the identical bounded producer sandbox for synchronous and async calls."""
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
        _OWNER,
    ]


def owner_content_call(
    journal: RecoveryJournalFixture, volume: str, request: dict[str, Any]
) -> dict[str, Any]:
    """Use only public SDK methods with private fixture credentials and actual TLS PG."""
    result = journal._run(
        *_owner_arguments(journal, volume),
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in {0, 7}:
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 1048576:
        raise RuntimeError("deletion_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("deletion_fixture_invalid_response")
    return value


@contextmanager
def started_owner_poll(
    journal: RecoveryJournalFixture, volume: str, request: dict[str, Any]
) -> Iterator[subprocess.Popen[str]]:
    """Observe entry into the public poll before timing cleanup, excluding container startup."""
    name = "mycelial-deletion-stall-" + uuid4().hex
    arguments = _owner_arguments(journal, volume)
    arguments[1:1] = ["--name", name]
    process = subprocess.Popen(
        [journal.engine, *arguments],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        if process.stdin is None or process.stdout is None:
            raise RuntimeError("deletion_fixture_missing_pipe")
        process.stdin.write(json.dumps({**request, "operation": "poll", "announcePoll": True}))
        process.stdin.close()
        process.stdin = None
        ready, _, _ = select.select([process.stdout], [], [], 15)
        if not ready or process.stdout.readline() != '{"pollStarted": true}\n':
            raise RuntimeError("deletion_fixture_poll_not_started")
        yield process
    finally:
        try:
            # Also cover failure before the context yields its entry marker.
            if journal.custodian_is_stopped():
                journal.resume_custodian()
        finally:
            try:
                process.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                journal._run("rm", "--force", name, check=False)
                process.kill()
                process.communicate(timeout=10)
            finally:
                journal._run("rm", "--force", name, check=False)
