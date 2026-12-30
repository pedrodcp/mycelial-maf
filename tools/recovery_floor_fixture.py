"""Call the installed retention operator SDK using separate UID and credentials."""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

OPERATOR_UID = 10005

_SETUP = """
import json,os,sys
for name,value in json.load(sys.stdin).items():
    path='/operator/'+name
    with open(path,'x',encoding='utf-8') as target:
        target.write(value)
    os.chmod(path,0o600)
    os.chown(path,10005,10005)
os.chown('/operator',10005,10005)
os.chmod('/operator',0o700)
"""
_CALL = """
import json,sys
from pathlib import Path
from uuid import UUID
from mycelial.services.database import create_pool
from mycelial.services.operator import reconfigure_retention
from mycelial.services.settings import ServiceSettings,ServiceFault
value=json.loads(sys.stdin.read(65537))
settings=ServiceSettings.model_validate(json.loads(Path('/operator/settings.json').read_text()))
periods={'input_retention_seconds':value['inputSeconds'],
    'knowledge_retention_seconds':value['knowledgeSeconds']}
settings=settings.model_copy(update={k:v for k,v in periods.items() if v is not None})
engine=create_pool(settings.database,2,control=False)
try:
    result=reconfigure_retention(engine,settings,operation_id=UUID(value['operationId']),
        journal_profile=Path('/operator/profile.json'))
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    engine.dispose()
"""


@contextmanager
def retention_operator_profile(
    journal: RecoveryJournalFixture,
    settings: ServiceSettings,
    database: DatabaseSettings,
) -> Iterator[tuple[str, str]]:
    """Register an independent operator producer and isolate its synthetic secrets.

    Only this fixture creates the protected operator volume and registry entry.
    The production SDK receives their paths, never caller-supplied profile JSON.
    Journal protocol roles remain producer/reader; operator is a distinct producer
    identity with a separately privileged PostgreSQL account and kernel UID.
    """
    volume = "mycelial-retention-operator-" + uuid4().hex
    service = str(uuid4())
    key = Ed25519PrivateKey.generate()
    registry = journal.read_registry()
    authority = registry["authorities"][0]
    registry["registryRevision"] += 1
    authority["sources"].append(
        {
            "serviceId": service,
            "uid": OPERATOR_UID,
            "keyId": "retention-operator-1",
            "publicKey": base64.b64encode(key.public_key().public_bytes_raw()).decode(),
            "role": "producer",
            "scopes": ["deletion"],
            "state": "active",
        }
    )
    journal.replace_registry(registry)
    profile = {
        "version": 1,
        "socketPath": "/socket/journal.sock",
        "custodianUid": 10002,
        "authorityRef": authority["authorityRef"],
        "streamId": authority["streamId"],
        "epoch": authority["activeEpoch"],
        "registryRevision": registry["registryRevision"],
        "serviceId": service,
        "keyId": "retention-operator-1",
        "signingKeyFile": "/operator/signing.key",
        "recordKeys": authority["recordKeys"],
        "checkpointKeys": authority["checkpointKeys"],
        "minimumCheckpointRevision": 0,
        "minimumHeadSequence": 0,
        "minimumHeadHash": "0" * 64,
    }
    journal.operator_profiles.append(profile)
    data = settings.model_dump(mode="json")
    data["database"] = database.model_dump(mode="json")
    data["database"]["password_file"] = "/operator/database.password"  # noqa: S105 -- path.
    data["database"]["ca_file"] = "/operator/database.crt"
    values = {
        "settings.json": json.dumps(data),
        "database.password": Path(database.password_file).read_text(),
        "database.crt": Path(database.ca_file).read_text(),
        "profile.json": json.dumps(profile),
        "signing.key": base64.b64encode(key.private_bytes_raw()).decode(),
    }
    journal._run("volume", "create", volume)
    try:
        journal._run(
            "run",
            "--rm",
            "--interactive",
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
            f"{volume}:/operator",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            content=json.dumps(values),
        )
        yield volume, service
    finally:
        journal._run("volume", "rm", volume, check=False)


def reconfigure_as_operator(
    journal: RecoveryJournalFixture,
    volume: str,
    *,
    operation_id: str,
    input_seconds: int | None = None,
    knowledge_seconds: int | None = None,
) -> dict[str, Any]:
    """Run the real protected SDK without mounting runtime credentials or custody keys."""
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
        content=json.dumps(
            {
                "operationId": operation_id,
                "inputSeconds": input_seconds,
                "knowledgeSeconds": knowledge_seconds,
            }
        ),
        check=False,
    )
    if result.returncode not in {0, 7}:
        raise RuntimeError("retention_operator_fixture_call_failed")
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("retention_operator_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("retention_operator_fixture_invalid_response")
    return value
