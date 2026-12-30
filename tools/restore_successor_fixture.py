"""Provision the empty database that takes the place of a lost agent database."""

from __future__ import annotations

import base64
import json
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import BaseModel
from sqlalchemy import Connection, Engine, text

from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import provision_database
from mycelial.services.recovery_journal import ClientProfile
from mycelial.services.restore_successor_link import ReplacedKey
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.identity_fixture import write_private
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture


@contextmanager
def successor_database(
    operator: DatabaseSettings, directory: Path, settings: ServiceSettings, name: str = "successor"
) -> Iterator[tuple[ServiceSettings, Engine]]:
    """Yield the settings of the new service, and a pool of its migrator.

    The database is migrated but has no ``instance`` row: the restore writes that row.
    """
    runtime, migrator = (
        operator.model_copy(
            update={
                "name": name,
                "role": role,
                "password_file": str(directory / f"{role}.password"),
            }
        )
        for role in (f"{name}_runtime", f"{name}_migrator")
    )
    for database in (runtime, migrator):
        write_private(Path(database.password_file), secrets.token_urlsafe(32))
    provision_database(operator, runtime, migrator)
    migrate(migrator)
    engine = create_pool(migrator, 1, control=False)
    try:
        yield settings.model_copy(update={"database": runtime}), engine
    finally:
        engine.dispose()


def close_gate(connection: Connection) -> None:
    """Make a live agent look restored, with no open class."""
    connection.execute(
        text(
            "INSERT INTO control.restore_state(restore_id,backup_id,closed_epoch,head_sequence,"
            "head_sha256,projection_sha256) VALUES (gen_random_uuid(),gen_random_uuid(),1,0,"
            "repeat('a',64),repeat('a',64))"
        )
    )


def _toml(value: Any) -> str:
    if isinstance(value, dict):
        fields = (f"{json.dumps(key)}={_toml(item)}" for key, item in value.items())
        return "{" + ",".join(fields) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(_toml, value)) + "]"
    return json.dumps(value, ensure_ascii=False)


def write_settings(path: Path, settings: BaseModel) -> Path:
    """Write the settings file that an operator gives to a command."""
    values = settings.model_dump(mode="json", exclude_none=True)
    write_private(path, "".join(f"{key}={_toml(value)}\n" for key, value in values.items()))
    return path


_NEW_PRODUCER = """
import json,os,sys
values=json.load(sys.stdin)
for name,content in values['files'].items():
    with open('/producer/'+name,'w',encoding='utf-8') as target:
        target.write(content)
    os.chmod('/producer/'+name,0o600)
    os.chown('/producer/'+name,10001,10001)
"""


def write_producer_files(journal: RecoveryJournalFixture, files: dict[str, str]) -> None:
    """Write the protected files of the new service as its operator."""
    journal._run(
        *("run", "--rm", "--interactive", "--pull", "never", "--network", "none"),
        *("--user", "0:0", "--read-only", "--cap-drop", "ALL", "--cap-add", "DAC_OVERRIDE"),
        *("--cap-add", "CHOWN", "--cap-add", "FOWNER"),
        *("--security-opt", "no-new-privileges", "--volume", f"{journal.volumes[3]}:/producer"),
        *("--entrypoint", "python", journal.image, "-I", "-c", _NEW_PRODUCER),
        content=json.dumps({"files": files}),
    )


def new_producer_key(
    journal: RecoveryJournalFixture, profile: ClientProfile, key_id: str
) -> tuple[ClientProfile, ReplacedKey]:
    """Make a new signing key for the service that replaces the lost one."""
    key = Ed25519PrivateKey.generate()
    write_producer_files(
        journal, {f"{key_id}.key": base64.b64encode(key.private_bytes_raw()).decode()}
    )
    changed = profile.model_copy(
        update={"keyId": key_id, "signingKeyFile": f"/producer/{key_id}.key"}
    )
    public = base64.b64encode(key.public_key().public_bytes_raw()).decode()
    return changed, ReplacedKey(profile.keyId, key_id, public, PRODUCER_UID)
