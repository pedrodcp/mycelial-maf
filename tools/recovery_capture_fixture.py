"""Run one installed source SDK as its real producer UID against fixture TLS PG.

Only the producer process uses host networking to reach the already provisioned
loopback PostgreSQL port. Custody remains network-isolated and its private
volumes are never mounted into the source process.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from mycelial.services.settings import ServiceSettings
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SETUP = """
import json, os, sys
values = json.load(sys.stdin)
for name, value in values.items():
    path = '/source/' + name
    with open(path, 'x', encoding='utf-8') as target:
        target.write(value)
    os.chmod(path,0o600)
    os.chown(path,10001,10001)
os.chown('/source',10001,10001)
os.chmod('/source',0o700)
"""
_ACQUIRE = """
import json, os, sys
from pathlib import Path
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceSettings, ServiceFault
from mycelial.services.store import ControlStore
settings = ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
options=json.loads(sys.argv[2])
profile=None if options['omitProfile'] else '/producer/profile.json'
settings = settings.model_copy(update={'recovery_journal_profile':profile})
if options['interruptAfterIntent']:
    # The real independently durable intent is acknowledged before this source
    # exits, before its caller can start the covered SQL generation mutation.
    reserve=JournalClient.reserve_intent
    def interrupted_reserve(self,value):
        reserve(self,value)
        print(json.dumps({'interruptedAfterIntent':True}),flush=True)
        os._exit(8)
    JournalClient.reserve_intent=interrupted_reserve
if options.get('interruptBeforeTerminal'):
    # The owning SQL transaction has committed, but the actual independent
    # terminal is not yet sent. A subsequent real acquisition must publish
    # this same source relay rather than inventing an outcome from the backup.
    def interrupted_commit(self,receipt,capsule):
        print(json.dumps({'interruptedBeforeTerminal':True,
            'transactionId':receipt.transactionId,'holder':capsule.holderId,
            'generation':capsule.afterGeneration}),flush=True)
        os._exit(8)
    JournalClient.commit_intent=interrupted_commit
pools = DatabasePools(settings.database,settings.kind)
if options['corruptTerminalReceipt']:
    from sqlalchemy import text
    # Alter only source-local progress using its actual runtime role. Custody
    # remains an unchanged independently signed pending transaction.
    with pools.ordinary.begin() as connection:
        connection.execute(text(
            "UPDATE control.recovery_journal_outbox SET terminal_receipt="
            "intent_receipt || jsonb_build_object('phase','commit',"
            "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
            "WHERE terminal_receipt IS NULL"))
if sys.argv[1] == 'gated':
    # Real PG fault gate needs a bounded interval exceeding normal lock timeouts.
    with pools.ordinary.connect() as connection:
        connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
        connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
        connection.commit()
coordinator = DeliveryCoordinator(
    DeliveryStore(ControlStore(pools,settings)),compatibility_only=True
)
try:
    if options['fence'] is not None:
        from uuid import UUID
        coordinator.holder=UUID(options['fence'][0])
        coordinator.generation=options['fence'][1]
        with pools.ordinary.begin() as connection:
            fenced=coordinator.fence(connection)==coordinator.generation
        print(json.dumps({'fenced':fenced,'generation':coordinator.generation}))
        raise SystemExit(0)
    acquired = coordinator.acquire()
    fenced = False
    if acquired:
        with pools.ordinary.begin() as connection:
            fenced = coordinator.fence(connection) == coordinator.generation
    print(json.dumps({'acquired':acquired,'generation':coordinator.generation,
                      'holder':str(coordinator.holder),'fenced':fenced}))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'generation':coordinator.generation}))
finally:
    pools.close()
"""


@contextmanager
def source_profile(
    journal: RecoveryJournalFixture,
    settings: ServiceSettings,
    *,
    additional_files: dict[str, str] | None = None,
) -> Iterator[str]:
    """Copy only synthetic runtime PG credentials into a new protected volume."""
    volume = "mycelial-capture-" + uuid4().hex
    data = settings.model_dump(mode="json")
    data["database"]["password_file"] = "/source/database.password"  # noqa: S105 -- path only.
    data["database"]["ca_file"] = "/source/database.crt"
    values = {
        "settings.json": json.dumps(data),
        "uv.lock": Path("uv.lock").read_text(),
        "database.password": Path(settings.database.password_file).read_text(),
        "database.crt": Path(settings.database.ca_file).read_text(),
    }
    for name, content in (additional_files or {}).items():
        if name in values or not name or name in {".", ".."} or "/" in name or "\x00" in name:
            raise ValueError("source_fixture_invalid_additional_file")
        values[name] = content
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
            f"{volume}:/source",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            content=json.dumps(values),
        )
        yield volume
    finally:
        journal._run("volume", "rm", volume, check=False)


def acquire_as_producer(
    journal: RecoveryJournalFixture,
    volume: str,
    *,
    gated: bool = False,
    omit_profile: bool = False,
    interrupt_after_intent: bool = False,
    interrupt_before_terminal: bool = False,
    corrupt_terminal_receipt: bool = False,
    image: str | None = None,
    fence: tuple[str, int] | None = None,
) -> dict[str, Any]:
    """Call the real owning SDK with independent UID and exact protected profile."""
    return run_captured_source_sdk(
        journal,
        volume,
        _ACQUIRE,
        "gated" if gated else "normal",
        json.dumps(
            {
                "omitProfile": omit_profile,
                "interruptAfterIntent": interrupt_after_intent,
                "interruptBeforeTerminal": interrupt_before_terminal,
                "corruptTerminalReceipt": corrupt_terminal_receipt,
                "fence": fence,
            }
        ),
        image=image,
    )


def run_captured_source_sdk(
    journal: RecoveryJournalFixture,
    volume: str,
    script: str,
    *arguments: str,
    image: str | None = None,
    content: str | None = None,
    timeout: int = 30,
) -> dict[str, Any]:
    """Run a trusted fixture script with source access and separate custody."""
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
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
        image or journal.image,
        "-I",
        "-c",
        script,
        *arguments,
        content=content,
        check=False,
        timeout=timeout,
    )
    if result.returncode not in {0, 8}:
        raise RuntimeError("capture_fixture_sdk_failed")
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("capture_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("capture_fixture_invalid_response")
    return value
