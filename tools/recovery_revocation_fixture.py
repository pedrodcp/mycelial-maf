"""Exercise operator revocation with a distinct registered journal producer.

The operator owns a private revocation-only key/profile and its source database
credential. Runtime calls mount only the existing fencing producer profile and
runtime database credential. Only these source clients use host networking to
reach fixture TLS PostgreSQL; the custodian remains network-isolated.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mycelial.services.settings import DatabaseSettings
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

OPERATOR_UID = 10005
_SETUP = """
import json, os, sys
values = json.load(sys.stdin)
for root, uid, files in values:
    for name, value in files.items():
        path = root + '/' + name
        with open(path, 'x', encoding='utf-8') as target:
            target.write(value)
        os.chmod(path,0o600)
        os.chown(path,uid,uid)
    os.chown(root,uid,uid)
    os.chmod(root,0o700)
"""
_REVOKE = """
import json, os, sys
from pathlib import Path
from mycelial.services.database import create_pool
from mycelial.services.operator import revoke_identity
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import DatabaseSettings, ServiceFault
settings = DatabaseSettings.model_validate(json.loads(Path(sys.argv[1]).read_text()))
request = json.load(sys.stdin)
if request.get('interruptAfterIntent'):
    # Fault injection at the public custody seam: the real append/fsync finishes,
    # then the source process dies before its caller can start the SQL mutation.
    reserve = JournalClient.reserve_intent
    def interrupted_reserve(self, value):
        reserve(self, value)
        print(json.dumps({'interruptedAfterIntent':True}), flush=True)
        os._exit(8)
    JournalClient.reserve_intent = interrupted_reserve
if request.get('interruptBeforeTerminal'):
    # The genuine owning SQL commit is already durable. Lose the source before
    # its real terminal append so recovery must preserve the baseline clock.
    def interrupted_commit(self,receipt,capsule):
        print(json.dumps({'interruptedBeforeTerminal':True,
            'transactionId':receipt.transactionId}),flush=True)
        os._exit(8)
    JournalClient.commit_intent = interrupted_commit
engine = create_pool(settings,1,control=False)
try:
    revoke_identity(engine,request['issuer'],request['kind'],request['reference'],
                    request['reason'],recovery_journal_profile=(
                        None if request.get('omitProfile') else Path(sys.argv[2])))
    print(json.dumps({'revoked':True}))
except ServiceFault as error:
    print(json.dumps({'error':error.code}))
    raise SystemExit(7)
except TypeError as error:
    # Preserve a genuine missing public SDK interface as a clear fixture result.
    # Do not print arbitrary exception text or database connection configuration.
    if "unexpected keyword argument 'recovery_journal_profile'" not in str(error):
        raise
    print(json.dumps({'unsupportedSdkKeyword':'recovery_journal_profile'}))
    raise SystemExit(2)
finally:
    engine.dispose()
"""


@dataclass(frozen=True)
class RevocationProducers:
    """Own only the two private client volumes created by this test invocation."""

    journal: RecoveryJournalFixture
    operator_volume: str
    runtime_volume: str
    operator_service_id: str

    def revoke(
        self,
        issuer: str,
        kind: str,
        reference: str,
        reason: str,
        *,
        role: Literal["operator", "runtime"] = "operator",
        interrupt_after_intent: bool = False,
        interrupt_before_terminal: bool = False,
        omit_profile: bool = False,
    ) -> dict[str, Any]:
        """Call the installed operator SDK under the real registered Unix UID."""
        named = dict(
            zip(
                ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
                self.journal.volumes,
                strict=True,
            )
        )
        uid = OPERATOR_UID if role == "operator" else PRODUCER_UID
        directory = "/operator" if role == "operator" else "/runtime"
        volume = self.operator_volume if role == "operator" else self.runtime_volume
        profile = "/operator/profile.json" if role == "operator" else "/producer/profile.json"
        extra_mounts = (
            () if role == "operator" else ("--volume", f"{named['producer']}:/producer:ro")
        )
        result = self.journal._run(
            "run",
            "--rm",
            "--interactive",
            "--pull",
            "never",
            "--network",
            "host",
            "--read-only",
            "--user",
            f"{uid}:{PRODUCER_UID}",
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
            f"{volume}:{directory}:ro",
            "--volume",
            f"{named['socket']}:/socket:ro",
            *extra_mounts,
            "--entrypoint",
            "python",
            self.journal.image,
            "-I",
            "-c",
            _REVOKE,
            f"{directory}/database.json",
            profile,
            content=json.dumps(
                {
                    "issuer": issuer,
                    "kind": kind,
                    "reference": reference,
                    "reason": reason,
                    "interruptAfterIntent": interrupt_after_intent,
                    "interruptBeforeTerminal": interrupt_before_terminal,
                    "omitProfile": omit_profile,
                }
            ),
            check=False,
        )
        if result.returncode not in {0, 2, 7, 8} or len(result.stdout.encode()) > 65536:
            raise RuntimeError("revocation_fixture_sdk_failed")
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise RuntimeError("revocation_fixture_sdk_invalid")
        return value


def _database_files(settings: DatabaseSettings, root: str) -> dict[str, str]:
    values = settings.model_dump()
    values["password_file"] = f"{root}/database.password"  # noqa: S105 -- path only.
    values["ca_file"] = f"{root}/database.crt"
    return {
        "database.json": json.dumps(values),
        "database.password": Path(settings.password_file).read_text(),
        "database.crt": Path(settings.ca_file).read_text(),
    }


@contextmanager
def revocation_producers(
    journal: RecoveryJournalFixture,
    operator: DatabaseSettings,
    runtime: DatabaseSettings,
) -> Iterator[RevocationProducers]:
    """Register a revocation-only producer without changing authority or epoch."""
    registry = journal.read_registry()
    if registry["registryRevision"] != 1 or len(registry["authorities"]) != 1:
        raise RuntimeError("revocation_fixture_registry_not_fresh")
    registration = registry["authorities"][0]
    if registration["authorityRef"] != {"kind": "agent", "id": journal.authority_id} or (
        registration["streamId"] != journal.stream_id
    ):
        raise RuntimeError("revocation_fixture_authority_mismatch")
    key = Ed25519PrivateKey.generate()
    service_id = str(uuid4())
    key_id = "journal-revocation-operator-1"
    registration["sources"].append(
        {
            "serviceId": service_id,
            "uid": OPERATOR_UID,
            "keyId": key_id,
            "publicKey": base64.b64encode(key.public_key().public_bytes_raw()).decode(),
            "role": "producer",
            "scopes": ["revocation"],
            "state": "active",
        }
    )
    for source in registration["sources"]:
        if source["role"] == "reader":
            source["scopes"] = ["fencing", "revocation"]
    registry["registryRevision"] = 2
    journal.replace_registry(registry)
    profile = {
        "version": 1,
        "socketPath": "/socket/journal.sock",
        "custodianUid": 10002,
        "authorityRef": registration["authorityRef"],
        "streamId": journal.stream_id,
        "epoch": registration["activeEpoch"],
        "registryRevision": 2,
        "serviceId": service_id,
        "keyId": key_id,
        "signingKeyFile": "/operator/signing.key",
        "recordKeys": registration["recordKeys"],
        "checkpointKeys": registration["checkpointKeys"],
        "minimumCheckpointRevision": 0,
        "minimumHeadSequence": 0,
        "minimumHeadHash": "0" * 64,
    }
    operator_files = _database_files(operator, "/operator") | {
        "profile.json": json.dumps(profile),
        "signing.key": base64.b64encode(key.private_bytes_raw()).decode(),
    }
    runtime_files = _database_files(runtime, "/runtime")
    suffix = uuid4().hex
    volumes: list[str] = []
    try:
        for role in ("operator", "runtime"):
            volume = f"mycelial-revocation-{suffix}-{role}"
            journal._run("volume", "create", "--label", f"mycelial.fixture={suffix}", volume)
            volumes.append(volume)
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
            f"{volumes[0]}:/operator",
            "--volume",
            f"{volumes[1]}:/runtime",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            content=json.dumps(
                [
                    ("/operator", OPERATOR_UID, operator_files),
                    ("/runtime", PRODUCER_UID, runtime_files),
                ]
            ),
        )
        yield RevocationProducers(journal, volumes[0], volumes[1], service_id)
    finally:
        for volume in reversed(volumes):
            journal._run("volume", "rm", volume)
