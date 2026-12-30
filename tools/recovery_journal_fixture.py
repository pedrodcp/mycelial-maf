"""Exercise installed journal custody with distinct real Linux process identities.

Only this fixture's uniquely named container/volumes are created or removed.
Private journal keys never leave the custodian's mode-0700 volume. The intruder
receives a synthetic copy of the producer key deliberately: the kernel UID pin
must deny that credential from the wrong Unix identity independently of signatures.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import UUID, uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

PRODUCER_UID = 10001
CUSTODIAN_UID = 10002
INTRUDER_UID = 10003
READER_UID = 10004

_SETUP = """
import json, os, sys
v = json.load(sys.stdin)
def save(path, value, uid):
    with open(path, 'w', encoding='utf-8') as target:
        target.write(json.dumps(value) if isinstance(value, dict) else value)
    os.chmod(path, 0o600)
    os.chown(path, uid, uid)
os.mkdir('/custodian/segments', 0o700)
for path, content, uid in v['files']:
    save(path,content,uid)
os.chown('/custodian/segments',10002,10002)
for path, uid in (('/custodian',10002),('/anchors',10002),('/producer',10001),
                  ('/reader',10004),('/intruder',10003)):
    os.chown(path, uid, uid)
    os.chmod(path, 0o700)
os.chown('/socket',10002,10001)
os.chmod('/socket',0o750)
"""

_SERVER = """
import os, runpy, sys
fault, max_files = sys.argv[1:]
if max_files:
    from mycelial.services import recovery_journal_custodian

    recovery_journal_custodian.MAX_FILES = int(max_files)
if fault == 'terminal_rename':
    replace = os.replace

    def interrupt_terminal(source, target, **kwargs):
        if target.startswith('registry-proof-'):
            os._exit(8)
        return replace(source, target, **kwargs)

    os.replace = interrupt_terminal
elif fault == 'session_reserve_exit':
    from mycelial.services.recovery_journal import SessionChangeIntent
    from mycelial.services.recovery_journal_custodian import JournalCustodian

    execute = JournalCustodian._execute

    def lose_custody(self, request, source, ledger):
        # A genuine custody outage at an exact point: the daemon dies on the
        # first live session-change reservation, before anything is durable.
        # Startup ledger replay of earlier session changes is unaffected.
        if getattr(request, 'operation', None) == 'reserve' and isinstance(
            getattr(request, 'intent', None), SessionChangeIntent
        ):
            os._exit(9)
        return execute(self, request, source, ledger)

    JournalCustodian._execute = lose_custody
elif fault == 'interrupt_quota_exit':
    from mycelial.services.recovery_journal import AccountingChangeIntent, SessionChangeIntent
    from mycelial.services.recovery_journal_custodian import JournalCustodian

    execute = JournalCustodian._execute

    def lose_custody_at_quota(self, request, source, ledger):
        # The daemon dies on the first live quota reservation whose owner is a
        # reserved interruption (decision 54), so the interruption's own
        # session intent is durable while its storage charge is not.
        intent = getattr(request, 'intent', None)
        if getattr(request, 'operation', None) == 'reserve' and isinstance(
            intent, AccountingChangeIntent
        ):
            owner = ledger.transactions.get(str(intent.plan.ownerOperationId))
            data = owner.intent.signed.record.data if owner is not None else None
            if isinstance(data, SessionChangeIntent) and data.plan.operation == 'job_interrupted':
                os._exit(9)
        return execute(self, request, source, ledger)

    JournalCustodian._execute = lose_custody_at_quota
elif fault:
    from mycelial.services.recovery_journal_custodian import JournalCustodian
    from mycelial.services.settings import ServiceFault

    atomic = JournalCustodian._atomic

    def block_publication(self, directory, name, model, limit, **kwargs):
        floor = name == 'registry-floor.json' and getattr(model, 'transitionId', None) is not None
        terminal = name.startswith('registry-proof-')
        if (fault == 'floor' and floor) or (fault == 'terminal' and terminal):
            raise ServiceFault('journal_unavailable')
        return atomic(self, directory, name, model, limit, **kwargs)

    JournalCustodian._atomic = block_publication
with open('/custodian/server.pid','w',encoding='ascii') as target:
    target.write(str(os.getpid()))
sys.argv = ['recovery-journal','serve','--config','/custodian/serve.json']
runpy.run_module('mycelial.services.recovery_journal_operator',run_name='__main__')
"""

_LIST_EPOCHS = """
import json,os
print(json.dumps([os.listdir('/custodian/'+name) for name in ('segments','archive')]))
"""

_CLIENT = """
import json, sys
from pathlib import Path
from mycelial.services.recovery_journal import (
    AccountingChangeIntent, AllocationTaskIntent, AppendReceipt, FenceCapsule, IntentRequest,
    JournalClient, verify_checkpoint,
)
from mycelial.services.settings import ServiceFault
value = json.loads(sys.stdin.read(1048577))
profile = Path(sys.argv[1])
try:
    with JournalClient(profile) as client:
        operation = value['operation']
        if operation == 'reserve':
            result = client.reserve_intent(IntentRequest.model_validate(value['request']))
        elif operation == 'reserve_task':
            result = client.reserve_task_reconciliation(
                AllocationTaskIntent.model_validate(value['request']))
        elif operation == 'reserve_accounting':
            result = client.reserve_accounting_change(
                AccountingChangeIntent.model_validate(value['request']))
        elif operation == 'commit':
            result = client.commit_intent(
                AppendReceipt.model_validate(value['receipt']),
                FenceCapsule.model_validate(value['capsule']),
            )
        elif operation == 'transaction':
            result = client.read_transaction(value['transactionId'])
        elif operation == 'checkpoint':
            result = client.read_checkpoint(value['challenge'])
        elif operation == 'verify_checkpoint':
            result = verify_checkpoint(profile,value['checkpoint'],challenge=value['challenge'])
        else:
            raise ValueError('fixture_operation_invalid')
        print(result.model_dump_json(by_alias=True))
except ServiceFault as error:
    print(json.dumps({'error':error.code}))
    raise SystemExit(7)
"""


@dataclass
class RecoveryJournalFixture:
    """Own persistent custody volumes while restarting only the custodian process."""

    engine: str
    image: str
    container: str
    authority_id: str
    stream_id: str
    producer_service_id: str
    reader_service_id: str
    total_bytes: int = 16777216
    volumes: list[str] = field(default_factory=list)
    authority_kind: Literal["agent", "network", "identity"] = "agent"
    # The public profiles of the retention operators, which a planned stop must also change.
    operator_profiles: list[dict[str, Any]] = field(default_factory=list)

    def _run(
        self,
        *arguments: str,
        content: str | None = None,
        check: bool = True,
        timeout: int = 30,
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            [self.engine, *arguments],
            input=content,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
        if check and result.returncode:
            # Never expose private provisioning stdin, container logs or keys.
            raise RuntimeError("recovery_journal_fixture_command_failed")
        return result

    @classmethod
    def start(
        cls,
        *,
        total_bytes: int = 16777216,
        authority_id: str | None = None,
        authority_kind: Literal["agent", "network", "identity"] = "agent",
    ) -> RecoveryJournalFixture:
        """Provision independent volumes/UIDs without importing missing journal modules."""
        if authority_kind not in {"agent", "network", "identity"}:
            raise RuntimeError("journal_fixture_invalid_authority")
        if authority_id is not None:
            try:
                parsed = UUID(authority_id)
                if parsed.version != 4 or str(parsed) != authority_id:
                    raise ValueError
            except ValueError, TypeError, AttributeError:
                raise RuntimeError("journal_fixture_invalid_authority") from None
        engine = shutil.which("docker")
        if engine is None:
            raise RuntimeError("recovery_journal_fixture_requires_docker")
        suffix = uuid4().hex
        instance = cls(
            engine,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            f"mycelial-journal-{suffix}",
            authority_id if authority_id is not None else str(uuid4()),
            str(uuid4()),
            str(uuid4()),
            str(uuid4()),
            total_bytes=total_bytes,
            authority_kind=authority_kind,
        )
        mounts: list[str] = []
        try:
            for name in ("custodian", "anchors", "socket", "producer", "reader", "intruder"):
                volume = f"mycelial-journal-{suffix}-{name}"
                instance._run("volume", "create", "--label", f"mycelial.fixture={suffix}", volume)
                instance.volumes.append(volume)
                mounts.extend(("--volume", f"{volume}:/{name}"))
            files = instance._configuration_files()
            instance._run(
                "run",
                "--rm",
                "--interactive",
                "--pull",
                "never",
                "--network",
                "none",
                "--user",
                "0:0",
                "--read-only",
                "--cap-drop",
                "ALL",
                "--cap-add",
                "CHOWN",
                "--cap-add",
                "FOWNER",
                "--security-opt",
                "no-new-privileges",
                *mounts,
                "--entrypoint",
                "python",
                instance.image,
                "-I",
                "-c",
                _SETUP,
                content=json.dumps({"files": files}),
            )
            # Producer/reader profile volumes are immutable while clients run.
            active_mounts: list[str] = []
            for name, volume in zip(
                ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
                instance.volumes,
                strict=True,
            ):
                mode = ":ro" if name in {"producer", "reader", "intruder"} else ""
                active_mounts.extend(("--volume", f"{volume}:/{name}{mode}"))
            instance._run(
                "run",
                "--detach",
                "--init",
                "--pull",
                "never",
                "--name",
                instance.container,
                "--network",
                "none",
                "--user",
                f"{PRODUCER_UID}:{PRODUCER_UID}",
                "--read-only",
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
                "--tmpfs",
                "/tmp:rw,noexec,nosuid,nodev,size=16m",  # noqa: S108 -- isolated tmpfs.
                *active_mounts,
                "--entrypoint",
                "python",
                instance.image,
                "-I",
                "-c",
                "import time; time.sleep(1800)",
            )
            return instance
        except BaseException:
            instance.close()
            raise

    def _configuration_files(self) -> list[tuple[str, str | dict[str, Any], int]]:
        """Generate synthetic keys in memory and provision only private volume files."""
        keys = {
            name: Ed25519PrivateKey.generate()
            for name in ("producer", "reader", "record", "checkpoint")
        }
        public = {
            name: base64.b64encode(key.public_key().public_bytes_raw()).decode()
            for name, key in keys.items()
        }
        record = {"keyId": "journal-record-1", "publicKey": public["record"], "state": "active"}
        checkpoint = {
            "keyId": "journal-checkpoint-1",
            "publicKey": public["checkpoint"],
            "state": "active",
        }
        authority = {"kind": self.authority_kind, "id": self.authority_id}
        sources = [
            {
                "serviceId": service,
                "uid": uid,
                "keyId": f"journal-{role}-1",
                "publicKey": public[role],
                "role": role,
                "scopes": ["fencing"],
                "state": "active",
            }
            for role, uid, service in (
                ("producer", PRODUCER_UID, self.producer_service_id),
                ("reader", READER_UID, self.reader_service_id),
            )
        ]
        registration = {
            "authorityRef": authority,
            "streamId": self.stream_id,
            "activeEpoch": 1,
            "recordKeys": [record],
            "checkpointKeys": [checkpoint],
            "sources": sources,
            "minimumCheckpointRevision": 0,
            "minimumHeadSequence": 0,
            "minimumHeadHash": "0" * 64,
        }
        registry = {"version": 1, "registryRevision": 1, "authorities": [registration]}
        server = {
            "version": 1,
            "socketPath": "/socket/journal.sock",
            "custodianUid": CUSTODIAN_UID,
            "socketGroup": PRODUCER_UID,
            "storageDirectory": "/custodian/segments",
            "anchorDirectory": "/anchors",
            "registryFile": "/custodian/registry.json",
            "recordKeyFile": "/custodian/record.key",
            "recordKeyId": record["keyId"],
            "checkpointKeyFile": "/custodian/checkpoint.key",
            "checkpointKeyId": checkpoint["keyId"],
            "totalBytes": self.total_bytes,
            "segmentBytes": min(8388608, self.total_bytes),
            "maximumConnections": 8,
            "requestSeconds": 5,
        }
        result: list[tuple[str, str | dict[str, Any], int]] = [
            ("/custodian/registry.json", registry, CUSTODIAN_UID),
            ("/custodian/serve.json", server, CUSTODIAN_UID),
        ]
        for role, uid in (
            ("producer", PRODUCER_UID),
            ("reader", READER_UID),
            ("intruder", INTRUDER_UID),
        ):
            identity = "producer" if role == "intruder" else role
            key_file = f"/{role}/{identity}.key"
            result.append(
                (key_file, base64.b64encode(keys[identity].private_bytes_raw()).decode(), uid)
            )
            result.append(
                (
                    f"/{role}/profile.json",
                    {
                        "version": 1,
                        "socketPath": "/socket/journal.sock",
                        "custodianUid": CUSTODIAN_UID,
                        "authorityRef": authority,
                        "streamId": self.stream_id,
                        "epoch": 1,
                        "registryRevision": 1,
                        "serviceId": self.producer_service_id
                        if identity == "producer"
                        else self.reader_service_id,
                        "keyId": f"journal-{identity}-1",
                        "signingKeyFile": key_file,
                        "recordKeys": [record],
                        "checkpointKeys": [checkpoint],
                        "minimumCheckpointRevision": 0,
                        "minimumHeadSequence": 0,
                        "minimumHeadHash": "0" * 64,
                    },
                    uid,
                )
            )
        for role in ("record", "checkpoint"):
            result.append(
                (
                    f"/custodian/{role}.key",
                    base64.b64encode(keys[role].private_bytes_raw()).decode(),
                    CUSTODIAN_UID,
                )
            )
        return result

    def start_custodian(
        self,
        *,
        registry_fault: Literal[
            "floor", "terminal", "terminal_rename", "session_reserve_exit", "interrupt_quota_exit"
        ]
        | None = None,
        max_files: int | None = None,
    ) -> None:
        """Launch the real installed server as the separate custodian UID.

        ``session_reserve_exit`` makes the daemon exit on its first
        session-change reservation: a real custody loss after the runtime has
        already acquired its captured coordinator lease.
        ``interrupt_quota_exit`` makes it exit on the first quota reservation
        owned by an interruption: custody is lost in the middle of a sweep
        page, after that page's session intents are durable.
        """
        self._run(
            "exec",
            "--detach",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            _SERVER,
            registry_fault or "",
            str(max_files) if max_files is not None else "",
        )
        ready = """
import os, socket, time
deadline = time.monotonic()+10
while time.monotonic()<deadline:
    try:
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
            client.connect('/socket/journal.sock')
        raise SystemExit(0)
    # The path exists for a moment before its access rights are set.
    except (FileNotFoundError,ConnectionRefusedError,PermissionError):
        time.sleep(.05)
raise SystemExit(7)
"""
        self._run(
            "exec",
            "--user",
            f"{PRODUCER_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            ready,
        )

    def stop_custodian(self) -> None:
        """Stop exactly this fixture PID, preserving independent records and anchors."""
        stop = """
import os, signal, time
pid = int(open('/custodian/server.pid',encoding='ascii').read())
command = open(f'/proc/{pid}/cmdline','rb').read()
assert b'mycelial.services.recovery_journal_operator' in command
os.kill(pid,signal.SIGTERM)
deadline=time.monotonic()+10
while time.monotonic()<deadline:
    if not os.path.exists(f'/proc/{pid}'):
        raise SystemExit(0)
    time.sleep(.05)
raise SystemExit(7)
"""
        self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            stop,
        )

    def pause_custodian(self) -> None:
        """SIGSTOP only this fixture daemon and observe the actual kernel stopped state."""
        self._signal_custodian("SIGSTOP", stopped=True)

    def resume_custodian(self) -> None:
        """SIGCONT the owned daemon; never discard pending connections or custody bytes."""
        self._signal_custodian("SIGCONT", stopped=False)

    def custodian_is_stopped(self) -> bool:
        """Observe this exact daemon's Linux state without resuming it."""
        observe = """
import sys
pid=int(open('/custodian/server.pid',encoding='ascii').read())
assert b'mycelial.services.recovery_journal_operator' in open(f'/proc/{pid}/cmdline','rb').read()
state=next(line for line in open(f'/proc/{pid}/status') if line.startswith('State:')).split()[1]
raise SystemExit(0 if state in ('T','t') else 7)
"""
        result = self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            observe,
            check=False,
        )
        if result.returncode not in {0, 7}:
            raise RuntimeError("journal_fixture_state_unavailable")
        return result.returncode == 0

    def custodian_has_exited(self) -> bool:
        """Observe that this exact fixture daemon PID is gone, without starting it."""
        observe = """
import os
pid=int(open('/custodian/server.pid',encoding='ascii').read())
raise SystemExit(0 if not os.path.exists(f'/proc/{pid}') else 7)
"""
        result = self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            observe,
            check=False,
        )
        if result.returncode not in {0, 7}:
            raise RuntimeError("journal_fixture_state_unavailable")
        return result.returncode == 0

    def _signal_custodian(self, name: str, *, stopped: bool) -> None:
        control = """
import os,signal,sys,time
pid=int(open('/custodian/server.pid',encoding='ascii').read())
assert b'mycelial.services.recovery_journal_operator' in open(f'/proc/{pid}/cmdline','rb').read()
os.kill(pid,getattr(signal,sys.argv[1]))
deadline=time.monotonic()+3
while time.monotonic()<deadline:
    state=next(line for line in open(f'/proc/{pid}/status') if line.startswith('State:')).split()[1]
    if (state in ('T','t')) == (sys.argv[2]=='stopped'):
        raise SystemExit(0)
    time.sleep(.01)
raise SystemExit(7)
"""
        self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            control,
            name,
            "stopped" if stopped else "running",
        )

    def restart_custodian(self) -> None:
        """Restart the same process identity without modifying custody or current anchors."""
        self.stop_custodian()
        self.start_custodian()

    def snapshot_journal(
        self, kind: Literal["segments", "anchors"], *, stream_id: str | None = None
    ) -> dict[str, str]:
        """Copy only bounded opaque journal/anchor bytes as the privileged fixture operator.

        This is fault injection, not a producer/read API. No key or configuration
        file is in either selected directory; producer/reader UID access stays denied.
        """
        snapshot = r"""
import base64,json,os,re,stat,sys
kind,stream=sys.argv[1:]
path={'segments':'/custodian/segments','anchors':'/anchors'}[kind]
directory=os.open(path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
result={}
total=0
for name in sorted(os.listdir(directory)):
    allowed=(re.fullmatch(re.escape(stream)+r'\.1\.[0-9]{8}\.jsonl',name)
             if kind=='segments' else
             name in (stream+'.1.anchor.json','registry-floor.json','registry-intent.json')
             or re.fullmatch(r'registry-proof-[0-9]{1,16}\.json',name)
             or re.fullmatch(r'\.registry-[0-9a-f]{32}\.part',name))
    if not allowed:
        continue
    assert len(result)<32
    fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
    info=os.fstat(fd)
    assert stat.S_ISREG(info.st_mode) and info.st_uid==os.getuid()
    assert stat.S_IMODE(info.st_mode)==0o600 and info.st_nlink==1
    with os.fdopen(fd,'rb') as source:
        content=source.read(4194305)
    assert len(content)==info.st_size and len(content)<=4194304
    total+=len(content)
    assert total<=4194304
    result[name]=base64.b64encode(content).decode('ascii')
os.close(directory)
print(json.dumps(result))
"""
        result = self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            snapshot,
            kind,
            stream_id if stream_id is not None else self.stream_id,
        )
        value = json.loads(result.stdout)
        if not isinstance(value, dict) or any(
            not isinstance(name, str) or not isinstance(content, str)
            for name, content in value.items()
        ):
            raise RuntimeError("recovery_journal_fixture_snapshot_invalid")
        return {str(name): str(content) for name, content in value.items()}

    def journal_epochs(self) -> tuple[list[int], list[int]]:
        """Return the epochs with live segments, and the epochs with archived segments."""
        listed = self._run(
            *("exec", "--user", f"{CUSTODIAN_UID}:{PRODUCER_UID}", self.container),
            *("python", "-I", "-c", _LIST_EPOCHS),
        )
        live, archived = (
            sorted({int(name.split(".")[1]) for name in names if name.endswith(".jsonl")})
            for names in json.loads(listed.stdout)
        )
        return live, archived

    def rollback_segments(self, snapshot: dict[str, str]) -> None:
        """Restore an exact valid older prefix after stopping the daemon; never touch anchors."""
        restore = r"""
import base64,json,os,re,stat,sys
stream=sys.argv[1]
values=json.load(sys.stdin)
assert isinstance(values,dict) and len(values)<=32
pattern=re.compile(re.escape(stream)+r'\.1\.[0-9]{8}\.jsonl')
decoded={}
total=0
for name,encoded in values.items():
    assert pattern.fullmatch(name)
    content=base64.b64decode(encoded,validate=True)
    total+=len(content)
    assert total<=4194304
    decoded[name]=content
directory=os.open('/custodian/segments',os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
for name in os.listdir(directory):
    if not pattern.fullmatch(name):
        continue
    info=os.stat(name,dir_fd=directory,follow_symlinks=False)
    assert stat.S_ISREG(info.st_mode) and info.st_uid==os.getuid() and info.st_nlink==1
    os.unlink(name,dir_fd=directory)
for name,content in decoded.items():
    fd=os.open(name,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=directory)
    with os.fdopen(fd,'wb') as target:
        target.write(content)
        target.flush()
        os.fsync(target.fileno())
os.fsync(directory)
os.close(directory)
"""
        self._run(
            "exec",
            "--interactive",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            restore,
            self.stream_id,
            content=json.dumps(snapshot),
        )

    def start_must_fail(
        self, *, registry_fault: Literal["floor", "terminal"] | None = None
    ) -> None:
        """Require the real operator daemon to reject custody, not merely time out a client."""
        try:
            result = self._run(
                "exec",
                "--user",
                f"{CUSTODIAN_UID}:{PRODUCER_UID}",
                self.container,
                "python",
                "-I",
                "-c",
                _SERVER,
                registry_fault or "",
                "",
                check=False,
                timeout=5,
            )
        except subprocess.TimeoutExpired:
            self.stop_custodian()
            raise RuntimeError("recovery_journal_custodian_unexpectedly_started") from None
        if result.returncode != 7 or result.stderr.strip() != (
            "Recovery journal failed: journal_unavailable."
        ):
            raise RuntimeError("recovery_journal_custodian_unexpected_startup_result")

    def read_registry(self) -> dict[str, Any]:
        """Read this fixture's public operator registrations, never private key files."""
        read = """
import json,os,stat
fd=os.open('/custodian/registry.json',os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
info=os.fstat(fd)
assert stat.S_ISREG(info.st_mode) and info.st_uid==os.getuid() and info.st_nlink==1
assert stat.S_IMODE(info.st_mode)==0o600 and info.st_size<=1048576
with os.fdopen(fd,'r',encoding='utf-8') as source:
    value=json.load(source)
print(json.dumps(value))
"""
        result = self._run(
            "exec",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            read,
        )
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise RuntimeError("recovery_journal_fixture_registry_invalid")
        return value

    def replace_registry(self, registry: dict[str, Any]) -> None:
        """Atomically fsync operator trust changes without restarting the daemon.

        This fault/control helper is executed as the custodian-volume operator.
        No client profile, private key, record, checkpoint or anchor is rewritten.
        """
        replace = """
import json,os,stat,sys,uuid
value=json.loads(sys.stdin.read(1048577))
assert isinstance(value,dict) and value['version']==1
assert type(value['registryRevision']) is int and 1<=value['registryRevision']<=2**53-1
content=json.dumps(value,allow_nan=False).encode('utf-8')
assert len(content)<=1048576
directory=os.open('/custodian',os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
info=os.stat('registry.json',dir_fd=directory,follow_symlinks=False)
assert stat.S_ISREG(info.st_mode) and info.st_uid==os.getuid() and info.st_nlink==1
name='.registry-'+uuid.uuid4().hex+'.part'
fd=os.open(name,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=directory)
try:
    with os.fdopen(fd,'wb') as target:
        target.write(content)
        target.flush()
        os.fsync(target.fileno())
    os.replace(name,'registry.json',src_dir_fd=directory,dst_dir_fd=directory)
    os.fsync(directory)
finally:
    try:
        os.unlink(name,dir_fd=directory)
    except FileNotFoundError:
        pass
    os.close(directory)
"""
        self._run(
            "exec",
            "--interactive",
            "--user",
            f"{CUSTODIAN_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            replace,
            content=json.dumps(registry),
        )

    def cannot_write_registry(self, *, role: str) -> bool:
        """Check actual producer/reader write denial without changing any registry byte."""
        uid = {"producer": PRODUCER_UID, "reader": READER_UID}[role]
        deny = """
import os
try:
    fd=os.open('/custodian/registry.json',os.O_WRONLY|os.O_NOFOLLOW)
except PermissionError:
    raise SystemExit(0)
os.close(fd)
raise SystemExit(7)
"""
        result = self._run(
            "exec",
            "--user",
            f"{uid}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            deny,
            check=False,
        )
        return result.returncode == 0

    def sdk(self, operation: str, *, role: str = "producer", **values: Any) -> dict[str, Any]:
        """Call only the installed public SDK under an actual source/reader/intruder UID."""
        uid = {"producer": PRODUCER_UID, "reader": READER_UID, "intruder": INTRUDER_UID}[role]
        result = self._run(
            "exec",
            "--interactive",
            "--user",
            f"{uid}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            _CLIENT,
            f"/{role}/profile.json",
            content=json.dumps({"operation": operation, **values}),
            check=False,
        )
        if len(result.stdout.encode()) > 1048576 or result.returncode not in {0, 7}:
            raise RuntimeError("recovery_journal_fixture_sdk_failed")
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise RuntimeError("recovery_journal_fixture_sdk_invalid")
        return value

    def fragmented_frame_probe(self, part: Literal["header", "body"]) -> dict[str, Any]:
        """Drip a real unauthenticated frame from a socket-group peer, without keys."""
        if part not in {"header", "body"}:
            raise ValueError("invalid_fragmented_frame_probe")
        script = """
import json,socket,struct,sys,threading,time
part=sys.argv[1]
client=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
client.settimeout(7)
client.connect('/socket/journal.sock')
stop=threading.Event()
header=struct.pack('!I',4096)
def drip():
    try:
        if part=='header':
            # Three seconds of header consumes the same frame budget as body.
            for value in header:
                client.sendall(bytes([value]))
                if stop.wait(1):
                    return
        else:
            client.sendall(header)
        while not stop.is_set():
            client.sendall(b' ')
            if stop.wait(1):
                return
    except OSError:
        pass
started=time.monotonic()
thread=threading.Thread(target=drip,daemon=True)
thread.start()
try:
    client.recv(1)
    released=True
except socket.timeout:
    released=False
except (ConnectionResetError,BrokenPipeError):
    released=True
finally:
    elapsed=time.monotonic()-started
    stop.set()
    client.close()
    thread.join(1)
print(json.dumps({'released':released,'seconds':elapsed,'part':part}))
"""
        result = self._run(
            "exec",
            "--user",
            f"{INTRUDER_UID}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            script,
            part,
        )
        if len(result.stdout.encode()) > 4096:
            raise RuntimeError("invalid_fragmented_frame_result")
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise RuntimeError("invalid_fragmented_frame_result")
        return value

    def cannot_read_custody(self, *, role: str) -> bool:
        """Require actual filesystem denials for private keys and retained segments."""
        uid = {"producer": PRODUCER_UID, "reader": READER_UID}[role]
        denial = """
import os
for path in ('/custodian/record.key','/custodian/checkpoint.key','/custodian/segments','/anchors'):
    try:
        os.open(path,os.O_RDONLY)
    except PermissionError:
        continue
    raise SystemExit(7)
"""
        result = self._run(
            "exec",
            "--user",
            f"{uid}:{PRODUCER_UID}",
            self.container,
            "python",
            "-I",
            "-c",
            denial,
            check=False,
        )
        return result.returncode == 0

    def close(self) -> None:
        """Remove only the exact container and uniquely labelled volumes this fixture owns."""
        self._run("rm", "--force", "--volumes", self.container, check=False)
        for volume in reversed(self.volumes):
            self._run("volume", "rm", volume)
