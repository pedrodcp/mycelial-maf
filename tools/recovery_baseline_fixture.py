"""Install an actual captured baseline through the fixture's protected operator boundary."""

from __future__ import annotations

import json
import subprocess
from typing import Any, Literal, get_args

from mycelial.services.recovery_baseline import FencedBaseline, read_fenced_baseline
from mycelial.services.recovery_journal import (
    ClientProfile,
    JournalCheckpoint,
    Scope,
    SignedRecord,
)
from mycelial.services.restore_journal import VerifiedRestoreEvidence
from tools.recovery_journal_fixture import (
    CUSTODIAN_UID,
    PRODUCER_UID,
    READER_UID,
    RecoveryJournalFixture,
)
from tools.recovery_journal_records_fixture import read_restore_prefix

_INSTALL = """
import hashlib,json,os,sys,uuid
expected=sys.argv[1]
directory='/custodian/baselines'
os.makedirs(directory,mode=0o700,exist_ok=True)
temporary=directory+'/.'+uuid.uuid4().hex+'.part'
total=0
digest=hashlib.sha256()
try:
    descriptor=os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(descriptor,'wb') as target:
        while block:=sys.stdin.buffer.read(65536):
            total+=len(block)
            if total>134217728:
                raise RuntimeError('baseline_fixture_limit')
            digest.update(block)
            target.write(block)
        target.flush()
        os.fsync(target.fileno())
    if digest.hexdigest()!=expected:
        raise RuntimeError('baseline_fixture_hash_mismatch')
    os.link(temporary,directory+'/'+expected+'.baseline.jsonl',follow_symlinks=False)
    os.unlink(temporary)
    fd=os.open(directory,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    os.fsync(fd)
    os.close(fd)
    path='/custodian/serve.json'
    with open(path,encoding='utf-8') as source:
        config=json.load(source)
    config.update(baselineDirectory=directory,baselineBytes=134217728)
    # Each real test of a later epoch reads the earlier ones from the archive.
    archive='/custodian/archive'
    os.makedirs(archive,mode=0o700,exist_ok=True)
    config.update(archiveDirectory=archive,archiveBytes=134217728)
    part='/custodian/.'+uuid.uuid4().hex+'.config'
    descriptor=os.open(part,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(descriptor,'w',encoding='utf-8') as target:
        json.dump(config,target)
        target.flush()
        os.fsync(target.fileno())
    os.replace(part,path)
    fd=os.open('/custodian',os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    os.fsync(fd)
    os.close(fd)
finally:
    try:
        os.unlink(temporary)
    except FileNotFoundError:
        pass
"""


def install_captured_baseline(
    journal: RecoveryJournalFixture, captured: FencedBaseline, *, register: bool = True
) -> None:
    """Stage verified bytes and advance actual operator trust, with the daemon stopped.

    Without ``register`` only the bytes are staged; a rollover then registers them.

    No producer can perform this operation: only this trusted fixture invokes a
    process as the custodian-volume operator. Credentials and custody keys are
    never mounted into the source capture process.
    """
    verified = read_fenced_baseline(captured.path)
    if verified.file_sha256 != captured.file_sha256:
        raise RuntimeError("baseline_fixture_changed_artifact")
    with captured.path.open("rb") as source:
        result = subprocess.run(
            [
                journal.engine,
                "exec",
                "--interactive",
                "--user",
                f"{CUSTODIAN_UID}:{PRODUCER_UID}",
                journal.container,
                "python",
                "-I",
                "-c",
                _INSTALL,
                captured.file_sha256,
            ],
            stdin=source,
            capture_output=True,
            check=False,
            timeout=60,
        )
    if result.returncode:
        raise RuntimeError("baseline_fixture_install_failed")
    if not register:
        return
    registry = journal.read_registry()
    authority = registry["authorities"][0]
    if authority["authorityRef"] != captured.manifest.authorityRef.model_dump():
        raise RuntimeError("baseline_fixture_wrong_authority")
    authority["baseline"] = {
        "fileSha256": captured.file_sha256,
        "fileBytes": captured.path.stat().st_size,
        "manifest": captured.manifest.model_dump(),
    }
    registry["registryRevision"] += 1
    journal.replace_registry(registry)


def fetch_baseline_as(
    journal: RecoveryJournalFixture,
    role: Literal["producer", "reader"] = "reader",
    *,
    replay: bool = False,
) -> dict[str, object]:
    """Run the real download SDK under an actual independently registered Unix UID."""
    script = """
import json,sys,tempfile
from pathlib import Path
from mycelial.services.settings import ServiceFault
try:
    from mycelial.services.restore_baseline import fetch_current_baseline
    with tempfile.TemporaryDirectory() as directory:
        profile=Path('/'+sys.argv[1]+'/profile.json')
        extra={}
        if sys.argv[2]=='replay':
            from mycelial.services.restore_replay import read_recovery_snapshot
            snapshot=read_recovery_snapshot(profile,Path(directory),chunk_bytes=1024)
            checkpoint=snapshot.journal.checkpoint
            pinned=read_recovery_snapshot(profile,Path(directory),chunk_bytes=1024,
                minimum_head_sequence=checkpoint.headSequence,
                minimum_head_hash=checkpoint.headHash,
                minimum_checkpoint_revision=checkpoint.checkpointRevision)
            denials=[]
            for changed in ({'minimum_head_sequence':checkpoint.headSequence,
                             'minimum_head_hash':'0'*64},
                            {'minimum_checkpoint_revision':9007199254740991}):
                try:
                    read_recovery_snapshot(profile,Path(directory),chunk_bytes=1024,**changed)
                except ServiceFault as error:
                    denials.append(error.code)
                else:
                    denials.append('incorrectly_accepted')
            evidence=snapshot.baseline
            extra={'suffix':[item.model_dump(mode='json') for item in snapshot.suffix],
                'pendingAtBaseline':[
                    item.record.transactionId for item in snapshot.pending_at_baseline],
                'pendingNow':[item.record.transactionId for item in snapshot.pending_now],
                'acceptedHeadHash':checkpoint.headHash,'floorDenials':denials,
                'pinnedHeadHash':pinned.journal.checkpoint.headHash}
        else:
            evidence=fetch_current_baseline(profile,Path(directory),chunk_bytes=1024)
        instances=[]
        rows=0
        for family,record in evidence.baseline.iter_records():
            rows+=1
            if family=='instance':
                instances.append(record)
        print(json.dumps({'baselineHash':evidence.checkpoint.baselineHash,
            'coverageScopes':evidence.checkpoint.coverageScopes,
            'unresolvedCount':evidence.checkpoint.unresolvedCount,
            'fileSha256':evidence.baseline.file_sha256,'rows':rows,'instances':instances,**extra}))
except ImportError:
    print(json.dumps({'error':'baseline_reader_not_installed'}))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
"""
    uid = READER_UID if role == "reader" else PRODUCER_UID
    result = journal._run(
        "exec",
        "--user",
        f"{uid}:{PRODUCER_UID}",
        journal.container,
        "python",
        "-I",
        "-c",
        script,
        role,
        "replay" if replay else "baseline",
    )
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("baseline_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("baseline_fixture_invalid_response")
    return value


_LINK = """
import json,sys
changes=json.load(sys.stdin)
for role in ('producer','reader'):
    with open(f'/{role}/profile.json','r+',encoding='utf-8') as target:
        value=json.load(target)
        target.seek(0)
        target.truncate()
        json.dump({**value,**changes},target)
"""


def open_linked_epoch(
    journal: RecoveryJournalFixture, captured: FencedBaseline, checkpoint_revision: int
) -> dict[str, Any]:
    """Start the next epoch from an installed baseline and return its operator registry."""
    registry = journal.read_registry()
    authority = registry["authorities"][0]
    if authority["baseline"]["fileSha256"] != captured.file_sha256:
        raise RuntimeError("baseline_fixture_wrong_baseline")
    authority.setdefault("firstEpoch", authority["activeEpoch"])
    authority["activeEpoch"] += 1
    authority["closingCheckpointRevision"] = checkpoint_revision
    registry["registryRevision"] += 1
    journal.replace_registry(registry)
    return registry


def link_client_profiles(journal: RecoveryJournalFixture, captured: FencedBaseline) -> None:
    """Repin both client profiles as the operator; running clients mount them read-only."""
    registry = journal.read_registry()
    authority = registry["authorities"][0]
    mounts = [
        value
        for name, volume in zip(("producer", "reader"), journal.volumes[3:5], strict=True)
        for value in ("--volume", f"{volume}:/{name}")
    ]
    journal._run(
        *("run", "--rm", "--interactive", "--pull", "never", "--network", "none"),
        *("--user", "0:0", "--read-only", "--cap-drop", "ALL", "--cap-add", "DAC_OVERRIDE"),
        *("--security-opt", "no-new-privileges", *mounts, "--entrypoint", "python"),
        *(journal.image, "-I", "-c", _LINK),
        content=json.dumps(
            {
                "epoch": authority["activeEpoch"],
                "firstEpoch": authority["firstEpoch"],
                "registryRevision": registry["registryRevision"],
                "minimumHeadSequence": captured.manifest.headSequence,
                "minimumHeadHash": captured.manifest.headHash,
                "minimumCheckpointRevision": captured.manifest.checkpointRevision,
            }
        ),
    )


def read_client_profile(journal: RecoveryJournalFixture, role: str) -> ClientProfile:
    """Read one installed protected profile as its own Unix user."""
    uid = {"producer": PRODUCER_UID, "reader": READER_UID}[role]
    result = journal._run(
        *("exec", "--user", f"{uid}:{PRODUCER_UID}", journal.container),
        *("cat", f"/{role}/profile.json"),
    )
    return ClientProfile.model_validate_json(result.stdout)


def read_verified_evidence(journal: RecoveryJournalFixture) -> VerifiedRestoreEvidence:
    """Return the prefix that the installed reader verified under its own Unix user."""
    value = read_restore_prefix(journal)
    if "error" in value:
        raise RuntimeError("baseline_fixture_reader_failed")
    return VerifiedRestoreEvidence(
        "0" * 64,
        JournalCheckpoint.model_validate(value["checkpoint"]),
        tuple(SignedRecord.model_validate(record) for record in value["records"]),
    )


def grant_reader_scopes(journal: RecoveryJournalFixture) -> None:
    """Register the reader for all scopes, as a restore operator does."""
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for registration in registry["authorities"][0]["sources"]:
        if registration["role"] == "reader":
            registration["scopes"] = sorted(get_args(Scope))
    journal.replace_registry(registry)
