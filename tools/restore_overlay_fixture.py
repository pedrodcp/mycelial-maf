"""Run the protected quarantine overlay SDK with only target and reader credentials."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from mycelial.services.restore_quarantine import RestoreSettings
from tools.recovery_journal_fixture import PRODUCER_UID, READER_UID, RecoveryJournalFixture

_SETUP = """
import json,os,sys
root=sys.argv[1]
for name,value in json.load(sys.stdin).items():
    with open(root+'/'+name,'x',encoding='utf-8') as target:
        target.write(value)
    os.chmod(root+'/'+name,0o600)
    os.chown(root+'/'+name,10004,10004)
os.chown(root,10004,10004)
os.chmod(root,0o700)
"""
_CALL = """
import json,sys
from pathlib import Path
from uuid import UUID
from mycelial.services.restore_quarantine import RestoreSettings,inspect_restore,open_restore_target
from mycelial.services.settings import ServiceFault
from sqlalchemy import text
settings=RestoreSettings.model_validate(json.loads(Path(sys.argv[1]).read_text()))
try:
    from mycelial.services.restore_denials import (
        apply_restore_denials,inspect_effective_restore,inspect_restore_denials)
except ImportError:
    print(json.dumps({'error':'restore_denials_sdk_unavailable'}))
    raise SystemExit(7)
try:
    result={}
    if sys.argv[2]=='uncertainty-inspect':
        assert not Path(settings.writer_database.password_file).exists()
        try:
            from mycelial.services.restore_uncertainty import inspect_restore_uncertainty
        except ImportError:
            print(json.dumps({'error':'restore_uncertainty_sdk_unavailable'}))
            raise SystemExit(7)
        print(json.dumps(inspect_restore_uncertainty(settings,limit=1,cursor=sys.argv[3] or None)))
        raise SystemExit(0)
    if sys.argv[2] in {'snapshot','snapshot-inspect'}:
        import tempfile
        from mycelial.services.restore_projection import (
            apply_restore_snapshot,inspect_restore_projection,restore_projection_status)
        if sys.argv[2]=='snapshot':
            with tempfile.TemporaryDirectory() as directory:
                result['application']=apply_restore_snapshot(settings,
                    journal_profile=Path('/reader/profile.json'),directory=Path(directory))
        else:
            assert not Path(settings.writer_database.password_file).exists()
        first=inspect_restore_projection(settings,'principals',limit=1)
        following=inspect_restore_projection(settings,'principals',limit=1,
            cursor=first['nextCursor'])
        try:
            inspect_restore_projection(settings,'principals',limit=1,
                cursor=sys.argv[3] or '0'*64+'.'+first['nextCursor'].split('.')[1])
        except ServiceFault as error:
            wrong_cursor=error.code
        else:
            wrong_cursor='incorrectly_accepted'
        print(json.dumps({**result,
            'projectionStatus':restore_projection_status(settings),
            'projectedCoordinator':inspect_restore_projection(settings,'coordinator'),
            'projectedCapacity':inspect_restore_projection(settings,'work_capacity'),
            'projectedRevocations':inspect_restore_projection(settings,'identity_revocations'),
            'rawRevocations':inspect_restore(settings,'identity_revocations'),
            'projectedRetention':inspect_restore_projection(settings,'retained_contents'),
            'projectedOrigins':inspect_restore_projection(settings,'origin_contents'),
            'projectedFiles':inspect_restore_projection(settings,'artifacts'),
            'projectedActions':inspect_restore_projection(settings,'broker_actions'),
            'projectedCheckpoints':inspect_restore_projection(settings,'worker_checkpoints'),
            'projectedJobs':inspect_restore_projection(settings,'worker_jobs'),
            'projectedTasks':inspect_restore_projection(settings,'work_tasks'),
            'projectedRequests':inspect_restore_projection(settings,'work_requests'),
            'rawCheckpoints':inspect_restore(settings,'worker_checkpoints'),
            'projectedApprovals':inspect_restore_projection(settings,'approvals'),
            'rawActions':inspect_restore(settings,'broker_actions'),
            'projectedMemberships':inspect_restore_projection(settings,'memberships'),
            'rawMemberships':inspect_restore(settings,'memberships'),
            'projectedAllocations':inspect_restore_projection(settings,'request_allocations'),
            'projectedGoals':inspect_restore_projection(settings,'goals'),
            'rawAllocations':inspect_restore(settings,'request_allocations'),
            'projectedRemovals':inspect_restore_projection(settings,'retention_removals'),
            'projectedStorage':inspect_restore_projection(settings,'storage_usage'),
            'rawRetention':inspect_restore(settings,'retained_contents'),
            'principalsPages':[first,following],'wrongCursor':wrong_cursor,
            'rawCoordinator':inspect_restore(settings,'coordinator')}))
        raise SystemExit(0)
    if sys.argv[2]=='apply':
        result['application']=apply_restore_denials(settings,journal_profile=Path('/reader/profile.json'))
    else:
        assert not Path(settings.writer_database.password_file).exists()
        with open_restore_target(settings) as (connection,metadata):
            row=connection.execute(text('SELECT head_sequence,head_hash,checkpoint_revision '
                'FROM quarantine.recovery_state WHERE restore_id=:restore'),
                {'restore':UUID(metadata.restore_id)}).mappings().one()
            result['acceptedFloor']=dict(row)
        result['rawJobs']=inspect_restore(settings,'worker_jobs')
    print(json.dumps({**result,
        'jobs':inspect_effective_restore(settings,'worker_jobs'),
        'coordinator':inspect_effective_restore(settings,'coordinator'),
        'capacity':inspect_effective_restore(settings,'work_capacity'),
        'denials':inspect_restore_denials(settings)}))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
except ImportError:
    print(json.dumps({'error':'restore_projection_sdk_unavailable'}))
    raise SystemExit(7)
"""


@dataclass(frozen=True)
class RestoreOverlayClient:
    """Own only a protected target profile; no source DB or backup signing key."""

    journal: RecoveryJournalFixture
    volume: str
    root: Path

    def apply(self) -> dict[str, Any]:
        """Requery independent custody from a genuine newly started reader process."""
        return self._call("apply")

    def inspect(self) -> dict[str, Any]:
        """Read persisted effective denials without custody or writer credentials."""
        return self._call("inspect")

    def snapshot(self, *, stale_cursor: str | None = None) -> dict[str, Any]:
        """Project independently fetched baseline and journal inputs into quarantine."""
        return self._call("snapshot", stale_cursor=stale_cursor)

    def inspect_snapshot(self) -> dict[str, Any]:
        """Inspect a persisted projection using only the target's reader identity."""
        return self._call("snapshot-inspect")

    def inspect_uncertainty(self, *, cursor: str | None = None) -> dict[str, Any]:
        """Read retained pending-intent tombstones using physically reader-only credentials."""
        return self._call("uncertainty-inspect", stale_cursor=cursor)

    def _call(self, operation: str, *, stale_cursor: str | None = None) -> dict[str, Any]:
        """Run one bounded public SDK operation in the isolated reader process."""
        result = self.journal._run(
            "run",
            "--rm",
            "--interactive",
            "--pull",
            "never",
            "--network",
            "host",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,noexec,nosuid,nodev,size=144m,mode=0700,uid=10004,gid=10001",  # noqa: S108
            "--user",
            f"{READER_UID}:{PRODUCER_UID}",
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
            f"{self.volume}:{self.root}:ro",
            "--volume",
            f"{self.journal.volumes[2]}:/socket:ro",
            "--volume",
            f"{self.journal.volumes[4]}:/reader:ro",
            "--entrypoint",
            "python",
            self.journal.image,
            "-I",
            "-c",
            _CALL,
            str(self.root / "overlay-settings.json"),
            operation,
            stale_cursor or "",
            check=False,
        )
        if result.returncode not in {0, 7} or len(result.stdout.encode()) > 1048576:
            raise RuntimeError("restore_overlay_fixture_call_failed")
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise RuntimeError("restore_overlay_fixture_invalid_response")
        return value


@contextmanager
def overlay_client(
    journal: RecoveryJournalFixture,
    settings: RestoreSettings,
    root: Path,
    *,
    reader_only: bool = False,
) -> Iterator[RestoreOverlayClient]:
    """Preserve marker-bound paths while copying only target credentials into custody.

    The same absolute paths are mounted in the new process, so this fixture never
    recomputes or substitutes the restore marker's target binding. Backup objects,
    backup signing/decryption keys and source credentials are not copied.
    """
    paths = [
        settings.target_marker_file,
        settings.reader_database.password_file,
        settings.reader_database.ca_file,
    ]
    if not reader_only:
        paths.append(settings.writer_database.password_file)
        paths.append(settings.writer_database.ca_file)
    if any(Path(path).parent != root for path in paths):
        raise ValueError("overlay_fixture_flat_target_paths_required")
    values = {Path(path).name: Path(path).read_text() for path in paths}
    values["overlay-settings.json"] = settings.model_dump_json()
    volume = "mycelial-restore-overlay-" + uuid4().hex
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
            f"{volume}:{root}",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            str(root),
            content=json.dumps(values),
        )
        yield RestoreOverlayClient(journal, volume, root)
    finally:
        journal._run("volume", "rm", volume, check=False)
