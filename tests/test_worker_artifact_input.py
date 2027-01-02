"""Staged received-artifact input for trusted-process workers (ticket 55).

These run real supervised worker processes. The artifact readers are
in-memory stand-ins for ``ReceivedArtifacts.open_for_task``; the
PostgreSQL module covers the real task-bound reader.
"""

from __future__ import annotations

import hashlib
import json
import selectors
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial import worker_channel
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.broker import BrokerContext, _content_allowed
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import (
    InstalledProcess,
    StagedInput,
    StagingBudget,
    TrustedProcess,
    WorkerNotStarted,
    remove_job_root,
)
from mycelial.worker_channel import FrameStream, JobChannel

pytestmark = pytest.mark.acceptance("A19", "A52")

READER = """
import hashlib
import os
from pathlib import Path
from mycelial.services.settings import ServiceFault
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
os.chdir("/")  # a handler changing directory must not redirect artifact lookups
out = {}
for name, reference in channel.input["refs"].items():
    try:
        with channel.artifact(reference) as stream:
            out[name] = hashlib.sha256(stream.read()).hexdigest()
    except ServiceFault as error:
        out[name] = error.code
try:
    (Path.cwd().parent / "artifacts" / "planted").write_bytes(b"x")
    out["sealed"] = False
except OSError:
    out["sealed"] = True
channel.result(out)
"""


@dataclass
class MemoryReader:
    """Stand-in for a guarded ArtifactReader: fixed chunks, records closing."""

    data: bytes
    chunk: int = 65536
    position: int = 0
    closed: list[bool] = field(default_factory=list)

    def read(self, size: int | None = None) -> bytes:
        piece = self.data[self.position : self.position + self.chunk]
        self.position += len(piece)
        return piece

    def close(self) -> None:
        self.closed.append(True)


def ref(data: bytes, owner: str | None = None) -> dict[str, str]:
    return {
        "ownerAgentId": owner or str(uuid4()),
        "artifactId": str(uuid4()),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def staged(data: bytes, *, size: int | None = None, served: bytes | None = None) -> StagedInput:
    reader = MemoryReader(data if served is None else served)
    return StagedInput(ref(data), ref(data), len(data) if size is None else size, lambda: reader)


def installed(tmp_path: Path, source: str = READER) -> InstalledProcess:
    script = tmp_path / f"{uuid4().hex}.py"
    script.write_text(source)
    script.chmod(0o600)
    return InstalledProcess(script, hashlib.sha256(script.read_bytes()).hexdigest())


def job() -> dict[str, Any]:
    complete = datetime.now(UTC) + timedelta(seconds=60)
    return {
        "jobId": str(uuid4()),
        "generation": 1,
        "completeBy": complete.isoformat().replace("+00:00", "Z"),
    }


def staging_root(tmp_path: Path) -> Path:
    root = tmp_path / "staging"
    root.mkdir(mode=0o700)
    return root


def test_handler_reads_staged_bytes_by_source_or_local_reference(tmp_path: Path) -> None:
    root = staging_root(tmp_path)
    data = b"record_id,value\n" + b"r,1\n" * 50000  # several chunks
    item = staged(data)
    other = ref(b"never staged")
    outcome = TrustedProcess(root).run(
        installed(tmp_path),
        job(),
        {"refs": {"source": item.source, "local": item.reference, "other": other}},
        inputs=[item],
    )
    assert outcome.execution == "completed", outcome
    digest = hashlib.sha256(data).hexdigest()
    assert outcome.output == {
        "source": digest,
        "local": digest,
        "other": "artifact_input_unavailable",
        "sealed": True,
    }
    assert list(root.iterdir()) == []  # job root removed after completion


@pytest.mark.parametrize(
    ("item", "code"),
    [
        (staged(b"expected", served=b"tampered"), "artifact_digest_mismatch"),
        (staged(b"short", size=3), "artifact_length_mismatch"),
        (staged(b"long", size=10), "artifact_digest_mismatch"),
    ],
)
def test_unverified_copies_never_start_a_process(
    tmp_path: Path, item: StagedInput, code: str
) -> None:
    root = staging_root(tmp_path)
    marker = tmp_path / "started"
    script = installed(tmp_path, f"open({str(marker)!r}, 'w').close()\n")
    with pytest.raises(WorkerNotStarted) as refused:
        TrustedProcess(root).run(script, job(), {}, inputs=[item])
    assert refused.value.code == code
    assert not marker.exists() and list(root.iterdir()) == []


def test_artifact_input_requires_a_staging_root(tmp_path: Path) -> None:
    with pytest.raises(WorkerNotStarted, match="artifact_staging_unavailable"):
        TrustedProcess().run(installed(tmp_path), job(), {}, inputs=[staged(b"x")])


def test_copy_guard_refusal_stops_before_launch_and_cleans_up(tmp_path: Path) -> None:
    root = staging_root(tmp_path)
    calls = 0

    def guard() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:  # first call is the pre-launch check, second precedes the copy
            raise ServiceFault("job_authority_unavailable", 403)

    with pytest.raises(WorkerNotStarted, match="job_authority_unavailable"):
        TrustedProcess(root).run(installed(tmp_path), job(), {}, guard=guard, inputs=[staged(b"x")])
    assert list(root.iterdir()) == []


def test_authority_withdrawn_after_copy_prevents_process_creation(tmp_path: Path) -> None:
    root = staging_root(tmp_path)
    revoked = threading.Event()

    class RevokingReader(MemoryReader):
        def close(self) -> None:
            super().close()
            revoked.set()

    def guard() -> None:
        if revoked.is_set():
            raise ServiceFault("job_authority_unavailable", 403)

    data = b"verified before authority withdrawal"
    item = StagedInput(ref(data), ref(data), len(data), lambda: RevokingReader(data))
    marker = tmp_path / "started"
    script = installed(tmp_path, f"open({str(marker)!r}, 'w').close()\n")
    with pytest.raises(WorkerNotStarted, match="job_authority_unavailable"):
        TrustedProcess(root).run(script, job(), {}, guard=guard, inputs=[item])
    assert not marker.exists()
    assert list(root.iterdir()) == []


def test_deadline_reached_during_copy_prevents_process_creation(tmp_path: Path) -> None:
    root = staging_root(tmp_path)

    class SlowClosingReader(MemoryReader):
        def close(self) -> None:
            super().close()
            time.sleep(1.2)

    data = b"verified before the original deadline"
    reader = SlowClosingReader(data)
    item = StagedInput(ref(data), ref(data), len(data), lambda: reader)
    specification = job()
    specification["completeBy"] = (datetime.now(UTC) + timedelta(seconds=1)).isoformat()
    marker = tmp_path / "started"
    script = installed(tmp_path, f"open({str(marker)!r}, 'w').close()\n")
    with pytest.raises(WorkerNotStarted, match="authority_expired"):
        TrustedProcess(root).run(script, specification, {}, inputs=[item])
    assert reader.closed == [True]
    assert not marker.exists()
    assert list(root.iterdir()) == []


def test_failed_handler_still_removes_staged_input(tmp_path: Path) -> None:
    root = staging_root(tmp_path)
    script = installed(tmp_path, "raise SystemExit(3)\n")
    outcome = TrustedProcess(root).run(script, job(), {}, inputs=[staged(b"bytes")])
    assert outcome.execution == "failed"
    assert list(root.iterdir()) == []


@pytest.mark.parametrize("ending", ["stop", "expiry"])
def test_stopping_or_expiry_removes_input_after_the_handler_reads_it(
    tmp_path: Path, ending: str
) -> None:
    root = staging_root(tmp_path)
    marker = tmp_path / "input-read"
    item = staged(b"private task input")
    script = installed(
        tmp_path,
        "import time\n"
        "from pathlib import Path\n"
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "with channel.artifact(channel.input['artifactRef']) as stream:\n"
        "    assert stream.read() == b'private task input'\n"
        f"Path({str(marker)!r}).touch()\n"
        "time.sleep(30)\n",
    )
    specification = job()
    specification["completeBy"] = (datetime.now(UTC) + timedelta(seconds=5)).isoformat()
    stop = threading.Event()

    def guard() -> None:
        if stop.is_set():
            raise ServiceFault("task_stop_requested", 403)

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(
            TrustedProcess(root).run,
            script,
            specification,
            {"artifactRef": item.source},
            guard=guard,
            inputs=[item],
        )
        until = time.monotonic() + 4
        while not marker.exists() and time.monotonic() < until and not future.done():
            time.sleep(0.02)
        assert marker.exists(), "handler must read the staged input before stopping"
        assert (root / specification["jobId"] / "artifacts").is_dir()
        if ending == "stop":
            stop.set()
        outcome = future.result(timeout=8)
    assert outcome.execution == ("stopped" if ending == "stop" else "failed")
    assert outcome.reason == ("task_stop_requested" if ending == "stop" else "deadline_elapsed")
    assert outcome.worker_instance is not None
    assert list(root.iterdir()) == []


def test_restricted_channel_reads_only_from_its_input_mount(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder, reference = sealed_folder(tmp_path, b"original", b"original")
    monkeypatch.setenv("MYCELIAL_RESTRICTED_CHANNEL", "1")
    monkeypatch.setattr(worker_channel, "ARTIFACT_ROOT", folder)
    channel = JobChannel(FrameStream(str(uuid4()), 1), {})
    with pytest.raises(ServiceFault, match="artifact_input_unavailable"):
        channel.artifact(reference)


def test_staging_budget_bounds_total_bytes_and_releases_on_exit(tmp_path: Path) -> None:
    budget = StagingBudget(tmp_path, 100, margin=0)
    with budget.reserve(60):
        with pytest.raises(WorkerNotStarted, match="busy"):
            with budget.reserve(41):
                pass
        with budget.reserve(40):
            assert budget.reserved == 100
    assert budget.reserved == 0
    with pytest.raises(RuntimeError), budget.reserve(100):
        raise RuntimeError("handler failure")
    assert budget.reserved == 0


def test_staging_budget_requires_free_space(tmp_path: Path) -> None:
    budget = StagingBudget(tmp_path, 2**62, margin=2**62)
    with pytest.raises(WorkerNotStarted, match="storage_pressure"), budget.reserve(1):
        pass
    assert budget.reserved == 0


def test_received_input_refs_are_never_forwardable_broker_content() -> None:
    received, registered = ref(b"peer input"), ref(b"registered")
    context = BrokerContext(
        job={"inputRefs": [received, registered]},
        identity=AuthenticatedIdentity(uuid4(), uuid4(), "harness", "fresh"),
        peer_agent=UUID(int=1),
        allowed_adapters=(),
        trusted_facts={},
        authority_started_at=datetime.now(UTC),
        allowed_content_refs=(registered,),
    )
    assert _content_allowed(context, registered)
    assert not _content_allowed(context, received)


def test_cleanup_never_follows_a_swapped_artifacts_symlink(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir(mode=0o755)
    # The target's starting permission must not depend on the caller's umask.
    outside.chmod(0o755)
    (outside / "keep").write_bytes(b"owner data")
    root = tmp_path / "job-root"
    (root / "job").mkdir(parents=True)
    (root / "artifacts").symlink_to(outside)  # what a same-user worker could do
    assert remove_job_root(root) is True
    assert not root.exists()
    assert (outside / "keep").read_bytes() == b"owner data"
    assert (outside.stat().st_mode & 0o777) == 0o755


def test_cleanup_failure_does_not_replace_a_completed_outcome(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = staging_root(tmp_path)
    # The handler leaves a read-only directory inside its working directory.
    # Permission bits do not stop root from deleting it, so the first removal
    # is also made to fail explicitly. The check then holds for any user.
    real_rmtree = shutil.rmtree
    failures = [PermissionError(13, "simulated cleanup failure")]

    def failing_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
        if failures:
            raise failures.pop()
        real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", failing_rmtree)
    script = installed(
        tmp_path,
        "import os\n"
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "os.makedirs('stuck/inner')\n"
        "open('stuck/inner/file', 'w').close()\n"
        "os.chmod('stuck/inner', 0o500)\n"
        "channel.result({'done': True})\n",
    )
    outcome = TrustedProcess(root).run(script, job(), {}, inputs=[staged(b"bytes")])
    assert outcome.execution == "completed" and outcome.output == {"done": True}
    assert not failures  # the in-run cleanup attempt failed
    leftover = next(root.iterdir())  # retried later by the reconciliation sweep
    (leftover / "job" / "stuck" / "inner").chmod(0o700)
    assert remove_job_root(leftover) is True


def sealed_folder(tmp_path: Path, data: bytes, served: bytes) -> tuple[Path, dict[str, str]]:
    folder = tmp_path / "artifacts"
    folder.mkdir()
    reference, name = ref(data), str(uuid4())
    (folder / name).write_bytes(served)
    (folder / name).chmod(0o400)
    manifest = {
        "version": 1,
        "artifacts": [
            {
                "artifactRef": reference,
                "sourceRef": reference,
                "file": name,
                "sizeBytes": len(served),
            }
        ],
    }
    (folder / "manifest.json").write_text(json.dumps(manifest))
    (folder / "manifest.json").chmod(0o400)
    return folder, reference


def test_replaced_staged_bytes_fail_at_end_of_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder, reference = sealed_folder(tmp_path, b"original", b"replaced")
    monkeypatch.setattr(worker_channel, "ARTIFACT_ROOT", folder)
    channel = JobChannel(FrameStream(str(uuid4()), 1), {})
    with channel.artifact(reference) as stream, pytest.raises(ServiceFault) as mismatch:
        stream.read()
    assert mismatch.value.code == "artifact_digest_mismatch"


def test_malformed_manifest_entries_and_missing_root_are_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    channel = JobChannel(FrameStream(str(uuid4()), 1), {})
    monkeypatch.setattr(worker_channel, "ARTIFACT_ROOT", None)
    with pytest.raises(ServiceFault, match="artifact_input_unavailable"):
        channel.artifact(ref(b"x"))
    folder = tmp_path / "artifacts"
    folder.mkdir()
    reference = ref(b"x")
    for entry in (
        {"sourceRef": reference, "file": "../escape", "sizeBytes": 1},  # no artifactRef
        {"artifactRef": reference, "sourceRef": reference, "file": "../escape", "sizeBytes": 1},
        {"artifactRef": reference, "sourceRef": reference, "file": str(uuid4()), "sizeBytes": 1},
    ):
        manifest = folder / "manifest.json"
        if manifest.exists():
            manifest.chmod(0o600)
        manifest.write_text(json.dumps({"version": 1, "artifacts": [entry]}))
        manifest.chmod(0o400)
        monkeypatch.setattr(worker_channel, "ARTIFACT_ROOT", folder)
        with pytest.raises(ServiceFault, match="artifact_input_unavailable"):
            channel.artifact(reference)


def test_a_stop_at_the_deadline_has_that_reason_when_the_supervisor_is_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Late(selectors.DefaultSelector):
        def select(self, timeout: float | None = None) -> Any:
            return super().select()  # see the closed pipe before the own deadline check

    monkeypatch.setattr("mycelial.trusted_process.selectors.DefaultSelector", Late)
    script = installed(tmp_path, "import time\ntime.sleep(30)\n")
    specification = job()
    specification["completeBy"] = (datetime.now(UTC) + timedelta(seconds=2)).isoformat()
    outcome = TrustedProcess(staging_root(tmp_path)).run(script, specification, {})
    assert (outcome.execution, outcome.reason) == ("failed", "deadline_elapsed")
