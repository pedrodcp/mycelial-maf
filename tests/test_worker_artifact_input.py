"""Staged received-artifact input for trusted-process workers (ticket 55).

These run real supervised worker processes. The artifact readers are
in-memory stand-ins for ``ReceivedArtifacts.open_for_task``; the
PostgreSQL module covers the real task-bound reader.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.broker import BrokerContext, _content_allowed
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import (
    InstalledProcess,
    StagedInput,
    StagingBudget,
    TrustedProcess,
    WorkerNotStarted,
)
from mycelial.worker_channel import FrameStream, JobChannel

pytestmark = pytest.mark.acceptance("A19", "A52")

READER = """
import hashlib
from pathlib import Path
from mycelial.services.settings import ServiceFault
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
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


def test_failed_handler_still_removes_staged_input(tmp_path: Path) -> None:
    root = staging_root(tmp_path)
    script = installed(tmp_path, "raise SystemExit(3)\n")
    outcome = TrustedProcess(root).run(script, job(), {}, inputs=[staged(b"bytes")])
    assert outcome.execution == "failed"
    assert list(root.iterdir()) == []


def test_restricted_channel_refuses_artifact_input(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MYCELIAL_RESTRICTED_CHANNEL", "1")
    channel = JobChannel(FrameStream(str(uuid4()), 1), {})
    with pytest.raises(ServiceFault, match="artifact_input_unavailable"):
        channel.artifact(ref(b"x"))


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
