"""Exercise installed trusted-process jobs through their compatibility boundary."""

from __future__ import annotations

import hashlib
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from mycelial.trusted_process import InstalledProcess, TrustedProcess

pytestmark = pytest.mark.acceptance("A01", "A04", "A14", "A25", "A52", "A53", "A62", "A80")


def job() -> dict[str, Any]:
    return {
        "jobId": str(uuid4()),
        "generation": 1,
        "completeBy": (datetime.now(UTC) + timedelta(seconds=8)).isoformat(),
    }


def installed(tmp_path: Path, source: str) -> InstalledProcess:
    path = tmp_path / "handler.py"
    path.write_text(source)
    path.chmod(0o600)
    return InstalledProcess(path, hashlib.sha256(path.read_bytes()).hexdigest())


def test_installed_worker_is_separate_and_receives_only_job_input(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "import os\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "channel.result({'value': channel.input, 'pid': os.getpid(), "
        "'secret': os.environ.get('MYCELIAL_TEST_SECRET')})\n",
    )
    os.environ["MYCELIAL_TEST_SECRET"] = os.urandom(16).hex()
    try:
        result = TrustedProcess().run(handler, job(), {"answer": 42})
    finally:
        os.environ.pop("MYCELIAL_TEST_SECRET")
    assert result.output["value"] == {"answer": 42}
    assert result.output["pid"] != os.getpid()
    assert result.output["secret"] is None
    assert result.execution == "completed"


def test_partial_trailing_frame_cannot_turn_into_success(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "import sys\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.result({'ok': True})\n"
        "sys.stdout.buffer.write(b'\\x00\\x01')\nsys.stdout.buffer.flush()\n",
    )
    result = TrustedProcess().run(handler, job(), {})
    assert result.execution == "failed"


def test_decision_worker_rejects_actions_even_with_accidental_callback(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.action({'operation': 'forbidden'})\n"
        "channel.result({'effect': 'allow'})\n",
    )
    specification = job()
    specification["role"] = "policy_check"
    actions: list[Any] = []
    outcome = TrustedProcess().run(
        handler, specification, {}, action=lambda proposal: actions.append(proposal)
    )
    assert actions == []
    assert outcome.execution == "failed"


def test_supervisor_deadline_stops_worker_that_never_reads_input(tmp_path: Path) -> None:
    import time

    handler = installed(tmp_path, "import time\ntime.sleep(60)\n")
    specification = job()
    specification["completeBy"] = (datetime.now(UTC) + timedelta(seconds=2)).isoformat()
    started = time.monotonic()
    result = TrustedProcess().run(handler, specification, "x" * 200000)
    assert time.monotonic() - started < 6
    assert result.execution == "failed"


def test_oversized_result_uses_private_staging(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.result({'large': 'x' * 1200000})\n",
    )
    result = TrustedProcess().run(handler, job(), {})
    assert result.execution == "completed"
    assert len(result.output["large"]) == 1200000


@pytest.mark.parametrize("fault", ["generation", "sequence", "job", "oversized", "action", "log"])
def test_invalid_frames_never_produce_success_or_dispatch(tmp_path: Path, fault: str) -> None:
    changes = {
        "generation": "channel.stream.generation += 1\nchannel.result({})\n",
        "sequence": "channel.stream.sent = 1\nchannel.result({})\n",
        "job": "channel.stream.job = '00000000-0000-4000-8000-000000000999'\nchannel.result({})\n",
        "oversized": (
            "sys.stdout.buffer.write(struct.pack('!I', 1048577))\nsys.stdout.buffer.flush()\n"
        ),
        "action": "channel.action({'unregistered': True})\nchannel.result({})\n",
        "log": "print('not a frame', flush=True)\n",
    }
    handler = installed(
        tmp_path,
        "import sys, struct\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n" + changes[fault],
    )
    assert TrustedProcess().run(handler, job(), {}).execution == "failed"


def test_replaced_authority_denies_next_protected_action(tmp_path: Path) -> None:
    from mycelial.services.settings import ServiceFault

    handler = installed(
        tmp_path,
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.action({'key': 'first'})\n"
        "channel.action({'key': 'second'})\nchannel.result({})\n",
    )
    actions: list[str] = []

    def guard() -> None:
        if actions:
            raise ServiceFault("job_authority_unavailable", 403)

    def action(proposal: dict[str, Any]) -> dict[str, Any]:
        actions.append(proposal["key"])
        return {"done": True}

    result = TrustedProcess().run(handler, job(), {}, guard=guard, action=action)
    assert result.execution == "failed"
    assert actions == ["first"]


def test_staged_output_is_checked_against_its_contract(tmp_path: Path) -> None:
    from mycelial.schema_validation import validate_instance

    handler = installed(
        tmp_path,
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.result({'large': 'x' * 1200000})\n",
    )
    result = TrustedProcess().run(handler, job(), {})
    assert result.execution == "completed"
    validate_instance({"type": "object"}, result.output, max_bytes=16777216)


def test_worker_frames_require_utf8_json(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "import json, struct, sys\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "payload = {'jobId': channel.stream.job, 'generation': 1, 'sequence': 0, "
        "'kind': 'result', 'payload': {'mode': 'inline', 'value': {}}}\n"
        "content = json.dumps(payload).encode('utf-16')\n"
        "sys.stdout.buffer.write(struct.pack('!I', len(content)) + content)\n"
        "sys.stdout.buffer.flush()\n",
    )
    assert TrustedProcess().run(handler, job(), {}).execution == "failed"


@pytest.mark.parametrize(
    "status,code", [(404, "not_found"), (410, "content_expired"), (403, "forbidden")]
)
def test_owner_result_sdk_preserves_safe_error_categories(status: int, code: str) -> None:
    import httpx2
    from joserfc.jwk import ECKey, RSAKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.settings import ServiceFault
    from mycelial.services.worker_client import WorkerClient

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        return httpx2.Response(
            status, json={"code": code, "message": "Unavailable.", "requestId": str(uuid4())}
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = WorkerClient("https://provider.test/", uuid4(), session, transport=transport)
    try:
        with pytest.raises(ServiceFault, match=code):
            client.result(uuid4())
    finally:
        client.close()
        session.close()


def test_malformed_staged_reference_fails_only_the_job(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "import sys\nfrom mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "sys.stdout.buffer.write(channel.stream.encode('result', "
        "{'mode': 'staged', 'artifactId': {}, 'sha256': 'x'}))\n"
        "sys.stdout.buffer.flush()\n",
    )
    assert TrustedProcess().run(handler, job(), {}).execution == "failed"


def test_job_staging_has_an_aggregate_storage_bound(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "from pathlib import Path\n"
        "from mycelial.worker_channel import JobChannel, stage\n"
        "channel = JobChannel.connect()\n"
        "stage('x' * 9000000, Path.cwd())\n"
        "stage('x' * 9000000, Path.cwd())\nchannel.result({'done': True})\n",
    )
    assert TrustedProcess().run(handler, job(), {}).execution == "failed"


def test_consumed_staging_is_reclaimed_between_transfers(tmp_path: Path) -> None:
    handler = installed(
        tmp_path,
        "from pathlib import Path\n"
        "from mycelial.worker_channel import JobChannel, stage, unstage\n"
        "channel = JobChannel.connect()\n"
        "first = stage('x' * 9000000, Path.cwd())\nunstage(first, Path.cwd())\n"
        "second = stage('y' * 9000000, Path.cwd())\nunstage(second, Path.cwd())\n"
        "channel.result({'done': True})\n",
    )
    result = TrustedProcess().run(handler, job(), {})
    assert result.execution == "completed"
    assert result.output == {"done": True}


@pytest.mark.acceptance("A07", "A54")
@pytest.mark.parametrize("reads_input", [True, False])
def test_requested_stop_has_trusted_exit_evidence(tmp_path: Path, reads_input: bool) -> None:
    import time

    from mycelial.services.settings import ServiceFault

    handler = installed(
        tmp_path,
        "import signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        + (
            "from mycelial.worker_channel import JobChannel\nchannel = JobChannel.connect()\n"
            if reads_input
            else ""
        )
        + "time.sleep(60)\n",
    )
    started = time.monotonic()

    def guard() -> None:
        if time.monotonic() - started > 1:
            raise ServiceFault("task_stop_requested", 403)

    result = TrustedProcess().run(handler, job(), "x" * 200000, guard=guard)
    assert result.execution == "stopped"
    assert result.worker_instance is not None
    assert time.monotonic() - started < 11


@pytest.mark.acceptance("A43", "A54", "A57")
def test_expired_job_is_identified_as_never_dispatched(tmp_path: Path) -> None:
    from mycelial.trusted_process import WorkerNotStarted

    marker = tmp_path / "executed"
    handler = installed(tmp_path, f"from pathlib import Path\nPath({str(marker)!r}).touch()\n")
    specification = job()
    specification["completeBy"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    with pytest.raises(WorkerNotStarted, match="authority_expired"):
        TrustedProcess().run(handler, specification, {})
    assert not marker.exists()


def test_checkpoint_input_keeps_application_input_separate_from_resume_state(
    tmp_path: Path,
) -> None:
    handler = installed(
        tmp_path,
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\n"
        "assert channel.resuming\n"
        "assert channel.checkpoint == {'next': 2}\n"
        "channel.result(channel.input)\n",
    )
    record = job()
    record["checkpointRef"] = {"ownerAgentId": str(uuid4()), "artifactId": str(uuid4())}
    outcome = TrustedProcess().run(
        handler, record, {"input": {"message": "original"}, "checkpoint": {"next": 2}}
    )
    assert outcome.execution == "completed"
    assert outcome.output == {"message": "original"}
