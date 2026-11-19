"""Deliver accepted request constraints to handlers beside, never inside, their input."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from mycelial.services.settings import ServiceFault
from mycelial.services.workers import _request_constraints
from mycelial.trusted_process import TrustedProcess
from mycelial.worker_channel import initial_frame
from tests.test_worker_artifact_input import installed, job, staging_root

pytestmark = pytest.mark.acceptance("A19", "A52")

ECHO = """
from mycelial.worker_channel import JobChannel
channel = JobChannel.connect()
channel.result({"input": channel.input, "constraints": channel.constraints})
"""


def _run(tmp_path: Path, value: Any, constraints: dict[str, Any] | None) -> Any:
    outcome = TrustedProcess(staging_root(tmp_path)).run(
        installed(tmp_path, ECHO), job(), value, constraints=constraints
    )
    assert outcome.execution == "completed", outcome
    return outcome.output


def test_handler_receives_constraints_beside_its_input(tmp_path: Path) -> None:
    value = {"artifactRef": {"artifactId": "a"}}
    constraints = {"maxRows": 10, "maxColumns": 3}
    assert _run(tmp_path, value, constraints) == {"input": value, "constraints": constraints}


@pytest.mark.parametrize("constraints", [None, {}])
def test_handler_without_constraints_sees_an_empty_mapping(
    tmp_path: Path, constraints: dict[str, Any] | None
) -> None:
    value = {"constraints": "this is task data, not a requester limit"}
    assert _run(tmp_path, value, constraints) == {"input": value, "constraints": {}}


def test_frames_without_constraints_are_unchanged() -> None:
    assert initial_frame({"jobId": "j"}, {"a": 1}) == ("input", {"a": 1})
    assert initial_frame({"jobId": "j"}, {"a": 1}, {}) == ("input", {"a": 1})
    resume = {"input": {"a": 1}, "checkpoint": {"s": 2}}
    assert initial_frame({"checkpointRef": {}}, resume) == ("checkpoint_input", resume)


def test_constrained_and_resumed_frames_keep_constraints_separate() -> None:
    assert initial_frame({"jobId": "j"}, {"a": 1}, {"maxRows": 5}) == (
        "constrained_input",
        {"input": {"a": 1}, "constraints": {"maxRows": 5}},
    )
    resume = {"input": {"a": 1}, "checkpoint": {"s": 2}}
    assert initial_frame({"checkpointRef": {}}, resume, {"maxRows": 5}) == (
        "checkpoint_input",
        {**resume, "constraints": {"maxRows": 5}},
    )


@pytest.mark.parametrize(
    ("job_record", "value", "constraints"),
    [
        ({"jobId": "j"}, {}, ["maxRows"]),
        ({"checkpointRef": {}}, {"input": {}}, {"maxRows": 5}),
    ],
)
def test_malformed_constraints_or_resume_envelopes_are_refused(
    job_record: dict[str, Any], value: Any, constraints: Any
) -> None:
    with pytest.raises(ServiceFault) as refused:
        initial_frame(job_record, value, constraints)
    assert refused.value.code == "invalid_request"


@pytest.mark.parametrize(
    ("request_record", "expected"),
    [
        ({"message": {"payload": {"constraints": {"maxRows": 7}}}}, {"maxRows": 7}),
        ({"message": {"payload": {}}}, {}),
        ({}, {}),
        ({"message": {"payload": {"constraints": "not a mapping"}}}, {}),
    ],
)
def test_runtime_reads_only_the_accepted_request_constraints(
    request_record: dict[str, Any], expected: dict[str, Any]
) -> None:
    assert _request_constraints(request_record) == expected
