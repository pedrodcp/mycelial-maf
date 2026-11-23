"""Verify installed decision results without granting authority to returned text."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from mycelial.decisions import DecisionRunner
from mycelial.policy import definition_reference
from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler

pytestmark = [
    pytest.mark.acceptance("A18", "A52", "A53", "A62", "A64", "A65", "A74", "A75"),
    pytest.mark.usefixtures("generous_decision_budget"),
]


def operations() -> tuple[Any, dict[str, str]]:
    from mycelial.broker import OperationManifest, OperationRegistry

    manifest = OperationManifest(
        name="installed",
        version="1",
        origin="https://ledger.example/",
        method="POST",
        path_families=("/reviewed",),
        input_schema={"type": "object"},
        output_schema={},
        retry_safety="no_automatic_repeat",
    )
    return OperationRegistry((manifest,)), definition_reference(manifest.model_dump(mode="json"))


def installed(tmp_path: Path, role: str, expression: str) -> WorkerHandler:
    script = tmp_path / f"{uuid4().hex}.py"
    script.write_text(
        "from mycelial.worker_channel import JobChannel\n"
        "channel = JobChannel.connect()\nchannel.result(" + expression + ")\n"
    )
    script.chmod(0o600)
    registration: dict[str, Any] = {
        "handlerRef": {"name": "decision-" + role, "version": "1", "sha256": "0" * 64},
        "role": role,
        "imageDigest": "sha256:" + hashlib.sha256(script.read_bytes()).hexdigest(),
        "launchProfileRef": {"name": "trusted-python", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "check",
        "inputSchema": {},
        "outputSchema": {},
    }
    registration["handlerRef"] = definition_reference(registration)
    path = tmp_path / f"{uuid4().hex}.json"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "handlers": [{"registration": registration, "script": str(script), "adapters": []}],
            }
        )
    )
    path.chmod(0o600)
    return WorkerCatalog(str(path)).decision(registration["handlerRef"])


def job(handler: WorkerHandler) -> dict[str, Any]:
    # completeBy bounds the whole run: input schema check, worker startup and
    # output schema check, each a fresh interpreter. Keep it generous so CPU
    # contention (parallel runs, cold bytecode) cannot exhaust it. The 1-2 s
    # post-ready decision budget is what these tests exercise, and the
    # timeout test sets its own completeBy explicitly.
    now = datetime.now(UTC)
    return dict(
        jobId=str(uuid4()),
        agentId=str(uuid4()),
        attemptId=str(uuid4()),
        generation=1,
        context={"kind": "goal", "goalRef": {"agentId": str(uuid4()), "goalId": str(uuid4())}},
        role=handler.registration["role"],
        handlerRef=handler.registration["handlerRef"],
        launchProfileRef=handler.registration["launchProfileRef"],
        inputRefs=[],
        state="running",
        createdAt=now.isoformat().replace("+00:00", "Z"),
        updatedAt=now.isoformat().replace("+00:00", "Z"),
        completeBy=(now + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
    )


def test_permissive_owner_schema_cannot_accept_invalid_policy_result(tmp_path: Path) -> None:
    handler = installed(tmp_path, "policy_check", "{'effect': 'allow', 'authority': 'owner'}")
    result = DecisionRunner().run(handler, job(handler), {}, guard=lambda: None)
    assert result.state == "deny"
    assert result.output is None


@pytest.mark.parametrize(
    "role,output",
    [
        ("policy_check", {"effect": "allow", "reasonCode": "checked"}),
        ("planning_condition", {"outcome": "matched", "reasonCode": "checked"}),
        ("goal_check", {"outcome": "not_matched", "reasonCode": "checked"}),
        ("result_validator", {"state": "unverified", "reasonCode": "no_evidence"}),
        ("schema_validator", {"state": "failed", "reasonCode": "invalid_result"}),
        (
            "planner",
            {
                "steps": [
                    {
                        "stepId": "first",
                        "kind": "capability",
                        "capabilityName": "echo",
                        "dependencies": [],
                        "inputBindings": [],
                    }
                ]
            },
        ),
        (
            "adapter",
            {
                "adapterRef": {"name": "installed", "version": "1", "sha256": "b" * 64},
                "path": "/reviewed",
                "parameters": {},
            },
        ),
        ("ranker", {"orderedCandidates": []}),
    ],
)
def test_installed_roles_return_only_typed_proposals(
    tmp_path: Path, role: str, output: dict[str, Any]
) -> None:
    registry, reference = operations()
    if role == "adapter":
        output = dict(output, adapterRef=reference)
    handler = installed(tmp_path, role, repr(output))
    result = DecisionRunner(operations=registry).run(
        handler, job(handler), {"candidateIds": []}, guard=lambda: None
    )
    assert result.state == "valid"
    assert result.output == output


@pytest.mark.parametrize(
    "role,state",
    [
        ("policy_check", "deny"),
        ("goal_check", "error"),
        ("planner", "error"),
        ("result_validator", "unverified"),
    ],
)
@pytest.mark.parametrize("expression", ["42", "channel.action({'operation': 'forbidden'})"])
def test_invalid_results_and_action_frames_keep_role_specific_errors(
    tmp_path: Path, role: str, state: str, expression: str
) -> None:
    handler = installed(tmp_path, role, expression)
    result = DecisionRunner().run(handler, job(handler), {}, guard=lambda: None)
    assert result.state == state
    assert result.output is None


def test_ranker_cannot_add_or_drop_an_eligible_candidate(tmp_path: Path) -> None:
    handler = installed(tmp_path, "ranker", repr({"orderedCandidates": [str(uuid4())]}))
    result = DecisionRunner().run(
        handler, job(handler), {"candidateIds": [str(uuid4())]}, guard=lambda: None
    )
    assert result.state == "error"
    assert result.output is None


def test_tighter_application_schema_still_restricts_fixed_policy_output(tmp_path: Path) -> None:
    from mycelial.services.worker_catalog import WorkerHandler

    handler = installed(tmp_path, "policy_check", "{'effect': 'allow', 'reasonCode': 'checked'}")
    registration = dict(handler.registration)
    registration["outputSchema"] = {"properties": {"effect": {"const": "deny"}}}
    registration["handlerRef"] = definition_reference(registration)
    tightened = WorkerHandler(registration, handler.process, ())
    result = DecisionRunner().run(tightened, job(tightened), {}, guard=lambda: None)
    assert result.state == "deny"
    assert result.output is None


@pytest.mark.real_decision_budget
def test_one_second_check_timeout_is_enforced_after_startup(tmp_path: Path) -> None:
    # The worker sleeps 3 s after ready, so only the 1 s budget can stop it.
    # Asserting the stop reason, not elapsed wall-clock time, keeps this
    # independent of startup delay under parallel load.
    handler = installed(tmp_path, "policy_check", "(__import__('time').sleep(3), {})[1]")
    specification = job(handler)
    specification["completeBy"] = (
        (datetime.now(UTC) + timedelta(seconds=10)).isoformat().replace("+00:00", "Z")
    )
    result = DecisionRunner().run(handler, specification, {}, guard=lambda: None)
    assert result.state == "deny"
    assert result.process is not None and result.process.worker_instance is not None
    assert result.process.execution == "failed"
    assert result.process.reason == "deadline_elapsed"


def test_installed_code_change_never_produces_a_decision(
    tmp_path: Path,
) -> None:
    from mycelial.trusted_process import InstalledProcess

    handler = installed(tmp_path, "policy_check", "{'effect': 'allow', 'reasonCode': 'checked'}")
    assert isinstance(handler.process, InstalledProcess)
    handler.process.path.write_text("raise RuntimeError('changed')\n")
    result = DecisionRunner().run(handler, job(handler), {}, guard=lambda: None)
    assert result.state == "deny"
    assert result.process is not None and result.process.execution == "not_started"


def test_duplicate_startup_frame_does_not_reset_decision_deadline(tmp_path: Path) -> None:
    handler = installed(tmp_path, "policy_check", "(channel.stream.encode('ready', {}), {})[1]")
    # Write an actual second startup frame through the installed worker SDK.
    assert hasattr(handler.process, "path")
    script = handler.process.path
    source = script.read_text().replace(
        "channel.result(",
        "import sys\nsys.stdout.buffer.write(channel.stream.encode('ready', {}))\n"
        "sys.stdout.buffer.flush()\nchannel.result(",
    )
    # Reinstall the reviewed script under its new content identity.
    from mycelial.trusted_process import InstalledProcess

    script.write_text(source)
    process = InstalledProcess(script, hashlib.sha256(script.read_bytes()).hexdigest())
    changed = WorkerHandler(handler.registration, process, ())
    result = DecisionRunner().run(changed, job(changed), {}, guard=lambda: None)
    assert result.state == "deny"
