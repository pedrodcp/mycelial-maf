"""The coverage record names published operations and never keeps private values."""

from __future__ import annotations

import json
from pathlib import Path

import httpx2
import pytest

from tools.operation_coverage import OperationRecorder, lists, main, operations


def _answer(request: httpx2.Request) -> httpx2.Response:
    return httpx2.Response(403 if "refused" in str(request.url) else 200)


def test_the_recorder_keeps_only_operation_status_and_page() -> None:
    recorder = OperationRecorder()
    recorder.start()
    try:
        with httpx2.Client(transport=httpx2.MockTransport(_answer)) as client:
            client.get("https://agent.test/v1/owner/agents/private-id/tasks?cursor=private-page")
            client.get("https://agent.test/v1/owner/agents/refused/tasks")
            client.get("https://agent.test/v1/owner/agents/private-id/unknown")
    finally:
        recorder.stop()
    assert recorder.answers == {("listOwnerTasks", 200, True), ("listOwnerTasks", 403, False)}
    with httpx2.Client(transport=httpx2.MockTransport(_answer)) as client:
        client.get("https://agent.test/v1/owner/agents/private-id/goals")
    assert len(recorder.answers) == 2


def test_an_operation_without_a_refusal_is_a_gap(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = [[name, 200, name in lists()] for name in operations()]
    complete += [[name, 403, False] for name in operations()]
    record = tmp_path / "operations.json"
    record.write_text(json.dumps(complete))
    assert main([str(record)]) == 0
    record.write_text(json.dumps(complete[:-1]))
    assert main([str(record)]) == 1
    assert "refused none" in capsys.readouterr().out


def test_a_list_without_a_second_page_is_a_gap(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert {"listOwnerGoals", "listGoalWork", "ownerTaskChildren"} <= lists()
    assert "readGoal" not in lists()
    answers = [
        [name, status, status == 200 and name in lists() - {"listOwnerGoals"}]
        for name in operations()
        for status in (200, 403)
    ]
    record = tmp_path / "operations.json"
    record.write_text(json.dumps(answers))
    assert main([str(record)]) == 1
    total = len(operations())
    assert f"{total - 1} of {total} operations" in capsys.readouterr().out
