"""Keep a dropped late optional result separate from a failed first-record capture."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services import workers
from mycelial.services.recovery_continued_jobs import ContinuedChange, ContinuedJob
from mycelial.services.recovery_records import optional_capture_gap
from mycelial.services.settings import ServiceFault
from mycelial.services.workers import WorkerSession, WorkerStore
from mycelial.trusted_process import ProcessOutcome


@pytest.mark.parametrize(
    ("error", "gap"),
    [
        (ServiceFault("content_expired", 410), False),
        (ServiceFault("content_quarantined", 409), True),
        (ServiceFault("journal_capture_pending"), True),
        (ServiceFault("storage_unavailable"), True),
        (ValueError(), True),
    ],
)
def test_only_expiry_drops_optional_content_without_a_gap(error: Exception, gap: bool) -> None:
    assert optional_capture_gap(error) is gap


@pytest.mark.parametrize(
    ("code", "gap"), [("content_expired", False), ("journal_unavailable", True)]
)
def test_worker_stop_drops_an_expired_result_without_a_gap(
    monkeypatch: pytest.MonkeyPatch, code: str, gap: bool
) -> None:
    job, task = uuid4(), uuid4()
    passes: list[dict[str, Any]] = []

    def finish(*args: Any, **options: Any) -> object:
        passes.append(options)
        if len(passes) == 1:
            return ContinuedJob(job)
        return ContinuedChange(cast(Any, uuid4()), "job_finished", task)

    def refuse(*args: Any) -> None:
        raise ServiceFault(code)

    monkeypatch.setattr(workers, "publish_records", lambda *args: None)
    store = SimpleNamespace(session=SimpleNamespace(publish=lambda key: None))
    stub = SimpleNamespace(_finish=finish, _prepare_result=refuse, store=store)
    outcome = ProcessOutcome("completed", output={}, worker_instance="test")
    WorkerStore.finish(
        cast(WorkerStore, stub), cast(WorkerSession, SimpleNamespace(job_id=job)), outcome, "passed"
    )
    assert passes[1] == {"retain_result": False, "capture_gap": gap}
