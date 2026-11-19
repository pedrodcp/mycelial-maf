"""Refuse task-derived registration while recovery capture is configured (ticket 41, D6).

Task-derived content has no deletion capture yet. With a journal profile
configured, the public OriginStore seam must refuse before any database or
payload is consulted, rather than writing content that restore cannot account for.
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from mycelial.services.origins import OriginStore
from mycelial.services.settings import ServiceFault


class _NoDatabase:
    """Fail loudly if the guard lets execution reach a connection pool."""

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"database pool {name!r} consulted before capture refusal")


def _capture_enabled_origins() -> OriginStore:
    store = SimpleNamespace(
        settings=SimpleNamespace(
            recovery_journal_profile="installed",
            instance_id="00000000-0000-4000-8000-000000000501",
        ),
        pools=_NoDatabase(),
    )
    return OriginStore(store)  # type: ignore[arg-type]


def _derive(origins: OriginStore, sources: tuple[UUID, ...] = ()) -> None:
    origins.register_task_derivation(
        None,  # type: ignore[arg-type]
        uuid4(),
        uuid4(),
        b"{}",
        sources=sources,
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(hours=1),
        content_class="result",
    )


@pytest.mark.acceptance("A55", "A82")
def test_task_derivation_refuses_capture_enabled_store_before_any_database_use() -> None:
    with pytest.raises(ServiceFault) as refused:
        _derive(_capture_enabled_origins())
    assert refused.value.code == "task_derivation_capture_unavailable"
    assert refused.value.status == 409


@pytest.mark.acceptance("A82")
def test_invalid_task_sources_are_still_rejected_as_invalid_under_capture() -> None:
    duplicate = uuid4()
    with pytest.raises(ServiceFault) as refused:
        _derive(_capture_enabled_origins(), (duplicate, duplicate))
    assert (refused.value.code, refused.value.status) == ("invalid_request", 400)
