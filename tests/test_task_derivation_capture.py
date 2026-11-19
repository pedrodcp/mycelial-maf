"""Validate task-derived registration inputs before any capture or database use.

Ticket 41, D6. With a journal profile configured, task derivation is captured;
the real capture path is exercised in
``tests/integration/test_recovery_task_derivation_postgres.py``. Malformed input
must still be rejected as invalid before custody or SQL is consulted.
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


@pytest.mark.acceptance("A82")
def test_invalid_task_sources_are_still_rejected_as_invalid_under_capture() -> None:
    duplicate = uuid4()
    with pytest.raises(ServiceFault) as refused:
        _derive(_capture_enabled_origins(), (duplicate, duplicate))
    assert (refused.value.code, refused.value.status) == ("invalid_request", 400)
