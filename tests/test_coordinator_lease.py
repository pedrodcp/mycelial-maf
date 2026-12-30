"""Keep a new lease usable when an older check fails during its acquisition."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services import coordinator as coordinator_module
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.settings import ServiceFault


@pytest.mark.parametrize("acquired_meanwhile", [True, False])
def test_failed_check_ends_only_the_lease_that_it_read(
    monkeypatch: pytest.MonkeyPatch, acquired_meanwhile: bool
) -> None:
    delivery = SimpleNamespace(store=SimpleNamespace(settings=object()))
    coordinator = DeliveryCoordinator(cast(Any, delivery), compatibility_only=True)
    coordinator._valid_until = time.monotonic() + 60
    new_holder = uuid4()

    monkeypatch.setattr(
        coordinator_module,
        "acquire_captured",
        lambda *_: (5, new_holder, time.monotonic()),
    )
    delivery.store.settings = SimpleNamespace(recovery_journal_profile="profile")

    def refuse(*_: object) -> int:
        # The database already has the new generation, so the old one is not live.
        if acquired_meanwhile:
            assert coordinator.acquire()
        raise ServiceFault("coordinator_fenced")

    monkeypatch.setattr(coordinator_module, "require_published_lease", refuse)
    with pytest.raises(ServiceFault, match="coordinator_fenced"):
        coordinator._require_live_lease(cast(Any, object()))

    monkeypatch.setattr(coordinator_module, "require_published_lease", lambda *values: values[-1])
    if acquired_meanwhile:
        assert (coordinator.holder, coordinator.generation) == (new_holder, 5)
        assert coordinator._require_live_lease(cast(Any, object())) == 5
    else:
        with pytest.raises(ServiceFault, match="coordinator_fenced"):
            coordinator._require_live_lease(cast(Any, object()))
