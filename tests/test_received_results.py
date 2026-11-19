"""Reject result transfers at the public receiver seam before any content is read."""

from types import SimpleNamespace

import pytest

from mycelial.services.settings import ServiceFault


def test_result_receiver_refuses_capture_enabled_stores_before_reading() -> None:
    from mycelial.services.received_results import ReceivedResults

    # Recovery configuration is an execution boundary; no database or stream may
    # be consulted when the corresponding capture implementation is unavailable.
    store = SimpleNamespace(
        settings=SimpleNamespace(
            recovery_journal_profile="installed", instance_id="00000000-0000-4000-8000-000000000501"
        )
    )
    receiver = ReceivedResults(store, None)  # type: ignore[arg-type]
    with pytest.raises(ServiceFault, match="received_capture_unavailable"):
        receiver.receive(None, None, max_bytes=3)  # type: ignore[arg-type]
