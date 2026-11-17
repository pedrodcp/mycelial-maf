"""Bound pre-authentication fragmented frames so unrelated custody stays available."""

from __future__ import annotations

import os
import platform
import secrets
from typing import Literal

import pytest

from tools.recovery_journal_fixture import RecoveryJournalFixture

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_JOURNAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual distinct-UID Unix-socket custody",
    ),
]


@pytest.mark.parametrize("part", ["header", "body"])
def test_fragmented_request_has_one_total_deadline_and_reader_can_continue(
    part: Literal["header", "body"],
) -> None:
    journal = RecoveryJournalFixture.start()
    try:
        journal.start_custodian()
        before = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        result = journal.fragmented_frame_probe(part)
        assert result["released"] is True, "slow frame exceeded custody's total request budget"
        assert result["seconds"] < 6.5, result
        # An actual signed reader succeeds after the malformed peer. Neither an
        # unauthenticated fragment nor its timeout can advance the journal head.
        checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert checkpoint["headSequence"] == before["headSequence"]
        assert checkpoint["headHash"] == before["headHash"]
        assert checkpoint["coverageScopes"] == []
    finally:
        journal.close()
