"""Read contiguous independent signed evidence through bounded public SDK pages."""

from __future__ import annotations

import hashlib
import os
import platform
from itertools import pairwise
from typing import Any
from uuid import uuid4

import pytest
import rfc8785

from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_JOURNAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed journal SDK and genuine distinct-UID custody",
    ),
]


def test_reader_resumes_bounded_signed_record_pages_after_custodian_restart() -> None:
    """Reader identity gets verified chain DTOs; invalid limits/peer identity are denied."""
    journal = RecoveryJournalFixture.start()
    try:
        journal.start_custodian()
        transaction = str(uuid4())
        transition: dict[str, Any] = {
            "kind": "coordinator_fenced",
            "beforeGeneration": 0,
            "afterGeneration": 1,
            "holderId": str(uuid4()),
        }
        binding = hashlib.sha256(rfc8785.dumps(transition)).hexdigest()
        intent = journal.sdk(
            "reserve",
            request={
                "transactionId": transaction,
                "bindingSha256": binding,
                "scopes": ["fencing"],
                "entities": [{"family": "coordinator", "id": journal.authority_id}],
            },
        )
        committed = journal.sdk(
            "commit", receipt=intent, capsule={**transition, "intentHash": intent["recordHash"]}
        )
        first = read_record_page(journal, after_sequence=0, limit=2)
        assert set(first) == {"records"}
        first_page = first["records"]
        assert len(first_page) == 2
        assert [item["record"]["sequence"] for item in first_page] == [1, 2]
        assert [item["record"]["phase"] for item in first_page] == ["epoch_open", "intent"]
        assert first_page[0]["record"]["previousHash"] == "0" * 64
        assert first_page[1]["recordHash"] == intent["recordHash"]
        journal.restart_custodian()
        resumed = read_record_page(journal, after_sequence=2, limit=2)
        assert set(resumed) == {"records"} and len(resumed["records"]) == 1
        records = first_page + resumed["records"]
        assert [item["record"]["sequence"] for item in records] == [1, 2, 3]
        assert records[2]["record"]["phase"] == "commit"
        assert records[2]["recordHash"] == committed["recordHash"]
        for previous, following in pairwise(records):
            assert following["record"]["previousHash"] == previous["recordHash"]
        for signed in records:
            assert set(signed) == {"record", "signature", "recordHash"}
            assert signed["signature"]
            assert signed["record"]["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
            assert signed["record"]["streamId"] == journal.stream_id
            assert signed["record"]["epoch"] == 1
        assert records[1]["record"]["transactionId"] == transaction
        assert records[2]["record"]["transactionId"] == transaction
        assert records[2]["record"]["data"] == {**transition, "intentHash": intent["recordHash"]}
        assert read_record_page(journal, after_sequence=3, limit=2) == {"records": []}
        assert read_record_page(journal, after_sequence=0, limit=65) == {
            "error": "journal_invalid_request"
        }
        assert read_record_page(journal, after_sequence=0, limit=2, role="intruder") == {
            "error": "journal_identity_mismatch"
        }
        assert journal.cannot_read_custody(role="reader")
    finally:
        journal.close()
