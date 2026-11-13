"""Read installed journal record pages under genuine, explicitly selected fixture UIDs."""

from __future__ import annotations

import json
from typing import Any, Literal

from tools.recovery_journal_fixture import (
    INTRUDER_UID,
    PRODUCER_UID,
    READER_UID,
    RecoveryJournalFixture,
)

_READ = """
import json,sys
from pathlib import Path
from mycelial.services.recovery_journal import JournalClient,SignedRecord
from mycelial.services.settings import ServiceFault
try:
    with JournalClient(Path(sys.argv[1])) as client:
        records=list(client.iter_records(after_sequence=int(sys.argv[2]),limit=int(sys.argv[3])))
        assert all(isinstance(record,SignedRecord) for record in records)
        print(json.dumps({'records':[record.model_dump(mode='json') for record in records]}))
except ServiceFault as error:
    print(json.dumps({'error':error.code}))
    raise SystemExit(7)
"""


def read_record_page(
    journal: RecoveryJournalFixture,
    *,
    after_sequence: int,
    limit: int,
    role: Literal["reader", "intruder"] = "reader",
) -> dict[str, Any]:
    """Call only the public SDK, never read custody files or a fixture SQL table."""
    uid = {"reader": READER_UID, "intruder": INTRUDER_UID}[role]
    result = journal._run(
        "exec",
        "--user",
        f"{uid}:{PRODUCER_UID}",
        journal.container,
        "python",
        "-I",
        "-c",
        _READ,
        f"/{role}/profile.json",
        str(after_sequence),
        str(limit),
        check=False,
    )
    if result.returncode not in {0, 7}:
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 1048576:
        raise RuntimeError("journal_records_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("journal_records_fixture_invalid_response")
    return value
