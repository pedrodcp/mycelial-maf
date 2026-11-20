"""Expire actual captured owners through the installed fixed cleanup SDK.

Call this only after each owning SDK has admitted its real body. The operator
sets stricter retention periods. Runtime cleanup and publication use the actual
source account, producer UID, profile, and independent custody service.
"""

from __future__ import annotations

import time
from typing import Any

from sqlalchemy import Engine, text

from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page


def all_records(journal: RecoveryJournalFixture) -> list[dict[str, Any]]:
    """Read bounded public pages, including prefixes longer than one page."""
    records: list[dict[str, Any]] = []
    after = 0
    for _ in range(32):
        page = read_record_page(journal, after_sequence=after, limit=64)["records"]
        records.extend(page)
        if not page:
            return records
        following = page[-1]["record"]["sequence"]
        if following <= after:
            raise AssertionError("record_removal_fixture_sequence_did_not_advance")
        after = following
    raise AssertionError("record_removal_fixture_record_limit")


def erase_captured_records(
    journal: RecoveryJournalFixture,
    volume: str,
    operator: Engine,
    *,
    principal: str,
    expected: set[str],
) -> list[dict[str, Any]]:
    """Observe actual source cleanup, signed removal, exact retry, and preserved first facts."""
    with operator.begin() as connection:
        first = {
            (row.record_kind, str(row.record_id)): row.completion
            for row in connection.execute(
                text(
                    "SELECT record_kind,record_id,completion "
                    "FROM control.recovery_retention_records "
                    "WHERE completion IS NOT NULL "
                    "AND record_kind NOT IN ('observation','broker_result') "
                    "AND (record_kind<>'task_input' OR record_key_sha256="
                    "encode(sha256(convert_to(to_jsonb(record_id::text)::text,'UTF8')),'hex'))"
                )
            )
        }
        assert expected <= {kind for kind, _ in first}, first
        connection.execute(
            text(
                "UPDATE control.retention_policy SET input_seconds=1,result_seconds=1,"
                "knowledge_seconds=1,history_seconds=1,configuration_seconds="
                "CASE WHEN configuration_seconds IS NULL THEN NULL ELSE 1 END"
            )
        )
    time.sleep(1.1)
    for _ in range(8):
        result = collection_call(
            journal, volume, {"operation": "poll_record_retention", "principalId": principal}
        )
        assert "error" not in result or result.get("status") == 503, result
        with operator.begin() as connection:
            remaining = connection.execute(
                text(
                    "SELECT record_kind,record_id FROM control.recovery_retention_records "
                    "WHERE completion IS NOT NULL AND removal_progress IS NULL "
                    "AND record_kind NOT IN ('observation','broker_result','event_configuration') "
                    "AND (record_kind<>'task_input' OR record_key_sha256="
                    "encode(sha256(convert_to(to_jsonb(record_id::text)::text,'UTF8')),'hex'))"
                )
            ).all()
        if not remaining:
            break
    assert not remaining, (remaining, result)
    for _ in range(8):
        result = collection_call(
            journal, volume, {"operation": "publish_record_removals", "principalId": principal}
        )
        assert "error" not in result or result.get("status") == 503, result
        with operator.begin() as connection:
            remaining = connection.execute(
                text(
                    "SELECT record_kind,record_id,removal_gap "
                    "FROM control.recovery_retention_records "
                    "WHERE removal_progress IS NOT NULL AND removal_terminal_receipt IS NULL "
                    "AND record_kind<>'event_configuration'"
                )
            ).all()
        if not remaining:
            break
    assert not remaining, remaining
    records = all_records(journal)
    removed = [
        entry["record"]["data"]
        for entry in records
        if entry["record"]["data"].get("kind") == "record_local_removed"
    ]
    kinds = {item["removalPlan"]["firstBoundPlan"]["recordRef"]["recordKind"] for item in removed}
    assert expected <= kinds, kinds
    eligible = {key for key in first if key[0] != "event_configuration"}
    observed = []
    for item in removed:
        ref = item["removalPlan"]["firstBoundPlan"]["recordRef"]
        key = (ref["recordKind"], ref["recordId"])
        if ref["recordKind"] != "event_configuration":
            observed.append(key)
        assert item["parts"][0]["firstBound"] == first[key]
    assert set(observed) == eligible, (eligible, observed)
    assert len(observed) == len(eligible), observed
    collection_call(
        journal, volume, {"operation": "publish_record_removals", "principalId": principal}
    )
    assert all_records(journal) == records
    return records
