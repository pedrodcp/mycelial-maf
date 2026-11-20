"""Observe actual SQL cleanup and independent fixed-record removal custody."""

from __future__ import annotations

import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_record_bound_postgres import _command
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed cleanup SDK, TLS PostgreSQL, and independent custody",
    ),
]


def _removals(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        entry for entry in records if entry["record"]["data"].get("kind") == "record_local_removed"
    ]


@pytest.mark.parametrize("safety", [False, True])
def test_actual_command_erasure_survives_full_quota_outage_and_source_loss(safety: bool) -> None:
    with _harness("record_removal_full", captured_policy=False) as h:
        request = _command(safety=safety)
        assert h.call(request) == {"value": request["privateValue"]}
        before = h.records()
        with h.operator.begin() as connection:
            first = connection.execute(
                text(
                    "SELECT bound_plan,completion,removal_intent_receipt "
                    "FROM control.recovery_retention_records"
                )
            ).one()
            assert first.removal_intent_receipt is not None
            connection.execute(
                text(
                    "UPDATE control.commands SET history_delete_by="
                    "recorded_at+interval '1 second' WHERE command_id=CAST(:id AS uuid)"
                ),
                {"id": request["command"]["commandId"]},
            )
            connection.execute(text("UPDATE control.storage_usage SET control_bytes=134217728"))
        time.sleep(1.1)
        h.journal.pause_custodian()
        try:
            # Cleanup must finish while custody is unavailable and quota is full.
            assert h.call({"operation": "poll_record_retention"}).get("status") == 503
        finally:
            h.journal.resume_custodian()
        table = "payload.safety_command_results" if safety else "payload.command_results"
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(f"SELECT count(*) FROM {table} WHERE result_id=CAST(:id AS uuid)"),  # noqa: S608 - fixed fixture catalogue
                    {"id": first.bound_plan["recordRef"]["recordId"]},
                ).scalar_one()
                == 0
            )
            progress = connection.execute(
                text(
                    "SELECT removal_progress,removal_gap,removal_terminal_receipt "
                    "FROM control.recovery_retention_records"
                )
            ).one()
            assert progress.removal_progress is not None
            assert progress.removal_gap is False
            assert progress.removal_terminal_receipt is None
            assert (
                connection.execute(
                    text("SELECT capture_gap FROM control.retention_health")
                ).scalar_one()
                is False
            )
            assert (
                connection.execute(
                    text("SELECT control_bytes FROM control.storage_usage")
                ).scalar_one()
                == 134217728
            )
        assert h.records() == before
        assert h.call(
            {
                "operation": "publish_record_removals",
                "interruptBeforeTerminal": True,
                "interruptKind": "record_local_removed",
            }
        ) == {"interruptedBeforeTerminal": True}
        assert h.call(
            {"operation": "publish_record_removals", "interruptAfterRemovalTerminal": True}
        ) == {"interruptedAfterRemovalTerminal": True}
        assert len(_removals(h.records())) == 1
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT removal_terminal_receipt FROM control.recovery_retention_records")
                ).scalar_one()
                is None
            )
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(h.call, [{"operation": "publish_record_removals"}] * 2))
        assert results == [{"pending": False}] * 2
        after = h.records()
        removed = _removals(after)
        assert len(removed) == 1
        capsule = removed[0]["record"]["data"]
        assert capsule["parts"][0]["firstBound"] == first.completion
        assert capsule["removalPlan"]["firstBoundPlan"] == first.bound_plan
        assert request["privateValue"] not in json.dumps(after)
        assert h.call({"operation": "publish_record_removals"}) == {"pending": False}
        assert h.records() == after
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert restored["records"] == after
        assert restored["checkpoint"]["coverageScopes"] == []


def test_cleanup_sql_abort_rolls_back_body_progress_and_payload_accounting() -> None:
    with _harness("record_removal_abort", captured_policy=False) as h:
        assert h.call({"operation": "record_removal_privileges"}) == {
            "progress": False,
            "admission": False,
            "proof": False,
            "body": False,
        }
        request = _command()
        assert h.call(request) == {"value": request["privateValue"]}
        with h.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.commands SET history_delete_by="
                    "recorded_at+interval '1 second' WHERE command_id=CAST(:id AS uuid)"
                ),
                {"id": request["command"]["commandId"]},
            )
            before = connection.execute(
                text("SELECT payload_bytes FROM control.storage_usage")
            ).scalar_one()
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_removal_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    IF NEW.removal_progress IS NOT NULL THEN
                        RAISE EXCEPTION 'fixture_abort';
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER abort_removal_fixture BEFORE UPDATE
                    ON control.recovery_retention_records FOR EACH ROW
                    EXECUTE FUNCTION control.abort_removal_fixture();
            """)
            )
        time.sleep(1.1)
        assert h.call({"operation": "poll_record_retention"}).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM payload.command_results WHERE result_id="
                        "(SELECT result_id FROM control.commands "
                        "WHERE command_id=CAST(:id AS uuid))"
                    ),
                    {"id": request["command"]["commandId"]},
                ).scalar_one()
                == 1
            )
            assert (
                connection.execute(
                    text("SELECT removal_progress FROM control.recovery_retention_records")
                ).scalar_one()
                is None
            )
            assert (
                connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage")
                ).scalar_one()
                == before
            )
            connection.execute(
                text("DROP TRIGGER abort_removal_fixture ON control.recovery_retention_records")
            )
        assert h.call({"operation": "poll_record_retention"}).get("status") == 503
        assert h.call({"operation": "publish_record_removals"}) == {"pending": False}
        assert len(_removals(h.records())) == 1


def test_legacy_erasure_records_a_permanent_gap_without_late_intent() -> None:
    with _harness("record_removal_legacy", captured_policy=False) as h:
        request = _command()
        assert h.call(request) == {"value": request["privateValue"]}
        before = h.records()
        with h.operator.begin() as connection:
            # The fixture policy setup has two actual legacy command results.
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.command_results")
                ).scalar_one()
                == 3
            )
            connection.execute(text("UPDATE control.retention_policy SET history_seconds=1"))
            connection.execute(text("UPDATE control.storage_usage SET control_bytes=134217728"))
        time.sleep(1.1)
        assert (
            h.call({"operation": "poll_record_retention", "omitProfile": True}).get("status") == 503
        )
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.command_results")
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT capture_gap FROM control.retention_health")
                ).scalar_one()
                is True
            )
            # No missing legacy first clock, intent, or control proof is invented.
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.recovery_retention_records")
                ).scalar_one()
                == 1
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.retention_removals")
                ).scalar_one()
                == 1
            )
        assert h.records() == before
        assert h.call({"operation": "publish_record_removals"}) == {"pending": True}
        after = h.records()
        assert len(_removals(after)) == 1
        assert len(after) == len(before) + 1  # Actual captured owner only; no late intents.
        denied = _command()
        with h.operator.begin() as connection:
            denied["command"]["expectedRevision"] = connection.execute(
                text("SELECT cleaned FROM control.retention_health")
            ).scalar_one()
        assert h.call(denied).get("status") == 503
        assert h.records() == after


def test_validation_erasure_does_not_refund_other_payloads() -> None:
    from tests.integration.test_recovery_payload_bound_postgres import _request

    with _harness("record_removal_validation") as h:
        request = _request(h, "validation")
        assert "error" not in h.call(request)
        with h.operator.begin() as connection:
            before = connection.execute(
                text("SELECT payload_bytes FROM control.storage_usage")
            ).scalar_one()
            connection.execute(text("UPDATE control.retention_policy SET result_seconds=1"))
        time.sleep(1.1)
        assert h.call({"operation": "poll_record_retention"}).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.result_validations")
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage")
                ).scalar_one()
                == before
            )
            progress = connection.execute(
                text(
                    "SELECT removal_progress FROM control.recovery_retention_records "
                    "WHERE record_kind='validation'"
                )
            ).scalar_one()
            assert progress["bytesRemoved"] == 0
        assert h.call(
            {"operation": "read", "contentId": request["contentId"], "privateValue": "42"}
        ) == {"readable": True}
        assert h.call({"operation": "publish_record_removals"}) == {"pending": False}
