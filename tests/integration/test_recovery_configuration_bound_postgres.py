"""Exercise installed first configuration capture through real SQL and independent custody."""

from __future__ import annotations

import json
import os
import platform
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference, parse_policy_toml
from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_recovery_consent_postgres import _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FIRST_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed first-bound SDK, TLS PG, and distinct-UID custody",
    ),
]


def _registration(owner: str, agent: str) -> dict[str, Any]:
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(ownerId=owner, agentId=agent, name="private-configuration-" + uuid4().hex)
    return {"commandId": str(uuid4()), "kind": "policy", "body": body}


def _request(registration: dict[str, Any]) -> dict[str, Any]:
    return {"operation": "register_configuration", "registration": registration}


def test_first_configuration_clock_and_completion_survive_actual_source_loss() -> None:
    with _harness("first_configuration_loss") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        request = _request(registration)
        result = h.call(request)
        assert result.get("state") == "recorded", result
        before = h.records()
        assert h.call(request) == result
        assert h.records() == before
        reference = definition_reference(registration["body"])
        assert (
            h.call({"operation": "read_configuration", "definitionRef": reference}) == registration
        )
        with h.operator.begin() as connection:
            plan, collected, original = connection.execute(
                text(
                    "SELECT c.bound_plan,r.collected_at,r.original_delete_by "
                    "FROM control.recovery_retention_records c JOIN "
                    "control.configuration_retention r "
                    "ON r.body_id=c.record_id JOIN control.definitions d ON d.body_id=r.body_id "
                    "WHERE d.name=:name"
                ),
                reference,
            ).one()
        assert collected.isoformat().replace("+00:00", "Z") == plan["collectedAt"]
        assert original.isoformat().replace("+00:00", "Z") == plan["originalDeleteBy"]
        assert registration["body"]["name"] not in json.dumps(before)
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            before = erase_captured_records(
                h.journal,
                h.volume,
                h.operator,
                principal=str(h.principal),
                expected={"configuration_body", "command_result"},
            )
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert "error" not in restored, restored
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def _assert_planned_bounds_completed(
    before: list[dict[str, Any]], after: list[dict[str, Any]]
) -> None:
    """The retry adds only the terminals of the configuration and its command result."""
    assert after[: len(before)] == before
    planned = {
        entry["recordHash"]: entry["record"]["data"]["boundPlan"]
        for entry in before
        if entry["record"]["data"].get("kind") == "first_retention_bound_planned"
    }
    added = [entry["record"] for entry in after[len(before) :]]
    assert {record["data"]["kind"] for record in added} == {"first_retention_bound"}
    assert sorted(record["data"]["boundPlan"]["recordRef"]["recordKind"] for record in added) == [
        "command_result",
        "configuration_body",
    ]
    for record in added:
        assert planned[record["data"]["intentHash"]] == record["data"]["boundPlan"]


def test_unpublished_configuration_is_denied_until_exact_retry_publishes() -> None:
    with _harness("first_configuration_publication") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        request = _request(registration)
        assert h.call(request | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        before = h.records()
        assert h.call(
            {
                "operation": "read_configuration",
                "definitionRef": definition_reference(registration["body"]),
            }
        ) == {"error": "journal_capture_pending", "status": 503}
        assert h.call(request).get("state") == "recorded"
        _assert_planned_bounds_completed(before, h.records())
        assert h.call(request | {"omitProfile": True}) == {
            "error": "journal_profile_required",
            "status": 503,
        }


def test_sql_abort_and_conflicting_concurrency_keep_the_first_configuration_proposal() -> None:
    with _harness("first_configuration_abort") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        request = _request(registration)
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_configuration_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_configuration_fixture
                BEFORE INSERT ON payload.definition_bodies
                FOR EACH ROW EXECUTE FUNCTION control.abort_configuration_fixture();
            """)
            )
        assert h.call(request).get("status") == 503
        before = h.records()
        assert before[-1]["record"]["phase"] == "intent"
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.definitions WHERE name=:name"),
                    {"name": registration["body"]["name"]},
                ).scalar_one()
                == 0
            )
            connection.execute(
                text("DROP TRIGGER abort_configuration_fixture ON payload.definition_bodies")
            )
        changed = json.loads(json.dumps(registration))
        changed["body"]["version"] = registration["body"]["version"]
        changed["body"]["name"] = registration["body"]["name"]
        # A changed body keeps the same immutable name/version and cannot mint another clock.
        changed["body"]["agentId"] = str(uuid4())
        assert h.call(_request(changed)).get("status") in {400, 403, 409}
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(h.call, [request, request]))
        assert all(result.get("state") == "recorded" for result in results), results
        assert results[0] == results[1]
        _assert_planned_bounds_completed(before, h.records())


def test_custody_outage_and_control_quota_deny_new_configuration_without_body() -> None:
    with _harness("first_configuration_outage") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        request = _request(registration)
        h.journal.pause_custodian()
        try:
            assert h.call(request).get("status") == 503
        finally:
            h.journal.resume_custodian()
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT 1 FROM control.definitions WHERE name=:name"),
                    {"name": registration["body"]["name"]},
                ).scalar_one_or_none()
                is None
            )
            first = connection.execute(
                text(
                    "SELECT bound_plan FROM control.recovery_retention_records WHERE "
                    "bound_plan#>>'{recordRef,recordKind}'='configuration_body' ORDER BY "
                    "bound_plan->>'collectedAt' DESC LIMIT 1"
                )
            ).scalar_one()
        assert h.call(request).get("state") == "recorded"
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT bound_plan FROM control.recovery_retention_records WHERE "
                        "record_id=CAST(:id AS uuid)"
                    ),
                    {"id": first["recordRef"]["recordId"]},
                ).scalar_one()
                == first
            )
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
            )
        another = _registration(str(h.settings.owner_id), h.settings.instance_id)
        refused = h.call(_request(another))
        assert refused.get("status") in {429, 503}, refused
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT 1 FROM control.definitions WHERE name=:name"),
                    {"name": another["body"]["name"]},
                ).scalar_one_or_none()
                is None
            )


@pytest.mark.parametrize("forged", [False, True])
def test_backup_export_requires_actual_configuration_publication(
    tmp_path: Path,
    forged: bool,
) -> None:
    import secrets

    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from tools.identity_fixture import write_private
    from tools.recovery_capture_fixture import source_profile
    from tools.recovery_collection_fixture import collection_call

    with _harness("first_configuration_export") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        request = _request(registration)
        assert h.call(request | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        password = tmp_path / "export.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = h.settings.database.model_copy(
            update={
                "role": "capture_export_" + uuid4().hex[:20],
                "password_file": str(password),
            }
        )
        provision_backup_exporter(
            h.source.operator_settings().model_copy(update={"name": exporter.name}),
            exporter,
        )
        with h.operator.begin() as connection:
            identifier = connection.execute(
                text("SELECT body_id FROM control.definitions WHERE name=:name"),
                {"name": registration["body"]["name"]},
            ).scalar_one()
        if forged:
            assert h.call(
                {"operation": "corruptFirstBoundPublicationMarker", "recordId": str(identifier)}
            ) == {"corrupted": True}
            assert h.call(request).get("status") == 403
        with source_profile(
            h.journal, h.settings.model_copy(update={"database": exporter})
        ) as volume:

            def exported(**options: Any) -> dict[str, Any]:
                return collection_call(
                    h.journal,
                    volume,
                    {
                        "operation": "export_configuration",
                        "principalId": str(h.principal),
                        **options,
                    },
                )

            before = exported()
            if forged:
                assert before.get("status") == 403, before
            else:
                assert "error" not in before, before
                assert registration["body"]["name"] not in before["names"]
                assert h.call(request).get("state") == "recorded"
                after = exported()
                assert registration["body"]["name"] in after.get("names", []), after
                assert exported(omitProfile=True).get("status") == 503


def test_collection_enrollment_prevents_first_configuration_profile_omission() -> None:
    with _harness("first_configuration_other_profile", captured_policy=False) as h:
        h.original()
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        result = h.call(_request(registration) | {"omitProfile": True})
        assert result == {"error": "journal_profile_required", "status": 503}
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT 1 FROM control.definitions WHERE name=:name"),
                    {"name": registration["body"]["name"]},
                ).scalar_one_or_none()
                is None
            )
        assert h.call(_request(registration)).get("state") == "recorded"


def test_metadata_only_backup_expiry_needs_no_live_capture_profile(tmp_path: Path) -> None:
    import secrets
    from datetime import UTC, datetime, timedelta

    from mycelial.services.backup_configuration import current_configuration_deadline
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.backup_settings import BackupSettings
    from tools.identity_fixture import write_private

    with _harness("first_configuration_backup_expiry") as h:
        registration = _registration(str(h.settings.owner_id), h.settings.instance_id)
        assert h.call(_request(registration)).get("state") == "recorded"
        password = tmp_path / "expiry-export.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = h.settings.database.model_copy(
            update={
                "role": "expiry_export_" + uuid4().hex[:20],
                "password_file": str(password),
            }
        )
        provision_backup_exporter(
            h.source.operator_settings().model_copy(update={"name": exporter.name}),
            exporter,
        )
        with h.operator.begin() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT r.* FROM control.configuration_retention r "
                        "JOIN control.definitions d "
                        "USING(body_id) WHERE d.name=:name"
                    ),
                    {"name": registration["body"]["name"]},
                )
                .mappings()
                .one()
            )
            shortened = row["collected_at"] + timedelta(milliseconds=1)
            connection.execute(
                text(
                    "UPDATE control.configuration_retention SET effective_delete_by=:until "
                    "WHERE body_id=:id"
                ),
                {"until": shortened, "id": row["body_id"]},
            )
        first, original = row["collected_at"], row["original_delete_by"]
        reference = definition_reference(registration["body"])
        binding = {
            "bodyId": str(row["body_id"]),
            "kind": "policy",
            **reference,
            "authorityRef": {"kind": "agent", "id": h.settings.instance_id},
            "firstCollectedAt": first.isoformat(),
            "originalCollectedAt": first.isoformat(),
            "originalDeleteBy": original.isoformat(),
            "deleteBy": original.isoformat(),
        }
        settings = BackupSettings(
            version=1,
            directory=str(tmp_path / "archives"),
            authority_kind="agent",
            authority_id=h.settings.instance_id,
            trusted_signers_file=str(tmp_path / "trust.json"),
            configuration_database=exporter,
            configuration_retention_seconds=3600,
        )
        assert (
            current_configuration_deadline(
                settings,
                [binding],
                created=first,
                expires=original,
                now=datetime.now(UTC),
                allow_expired=True,
            )
            == shortened
        )
