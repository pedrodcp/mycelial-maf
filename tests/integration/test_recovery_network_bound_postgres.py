"""Capture actual network copies after real original-owner HTTP claims and membership."""

from __future__ import annotations

import json
import os
import platform
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from sqlalchemy import text

from mycelial.capabilities import CapabilityDefinition
from tests.integration.record_removal_fixtures import erase_captured_records
from tools.authority_fixture import AuthorityFixture
from tools.directory_configuration_fixture import DirectoryConfiguration, configure_directory_source
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_network_configuration_fixture import (
    network_configuration_call,
    network_configuration_profile,
)
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed network copy, actual owner/issuer HTTP, and independent custody",
    ),
]


@dataclass
class _Environment:
    """Keep source authority, receiver SQL, and independent custody under separate ownership."""

    fixture: AuthorityFixture
    configuration: DirectoryConfiguration
    journal: RecoveryJournalFixture
    volume: str

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        return network_configuration_call(
            self.journal,
            self.volume,
            {
                "principalId": self.fixture.agent_principal_id,
                **request,
            },
        )

    def records(self) -> list[dict[str, Any]]:
        page = read_record_page(self.journal, after_sequence=0, limit=64)
        assert "records" in page, page
        return cast(list[dict[str, Any]], page["records"])

    def definition(self) -> tuple[dict[str, Any], str]:
        marker = "network-private-configuration-" + uuid4().hex
        body: dict[str, Any] = {
            "providerAgentId": self.fixture.agent_id,
            "name": "copy-" + uuid4().hex,
            "version": "1",
            "description": marker,
            "lastUpdatedAt": "2026-11-20T00:00:00Z",
            "decisionMetadataSchema": False,
            "inputSchema": False,
            "outputSchema": False,
            "supportedConstraints": False,
            "retrySafety": {"mode": "no_automatic_repeat"},
        }
        definition = CapabilityDefinition.from_body(rfc8785.dumps(body))
        self.configuration.register(definition)
        return {"commandId": str(uuid4()), "publication": dict(definition.publication())}, marker


@contextmanager
def _environment() -> Iterator[_Environment]:
    fixture = AuthorityFixture.start()
    assert isinstance(fixture, AuthorityFixture)
    configuration = None
    journal = None
    try:
        settings = fixture.provision_network()
        network = fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=15) as http:
            enrolled = fixture.agent_request(
                http,
                settings,
                "POST",
                "enrollment",
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.agent_id,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://agent.example.test/",
                },
            )
            assert enrolled.status_code == 202, enrolled.text
            with fixture.admin_login() as login:
                approved = fixture.admin_request(
                    http,
                    settings,
                    login,
                    "POST",
                    "membership/commands",
                    {
                        "commandId": str(uuid4()),
                        "agentId": fixture.agent_id,
                        "expectedRevision": 1,
                        "state": "approved",
                        "reasonCode": "network_copy_test",
                    },
                )
                assert approved.status_code == 200, approved.text
        configuration = configure_directory_source(
            fixture,
            settings,
            network,
            image=os.environ["MYCELIAL_SERVICE_IMAGE"],
        )
        journal = RecoveryJournalFixture.start(
            authority_id=settings.instance_id,
            authority_kind="network",
        )
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for source in registry["authorities"][0]["sources"]:
            source["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        journal.start_custodian()
        # The existing receiver service keeps real membership authority online.
        # It has no journal mount and cannot publish the actor's pending evidence.
        with network_configuration_profile(journal, configuration.network_settings) as volume:
            yield _Environment(fixture, configuration, journal, volume)
    finally:
        if configuration is not None:
            configuration.close()
        fixture.close()
        if journal is not None:
            journal.close()


def test_network_copy_first_clock_and_bounds_survive_actual_source_storage_loss() -> None:
    with _environment() as e:
        request, marker = e.definition()
        reference = request["publication"]["contractRef"]
        result = e.call({"request": request})
        assert result == {"published": True, "sha256": reference["sha256"]}
        before = e.records()
        assert e.call({"request": request}) == result
        assert e.records() == before
        assert e.call({"operation": "read", "reference": reference}) == {
            "readable": True,
            "sha256": reference["sha256"],
        }
        with e.configuration.network_operator.begin() as connection:
            plan, completion, row = connection.execute(
                text(
                    "SELECT c.bound_plan,c.completion,to_jsonb(r) "
                    "FROM control.recovery_retention_records c "
                    "JOIN control.network_configuration_retention r ON r.body_id=c.record_id"
                )
            ).one()
        assert datetime.fromisoformat(plan["collectedAt"]) == datetime.fromisoformat(
            row["collected_at"]
        )
        assert datetime.fromisoformat(plan["originalDeleteBy"]) == datetime.fromisoformat(
            row["original_delete_by"]
        )
        assert completion["contentSha256"] == reference["sha256"]
        assert datetime.fromisoformat(completion["effectiveDeleteBy"]) <= datetime.fromisoformat(
            row["source_original_delete_by"]
        )
        assert marker not in json.dumps(before)
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            before = erase_captured_records(
                e.journal,
                e.volume,
                e.configuration.network_operator,
                principal=e.fixture.agent_principal_id,
                expected={"network_configuration"},
            )
        e.configuration.close()
        # Destroy only owned disposable servers and the verified PostgreSQL data volume.
        for name in list(e.fixture.containers):
            if not name.startswith("mycelial-identity-pg-"):
                e.fixture.docker("rm", "--force", "--volumes", name)
                e.fixture.containers.remove(name)
        RestoreDrillDatabase.destroy_database_volume(cast(RestoreDrillDatabase, e.fixture))
        restored = read_restore_prefix(e.journal)
        assert "error" not in restored, restored
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def test_unpublished_network_copy_denies_read_and_exact_retry_publishes_same_first_bound() -> None:
    with _environment() as e:
        request, _marker = e.definition()
        reference = request["publication"]["contractRef"]
        assert e.call({"request": request, "interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        before = e.records()
        assert e.call({"operation": "read", "reference": reference}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        assert e.call({"request": request}).get("published") is True
        assert e.records()[:-1] == before
        assert (
            e.call({"operation": "read", "reference": reference, "omitProfile": True}).get("status")
            == 503
        )


def test_network_outage_sql_abort_and_publisher_quota_preserve_first_proposal() -> None:
    with _environment() as e:
        request, _marker = e.definition()
        reference = request["publication"]["contractRef"]
        e.journal.pause_custodian()
        try:
            assert e.call({"request": request}).get("status") == 503
        finally:
            e.journal.resume_custodian()
        with e.configuration.network_operator.begin() as connection:
            plan = connection.execute(
                text("SELECT bound_plan FROM control.recovery_retention_records")
            ).scalar_one()
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.capability_bodies")
                ).scalar_one()
                == 0
            )
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_network_bound_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_network_bound_fixture
                    BEFORE INSERT ON payload.capability_bodies
                    FOR EACH ROW EXECUTE FUNCTION control.abort_network_bound_fixture();
            """)
            )
        assert e.call({"request": request}).get("status") == 503
        with e.configuration.network_operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.capability_bodies")
                ).scalar_one()
                == 0
            )
            connection.execute(
                text("DROP TRIGGER abort_network_bound_fixture ON payload.capability_bodies")
            )
        assert e.call({"request": request}) == {"published": True, "sha256": reference["sha256"]}
        assert e.records()[-1]["record"]["data"]["boundPlan"] == plan
        another, _marker = e.definition()
        with e.configuration.network_operator.begin() as connection:
            # Leave enough space for the existing command fence, but not its
            # first-record reservation. Global source space remains available.
            connection.execute(
                text(
                    "UPDATE control.publication_usage SET control_bytes=4193280 "
                    "WHERE principal_id=:id"
                ),
                {"id": UUID(e.fixture.agent_principal_id)},
            )
        refused = e.call({"request": another})
        assert refused.get("status") in {429, 503}, refused


def test_network_expiry_denies_during_custody_outage_and_profile_omission() -> None:
    import time

    with _environment() as e:
        request, _marker = e.definition()
        reference = request["publication"]["contractRef"]
        assert e.call({"request": request}).get("published") is True
        before = e.records()
        with e.configuration.network_operator.begin() as connection:
            first, original = connection.execute(
                text(
                    "SELECT collected_at,original_delete_by FROM "
                    "control.network_configuration_retention"
                )
            ).one()
            connection.execute(
                text("UPDATE control.retention_policy SET configuration_seconds=1 WHERE singleton")
            )
        remaining = (first + timedelta(seconds=1) - datetime.now(UTC)).total_seconds()
        if remaining > 0:
            time.sleep(remaining + 0.02)
        e.journal.pause_custodian()
        try:
            assert (
                e.call({"operation": "read", "reference": reference, "omitProfile": True}).get(
                    "status"
                )
                == 410
            )
            assert e.call({"request": request, "omitProfile": True}).get("status") == 410
        finally:
            e.journal.resume_custodian()
        assert e.records() == before
        with e.configuration.network_operator.begin() as connection:
            assert connection.execute(
                text(
                    "SELECT collected_at,original_delete_by FROM "
                    "control.network_configuration_retention"
                )
            ).one() == (first, original)


def test_concurrent_network_publications_share_first_clock_and_actual_copy() -> None:
    from concurrent.futures import ThreadPoolExecutor

    with _environment() as e:
        request, _marker = e.definition()
        other = {**request, "commandId": str(uuid4())}
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(e.call, [{"request": request}, {"request": other}]))
        assert all(result.get("published") for result in results), results
        with e.configuration.network_operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.capability_bodies")
                ).scalar_one()
                == 1
            )
            plan = connection.execute(
                text("SELECT bound_plan FROM control.recovery_retention_records")
            ).scalar_one()
        completions = [
            entry["record"]["data"]
            for entry in e.records()
            if entry["record"]["data"].get("kind") == "first_retention_bound"
        ]
        assert len(completions) == 1
        assert completions[0]["boundPlan"] == plan


def test_network_backup_metadata_rejects_forged_publication_before_private_key_reads(
    tmp_path: Path,
) -> None:
    import secrets

    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.network_backup_source import NetworkBackupSource
    from mycelial.services.settings import ServiceFault
    from tools.identity_fixture import write_private

    with _environment() as e:
        request, _marker = e.definition()
        assert e.call({"request": request, "interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        principal = uuid4()
        with e.configuration.network_operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO "
                    "control.principals(principal_id,issuer,subject,client_id,kind,scopes,"
                    "enabled,network_id) VALUES(:id,:issuer,'backup-guard','backup-guard',"
                    "'network_service',ARRAY['network:configuration:claim'],true,:network)"
                ),
                {
                    "id": principal,
                    "issuer": e.fixture.issuer,
                    "network": UUID(e.configuration.network_settings.network_id),
                },
            )
            connection.execute(
                text(
                    "UPDATE control.recovery_retention_records SET "
                    "terminal_receipt=intent_receipt || "
                    "jsonb_build_object('phase','commit','sequence',"
                    "(intent_receipt->>'sequence')::bigint+1,'signature','')"
                )
            )
        password = tmp_path / "network-export.password"
        write_private(password, secrets.token_urlsafe(32))
        settings = e.configuration.network_settings
        exporter = settings.database.model_copy(
            update={
                "role": "network_capture_export_" + uuid4().hex[:16],
                "password_file": str(password),
            }
        )
        provision_backup_exporter(
            e.fixture.operator_settings().model_copy(update={"name": exporter.name}),
            exporter,
        )
        profile = tmp_path / "backup-profile.json"
        missing_assertion, missing_proof = (
            tmp_path / "absent-assertion.json",
            tmp_path / "absent-proof.json",
        )
        write_private(
            profile,
            json.dumps(
                {
                    "version": 1,
                    "networkId": settings.network_id,
                    "principalId": str(principal),
                    "issuer": e.fixture.issuer,
                    "clientId": "backup-guard",
                    "tokenEndpoint": e.fixture.issuer + "/protocol/openid-connect/token",
                    "assertionKeyFile": str(missing_assertion),
                    "proofKeyFile": str(missing_proof),
                    "caFile": str(e.fixture.directory / "tls.crt"),
                }
            ),
        )
        registry = e.journal.read_registry()["authorities"][0]
        trust = tmp_path / "journal-trust.json"
        write_private(
            trust,
            json.dumps(
                {
                    "version": 1,
                    "socketPath": "/unused/journal.sock",
                    "custodianUid": 10002,
                    "authorityRef": registry["authorityRef"],
                    "streamId": registry["streamId"],
                    "epoch": registry["activeEpoch"],
                    "registryRevision": 1,
                    "serviceId": e.journal.producer_service_id,
                    "keyId": "journal-producer-1",
                    "signingKeyFile": "/unused/no-private-key",
                    "recordKeys": registry["recordKeys"],
                    "checkpointKeys": registry["checkpointKeys"],
                    "minimumCheckpointRevision": 0,
                    "minimumHeadSequence": 0,
                    "minimumHeadHash": "0" * 64,
                }
            ),
        )
        for public_profile, expected in (
            (None, "journal_profile_required"),
            (trust, "journal_identity_mismatch"),
        ):
            with NetworkBackupSource(
                exporter, profile_file=profile, recovery_journal_profile=public_profile
            ) as source:
                with pytest.raises(ServiceFault, match=expected):
                    source.plan(configuration_seconds=3600)
        assert not missing_assertion.exists() and not missing_proof.exists()


def test_owner_decrease_persists_before_custody_and_profile_failure() -> None:
    with _environment() as e:
        request, _marker = e.definition()
        reference = request["publication"]["contractRef"]
        assert e.call({"request": request}).get("published") is True
        before = e.records()
        with e.configuration.network_operator.begin() as connection:
            first, original = connection.execute(
                text(
                    "SELECT collected_at,original_delete_by FROM "
                    "control.network_configuration_retention"
                )
            ).one()
        with e.configuration.source_operator.begin() as connection:
            source_first = connection.execute(
                text(
                    "SELECT r.collected_at FROM control.configuration_retention r "
                    "JOIN control.definitions d USING(body_id) WHERE d.name=:name "
                    "AND d.version=:version"
                ),
                reference,
            ).scalar_one()
            shortened = source_first + timedelta(seconds=1)
            connection.execute(
                text(
                    "UPDATE control.configuration_retention r SET effective_delete_by=:until "
                    "FROM control.definitions d WHERE d.body_id=r.body_id AND d.name=:name "
                    "AND d.version=:version"
                ),
                {**reference, "until": shortened},
            )
        assert datetime.now(UTC) >= shortened
        e.journal.pause_custodian()
        try:
            result = e.call({"request": request, "omitProfile": True})
            assert result.get("status") == 410, result
        finally:
            e.journal.resume_custodian()
        with e.configuration.network_operator.begin() as connection:
            row = connection.execute(
                text(
                    "SELECT collected_at,original_delete_by,effective_delete_by "
                    "FROM control.network_configuration_retention"
                )
            ).one()
        assert row[0:2] == (first, original)
        assert row[2] <= shortened
        assert e.records() == before
