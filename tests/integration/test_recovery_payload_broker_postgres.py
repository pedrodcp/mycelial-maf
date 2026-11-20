"""Capture broker payloads before actual HTTPS effects and private result acknowledgement."""

from __future__ import annotations

import hashlib
import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from tests.integration.record_removal_fixtures import all_records, erase_captured_records
from tests.integration.test_broker_postgres import Environment
from tests.integration.test_broker_postgres import authority_environment as authority_environment
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_recovery_action_postgres import _action_request
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import action_as_producer, source_action_transport
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix

broker_environment = _broker_environment

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_BROKER_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed broker, actual HTTPS/membership, TLS PG and custody",
    ),
]


@pytest.mark.parametrize("authority_environment", ["payload_broker_loss"], indirect=True)
def test_action_and_actual_result_first_bounds_precede_ack_and_survive_source_loss(
    broker_environment: Environment,
) -> None:
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        with (
            source_profile(journal, base.agent_settings) as source,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network,
            source_action_transport(
                journal, e.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):
            content = str(uuid4())
            parameters = rfc8785.dumps({"amount": 1})
            registered = collection_call(
                journal,
                source,
                {
                    "operation": "register",
                    "principalId": str(UUID(int=301)),
                    "contentId": content,
                    "privateValue": parameters.decode(),
                    "classification": "internal",
                    "contentClass": "input",
                    "allowControl": True,
                    "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
                },
            )
            assert registered.get("readable") is True, registered
            reference = {
                "ownerAgentId": base.agent_settings.instance_id,
                "artifactId": content,
                "sha256": hashlib.sha256(parameters).hexdigest(),
            }
            with base.operator.begin() as connection:
                row = connection.execute(
                    text(
                        "SELECT record FROM payload.compatibility_broker_jobs "
                        "WHERE session_sha256=:sha"
                    ),
                    {"sha": hashlib.sha256(e.session.encode()).hexdigest()},
                ).scalar_one()
                row["allowedContentRefs"] = [reference]
                connection.execute(
                    text(
                        "UPDATE payload.compatibility_broker_jobs "
                        "SET record=CAST(:record AS jsonb) "
                        "WHERE session_sha256=:sha"
                    ),
                    {
                        "record": json.dumps(row),
                        "sha": hashlib.sha256(e.session.encode()).hexdigest(),
                    },
                )
            request = dict(request, parametersRef=reference, retainResult=True)
            actual = action_as_producer(journal, source, network, transport, request)
            assert actual.get("resultAvailable") is True, actual
            assert e.destination.effects == [{"amount": 1}]
            before = read_record_page(journal, after_sequence=0, limit=64)["records"]
            first = [
                r["record"]["data"]
                for r in before
                if r["record"]["data"].get("kind") == "first_retention_bound"
            ]
            assert {r["boundPlan"]["recordRef"]["recordKind"] for r in first} == {
                "broker_action",
                "broker_result",
            }
            assert action_as_producer(journal, source, network, transport, request) == actual
            assert e.destination.effects == [{"amount": 1}]
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == before
            assert '"amount"' not in json.dumps(before)
            from tools.restore_drill_fixture import RestoreDrillDatabase

            # Remove only this disposable fixture's non-database containers.
            for container in tuple(base.fixture.containers):
                if not container.startswith("mycelial-identity-pg-"):
                    base.fixture.docker("rm", "--force", "--volumes", container)
                    base.fixture.containers.remove(container)
            if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
                erase_captured_records(
                    journal,
                    source,
                    base.operator,
                    principal=str(UUID(int=301)),
                    expected={"broker_action"},
                )
                removed = [
                    entry["record"]["data"]
                    for entry in all_records(journal)
                    if entry["record"]["data"].get("kind") == "record_local_removed"
                    and entry["record"]["data"]["removalPlan"]["firstBoundPlan"]["recordRef"][
                        "recordKind"
                    ]
                    == "broker_action"
                ]
                assert len(removed) == 1 and len(removed[0]["parts"]) == 2
            base.operator.dispose()
            before = all_records(journal)
            RestoreDrillDatabase.destroy_database_volume(base.fixture)  # type: ignore[arg-type]
            assert read_restore_prefix(journal)["records"] == before
    finally:
        journal.close()
