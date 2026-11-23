"""Decision jobs keep independent session proof through the installed SDK (ticket 47 D1-D4).

A trusted fixture script runs the installed ``DecisionStore`` inside a source
container that holds the producer custody profile, against TLS PostgreSQL and
a separately running custodian. It evaluates a policy custom check, so D1
(``decision_prepared``) and D2 (``decision_closed``) are reserved before the
owning SQL and published before dispatch and before the consumer sees the
result. Faults are injected only at the custody boundary: losing custody at
the close degrades it to the mandatory D3 shape with a sticky gap (decision 8),
and losing it before the launch starts no process and commits no row.
"""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from tests.test_decisions import installed
from tools.recovery_capture_fixture import run_captured_source_sdk, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed SDK, TLS PostgreSQL and independent session custody",
    ),
]

_DECISION_SESSION_SDK = """
import json,os,sys
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from sqlalchemy import text
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import DatabasePools
from mycelial.services.decisions import DecisionStore
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.recovery_session_changes import SessionCapture
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.worker_catalog import WorkerCatalog

# Use the disposable container's bounded tmpfs for the genuine worker.
os.environ['TMPDIR']='/dev/shm'
value=json.load(sys.stdin)
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
if not value.get('setup'):
    settings=settings.model_copy(update={'recovery_journal_profile':'/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
policy=PolicyStore(store)
catalog=WorkerCatalog('/source/catalog.json')
def guard(connection,context):
    if context!=value['context']:
        raise ServiceFault('job_authority_unavailable',403)
try:
    if value.get('setup'):
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
            'harness','fresh')
        definitions=[('custom_handler',handler.registration)
            for handler in catalog.decisions.values()]
        for kind,body in [*definitions,('policy',value['setup'])]:
            policy.register(identity,rfc8785.dumps({'commandId':str(uuid4()),'kind':kind,'body':body}))
            policy.change(identity,rfc8785.dumps({'commandId':str(uuid4()),'expectedRevision':0,
                'kind':kind,'definitionRef':definition_reference(body),'command':'activate'}))
        print(json.dumps({'ready':True}))
    else:
        store.session.enroll()
        if value.get('fault')=='close_custody':
            prepare=SessionCapture.prepare
            def unavailable(client,operation,**fields):
                raise ServiceFault('journal_unavailable')
            def unavailable_close(capture,connection,operation,*args,**kwargs):
                # Custody is lost exactly at the close (decision 8) and stays
                # lost, so the degraded D3 close also finds it unavailable.
                if operation=='decision_closed':
                    JournalClient._rpc=unavailable
                return prepare(capture,connection,operation,*args,**kwargs)
            SessionCapture.prepare=unavailable_close
        if value.get('fault')=='launch_custody':
            def unavailable_launch(client,intent):
                raise ServiceFault('journal_unavailable')
            JournalClient.reserve_session_change=unavailable_launch
        runtime=DecisionStore(policy,catalog,guard)
        effect=runtime.evaluate_policy('share.input',{'/data/classification':'internal'},
            value['context'],datetime.fromisoformat(value['deadline'])).effect
        print(json.dumps({'effect':effect}))
finally:
    pools.close()
"""


def _start_session_custodian(journal: RecoveryJournalFixture) -> None:
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for source in registry["authorities"][0]["sources"]:
        source["scopes"] = ["session"] if source["role"] == "producer" else ["fencing", "session"]
    journal.replace_registry(registry)
    journal.start_custodian()


def _decision_rows(engine: Engine) -> list[dict[str, Any]]:
    """Observe committed decision rows, their relays and gaps for the assertions."""
    with engine.begin() as connection:
        rows = connection.execute(
            text("""
                SELECT d.job_id,d.occupied,d.outcome,d.worker_instance,d.session_sha256,
                    d.job->>'state' AS job_state,
                    d.session->>'state' AS session_state,d.session->>'revokedAt' AS revoked_at,
                    COALESCE((SELECT json_agg(json_build_object(
                        'operation',c.capsule->'plan'->>'operation',
                        'published',c.terminal_receipt IS NOT NULL,
                        'after',c.capsule->'after') ORDER BY c.ordinal)
                        FROM control.recovery_session_changes c
                        WHERE c.family='decision_jobs' AND c.subject=d.job_id),'[]') AS relays,
                    EXISTS(SELECT FROM control.recovery_session_gaps g
                        WHERE g.family='decision_jobs' AND g.subject=d.job_id) AS gapped
                FROM control.decision_jobs d ORDER BY d.job->>'createdAt'
            """)
        ).mappings()
        return [dict(row) for row in rows]


def test_decision_jobs_publish_launch_and_close_and_degrade_without_custody(
    tmp_path: Path,
) -> None:
    """D1/D2 normal publication, decision 8 degradation and a refused launch."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        _start_session_custodian(journal)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), uuid4()
        settings, migrator = source.provision(
            "decision_session", owner=owner.int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.principals SET principal_id=:id,
                        scopes=array_append(scopes,'owner:policy:manage') WHERE principal_id=:old
                """),
                {"id": principal, "old": UUID(int=301)},
            )
        worker = installed(tmp_path, "policy_check", "{'effect':'allow','reasonCode':'checked'}")
        registration = dict(worker.registration)
        registration["handlerRef"] = registration["handlerRef"] | {"name": "session-check"}
        registration["handlerRef"] = definition_reference(registration)
        files = {
            "check.py": worker.process.content().decode(),
            "catalog.json": json.dumps(
                {
                    "version": 1,
                    "handlers": [
                        {"registration": registration, "script": "/source/check.py", "adapters": []}
                    ],
                }
            ),
        }
        body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        body.update(
            ownerId=str(owner),
            agentId=settings.instance_id,
            name="decision-session",
            customChecks=[registration["handlerRef"]],
        )
        body["rules"][1]["effect"] = "allow"
        context = {
            "kind": "goal",
            "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
        }
        with source_profile(journal, settings, additional_files=files) as volume:
            assert run_captured_source_sdk(
                journal,
                volume,
                _DECISION_SESSION_SDK,
                content=json.dumps({"principalId": str(principal), "setup": body}),
            ) == {"ready": True}

            def evaluate(fault: str | None = None) -> dict[str, Any]:
                deadline = datetime.now(UTC) + timedelta(minutes=3)
                return run_captured_source_sdk(
                    journal,
                    volume,
                    _DECISION_SESSION_SDK,
                    content=json.dumps(
                        {"context": context, "deadline": deadline.isoformat(), "fault": fault}
                    ),
                )

            # N: D1 and D2 are both published before the result is used.
            assert evaluate() == {"effect": "allow"}
            [first] = _decision_rows(operator)
            assert [(relay["operation"], relay["published"]) for relay in first["relays"]] == [
                ("decision_prepared", True),
                ("decision_closed", True),
            ]
            assert not first["occupied"] and not first["gapped"]
            assert (first["job_state"], first["session_state"]) == ("stopped", "revoked")
            launch, close = first["relays"]
            assert launch["after"]["occupied"] and not close["after"]["occupied"]
            assert close["after"]["stopEvidence"]["state"] == "stopped"
            # Records carry digests only: no token verifier or instance string.
            recorded = json.dumps(first["relays"])
            assert first["worker_instance"] and first["worker_instance"] not in recorded
            assert first["session_sha256"] not in recorded
            records = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert [row["record"]["phase"] for row in records][-4:] == [
                "intent",
                "commit",
                "intent",
                "commit",
            ]

            # Decision 8: custody lost at the close keeps the slot and denies.
            assert evaluate("close_custody") == {"effect": "deny"}
            second = _decision_rows(operator)[1]
            assert [(relay["operation"], relay["published"]) for relay in second["relays"]] == [
                ("decision_prepared", True)
            ]
            assert second["occupied"] and second["gapped"]
            assert (second["job_state"], second["session_state"]) == ("lost", "revoked")
            assert second["revoked_at"] is not None

            # O for D1: without custody no row commits and no process starts.
            published = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert evaluate("launch_custody") == {"effect": "deny"}
            assert len(_decision_rows(operator)) == 2
            assert read_record_page(journal, after_sequence=1, limit=64)["records"] == published
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
