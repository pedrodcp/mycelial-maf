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
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tests.test_decisions import installed
from tools.recovery_capture_fixture import run_captured_source_sdk, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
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
from datetime import datetime,timedelta
from pathlib import Path
from types import SimpleNamespace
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
    if value.get('accounting'):
        # Captured check reuse (D5) exists only with accounting capture active.
        settings=settings.model_copy(
            update={'recovery_accounting_journal_profile':'/producer/profile.json'})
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
    elif value.get('reconcile'):
        # Only the launcher's answer is local; custody and the source are real.
        answer={'execution':'stopped','worker_instance':'rootless-container:decision-test'}
        runtime=DecisionStore(policy,catalog,guard)
        runtime.launcher=SimpleNamespace(call=lambda operation,request:answer)
        try:
            runtime.reconcile(UUID(value['reconcile']))
            print(json.dumps({'reconciled':True}))
        except ServiceFault as error:
            print(json.dumps({'refused':error.code}))
    else:
        store.session.enroll()
        if value.get('accounting'):
            store.accounting.enroll()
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
        deadline=datetime.fromisoformat(value['deadline'])
        effects=[]
        for _ in range(value.get('repeat',1)):
            effects.append(runtime.evaluate_policy('share.input',
                {'/data/classification':'internal'},value['context'],deadline).effect)
            if value.get('reclaim') and len(effects)==1:
                # One marker alone frees less than the reclaim costs, so close a second job.
                runtime.evaluate_policy('share.input',{'/data/classification':'internal'},
                    value['context'],deadline-timedelta(seconds=1))
                from mycelial.services import recovery_session_changes as sessions
                from mycelial.services.recovery_relay_reclaim import RelayReclaimer
                sessions.MIN_RECLAIM_RELAYS=1
                # The close goes first; the launch goes when its marker is there.
                for _ in range(2):
                    RelayReclaimer(store,[sessions.SessionRelays(store.session)]).reclaim_due()
        print(json.dumps({'effect':effects[0]} if 'repeat' not in value else {'effects':effects}))
finally:
    pools.close()
"""


def _start_session_custodian(
    journal: RecoveryJournalFixture, scopes: tuple[str, ...] = ("session",)
) -> None:
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for source in registry["authorities"][0]["sources"]:
        # The registry requires each scope list to be sorted and unique.
        source["scopes"] = sorted(
            set(scopes) if source["role"] == "producer" else {"fencing", *scopes}
        )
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


@dataclass
class CapturedDecisions:
    """One installed source with an activated custom policy check and its custody."""

    journal: RecoveryJournalFixture
    operator: Engine
    administrator: Engine
    volume: str
    context: dict[str, Any]

    def evaluate(self, **payload: Any) -> dict[str, Any]:
        """Run the installed DecisionStore once in a fresh source process."""
        payload.setdefault("deadline", (datetime.now(UTC) + timedelta(minutes=3)).isoformat())
        return run_captured_source_sdk(
            self.journal,
            self.volume,
            _DECISION_SESSION_SDK,
            content=json.dumps({"context": self.context, **payload}),
        )


@contextmanager
def captured_decisions(
    tmp_path: Path, scopes: tuple[str, ...] = ("session",)
) -> Iterator[CapturedDecisions]:
    """Provision TLS PostgreSQL, custody with ``scopes`` and an activated policy check."""
    journal = RecoveryJournalFixture.start()
    source = operator = administrator = None
    try:
        _start_session_custodian(journal, scopes)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), uuid4()
        settings, migrator = source.provision(
            "decision_session", owner=owner.int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        administrator = create_pool(
            source.operator_settings().model_copy(update={"name": migrator.name}), 1, control=False
        )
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
            yield CapturedDecisions(journal, operator, administrator, volume, context)
    finally:
        for pool in (operator, administrator):
            if pool is not None:
                pool.dispose()
        if source is not None:
            source.close()
        journal.close()


def _a_closed_gap_frees_the_slot_only_with_a_signed_stop(
    decisions: CapturedDecisions, job: UUID
) -> None:
    """Close the real gap as the operator of a planned stop, then reconcile the stop."""
    refused = {"refused": "journal_capture_pending"}
    assert decisions.evaluate(reconcile=str(job)) == refused
    with decisions.administrator.begin() as connection:
        signed = closable_gaps(connection)
        assert signed is not None and signed.count == 1
        connection.execute(text("SET LOCAL session_replication_role='replica'"))
        close_gaps(connection, signed)
    lost = _decision_rows(decisions.operator)[1]
    assert not lost["gapped"] and lost["occupied"] and lost["job_state"] == "lost"
    assert decisions.evaluate(reconcile=str(job)) == {"reconciled": True}
    stopped = _decision_rows(decisions.operator)[1]
    assert not stopped["occupied"] and stopped["job_state"] == "stopped"
    assert [(relay["operation"], relay["published"]) for relay in stopped["relays"]] == [
        ("decision_prepared", True),
        ("decision_reconciled", True),
    ]


def test_decision_jobs_publish_launch_and_close_and_degrade_without_custody(
    tmp_path: Path,
) -> None:
    """D1/D2 normal publication, decision 8 degradation and a refused launch."""
    with captured_decisions(tmp_path) as decisions:
        journal, operator = decisions.journal, decisions.operator
        # N: D1 and D2 are both published before the result is used.
        assert decisions.evaluate() == {"effect": "allow"}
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
        records = all_records(journal)
        assert [row["record"]["phase"] for row in records][-4:] == [
            "intent",
            "commit",
            "intent",
            "commit",
        ]

        # Decision 8: custody lost at the close keeps the slot and denies.
        assert decisions.evaluate(fault="close_custody") == {"effect": "deny"}
        second = _decision_rows(operator)[1]
        assert [(relay["operation"], relay["published"]) for relay in second["relays"]] == [
            ("decision_prepared", True)
        ]
        assert second["occupied"] and second["gapped"]
        assert (second["job_state"], second["session_state"]) == ("lost", "revoked")
        assert second["revoked_at"] is not None

        _a_closed_gap_frees_the_slot_only_with_a_signed_stop(decisions, second["job_id"])

        # O for D1: without custody no row commits and no process starts.
        published = all_records(journal)
        assert decisions.evaluate(fault="launch_custody") == {"effect": "deny"}
        assert len(_decision_rows(operator)) == 2
        assert all_records(journal) == published


def test_a_published_decision_close_is_reused_only_by_its_live_runtime(
    tmp_path: Path,
) -> None:
    """D5 N, with D1 R: reuse needs the published close and the live retained result.

    Captured check reuse exists only while accounting capture is active, so
    this source enrolls both the accounting and the session scopes.
    """
    with captured_decisions(tmp_path, ("accounting", "session")) as decisions:
        journal, operator = decisions.journal, decisions.operator
        deadline = (datetime.now(UTC) + timedelta(minutes=3)).isoformat()
        # One process, the same exact check twice: one decision job, one result.
        assert decisions.evaluate(accounting=True, repeat=2, deadline=deadline) == {
            "effects": ["allow", "allow"]
        }
        [job] = _decision_rows(operator)
        assert [(relay["operation"], relay["published"]) for relay in job["relays"]] == [
            ("decision_prepared", True),
            ("decision_closed", True),
        ]
        assert not job["occupied"] and not job["gapped"]
        assert job["outcome"] == "valid"
        # Decision 54: the D2 relay's storage charge is owned by the D2 intent,
        # so the close leaves no accounting gap.
        with operator.begin() as connection:
            gaps = connection.execute(
                text("SELECT count(*) FROM control.recovery_accounting_gaps")
            ).scalar_one()
        assert gaps == 0
        published = all_records(journal)
        # A new runtime has no retained result: the spent invocation is never
        # dispatched again (job_already_dispatched), and the check denies.
        assert decisions.evaluate(accounting=True, deadline=deadline, repeat=1) == {
            "effects": ["deny"]
        }
        assert len(_decision_rows(operator)) == 1
        assert [
            (relay["operation"], relay["published"])
            for relay in _decision_rows(operator)[0]["relays"]
        ] == [("decision_prepared", True), ("decision_closed", True)]
        assert [
            item
            for item in all_records(journal)[len(published) :]
            if item["record"]["data"].get("plan", {}).get("operation", "").startswith("decision_")
        ] == []


def test_one_marker_replaces_the_relays_of_a_finished_decision(tmp_path: Path) -> None:
    """The marker still proves the close for a reuse, and an open slot keeps its relays."""
    with captured_decisions(tmp_path, ("accounting", "session")) as decisions:
        operator = decisions.operator
        deadline = (datetime.now(UTC) + timedelta(minutes=3)).isoformat()
        assert decisions.evaluate(accounting=True, repeat=2, deadline=deadline, reclaim=True) == {
            "effects": ["allow", "allow"]
        }
        jobs = _decision_rows(operator)
        assert [(job["relays"], job["occupied"], job["outcome"]) for job in jobs] == [
            ([], False, "valid")
        ] * 2
        job = jobs[0]
        with operator.begin() as connection:
            facts = connection.execute(
                text("""
                    SELECT facts FROM control.recovery_relay_tombstones
                    WHERE relay_kind='session_change' AND subject=:job
                """),
                {"job": job["job_id"]},
            ).scalar_one()
            assert facts["operation"] == "decision_closed"
            # The marker describes this exact row, so the row can't change any more.
            nested = connection.begin_nested()
            with pytest.raises(DBAPIError, match="captured_decision_job_retained"):
                connection.execute(
                    text("UPDATE control.decision_jobs SET outcome='deny' WHERE job_id=:job"),
                    {"job": job["job_id"]},
                )
            nested.rollback()

        # A close without its proof keeps the slot, its relay and its gap.
        assert decisions.evaluate(accounting=True, fault="close_custody", repeat=1) == {
            "effects": ["deny"]
        }
        lost = _decision_rows(operator)[2]
        assert lost["occupied"] and lost["gapped"]
        assert decisions.evaluate(accounting=True, repeat=1, reclaim=True) == {"effects": ["allow"]}
        rows = _decision_rows(operator)
        assert [len(row["relays"]) for row in rows] == [0, 0, 1, 0, 0]
        with operator.begin() as connection:
            batch = {
                "kind": "session_change",
                "operation": uuid4(),
                **connection.execute(
                    text("""
                        SELECT array_agg(change_id) AS keys,
                            array_agg(terminal_receipt->>'recordHash') AS hashes
                        FROM control.recovery_session_changes WHERE subject=:job
                    """),
                    {"job": lost["job_id"]},
                )
                .mappings()
                .one(),
            }
            nested = connection.begin_nested()
            connection.execute(SAVE, batch)
            _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            nested.rollback()
