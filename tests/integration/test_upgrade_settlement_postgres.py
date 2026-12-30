"""Qualify the controlled-upgrade settlement gate against the real migrated schema."""

from __future__ import annotations

import os
import platform
import secrets
import shutil
import tempfile
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import RSAKey
from sqlalchemy import Engine, text

from mycelial.services.database import create_pool
from mycelial.services.settings import DatabaseSettings, ServiceFault
from tests.test_upgrades import Installation, drained
from tools.identity_fixture import available_port, create_tls_files
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A39", "A40", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_UPGRADE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL upgrade qualification",
    ),
]


@pytest.fixture
def database() -> Iterator[tuple[Engine, DatabaseSettings]]:
    """Start only TLS PostgreSQL; settlement needs no issuer or running service."""
    engine_path = shutil.which("docker")
    assert engine_path is not None
    directory = Path(tempfile.mkdtemp(prefix="mycelial-upgrade-"))
    directory.chmod(0o750)
    fixture = ServiceFixture(
        directory=directory,
        engine=engine_path,
        service_key=RSAKey.generate_key(2048),
        operator_key=RSAKey.generate_key(2048),
        tls=create_tls_files(directory),
        issuer_port=available_port(),
        database_port=available_port(),
        database_password=secrets.token_urlsafe(32),
        issuer_database_password=secrets.token_urlsafe(32),
        replay_password=secrets.token_urlsafe(32),
    )
    operator = None
    try:
        fixture.start_database()
        settings, migrator = fixture.provision("upgrade", owner=uuid4().int, agent=uuid4().int)
        operator = create_pool(migrator, 1, control=False)
        yield operator, settings.database
    finally:
        if operator is not None:
            operator.dispose()
        fixture.close()


def stamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def insert_request(engine: Engine, reference: dict[str, str], decision: str) -> UUID:
    """Record one admission row exactly as the work schema stores its pinned terms."""
    now = datetime.now(UTC)
    request = uuid4()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.work_requests(requester_id,request_id,principal_id,"
                "sender_trust,request_sha256,message_sha256,disclosure_receipt_id,received_at,"
                "accept_ends_at,delete_by,terms,decision,reserved,approval_id,task_id) VALUES "
                "(:requester,:request,:principal,'{}','" + "a" * 64 + "','" + "b" * 64 + "',"
                ":receipt,:now,:ends,:ends,CAST(:terms AS jsonb),CAST(:decision AS jsonb),"
                "false,NULL,NULL)"
            ),
            {
                "requester": uuid4(),
                "request": request,
                "principal": uuid4(),
                "receipt": uuid4(),
                "now": now,
                "ends": now + timedelta(hours=1),
                "terms": rfc8785.dumps({"capabilityRef": reference}).decode(),
                "decision": rfc8785.dumps({"decision": decision}).decode(),
            },
        )
    return request


def insert_task(engine: Engine, reference: dict[str, str], lifecycle: str) -> UUID:
    task = uuid4()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                "input_received,record) VALUES (:task,:requester,:request,true,"
                "CAST(:record AS jsonb))"
            ),
            {
                "task": task,
                "requester": uuid4(),
                "request": uuid4(),
                "record": rfc8785.dumps(
                    {"lifecycle": lifecycle, "acceptedTerms": {"capabilityRef": reference}}
                ).decode(),
            },
        )
    return task


def insert_job(engine: Engine, task: UUID, *, active: bool) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.worker_jobs(job_id,task_id,holder,coordinator_generation,"
                "session_sha256,session_active,job,session,result_id,delete_by) VALUES "
                "(:job,:task,:holder,1,'" + "c" * 64 + "',:active,'{}','{}',:result,:delete)"
            ),
            {
                "job": uuid4(),
                "task": task,
                "holder": uuid4(),
                "active": active,
                "result": uuid4(),
                "delete": datetime.now(UTC) + timedelta(hours=1),
            },
        )


def insert_checkpoint(engine: Engine, task: UUID, *, consumed: bool) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.worker_checkpoints(checkpoint_id,task_id,job_id,record,"
                "input_sha256,ledger_sha256,profile_sha256,delete_by,consumed) VALUES "
                "(:id,:task,:job,'{}','" + "d" * 64 + "','" + "d" * 64 + "','" + "d" * 64 + "',"
                ":delete,:consumed)"
            ),
            {
                "id": uuid4(),
                "task": task,
                "job": uuid4(),
                "delete": datetime.now(UTC) + timedelta(hours=1),
                "consumed": consumed,
            },
        )


def insert_decision(engine: Engine, handler: dict[str, str], *, occupied: bool) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.decision_jobs(job_id,holder,session_sha256,job,session,"
                "occupied,outcome) VALUES (:job,:holder,'" + "e" * 64 + "',"
                "CAST(:body AS jsonb),'{}',:occupied,'running')"
            ),
            {
                "job": uuid4(),
                "holder": uuid4(),
                "body": rfc8785.dumps({"handlerRef": handler}).decode(),
                "occupied": occupied,
            },
        )


def insert_validation(engine: Engine, validator: dict[str, str], *, ends: datetime) -> None:
    """Pin a requester validation to a validator handler until its authority ends."""
    identifier = uuid4()
    record: dict[str, Any] = {
        "binding": {"validatorRef": validator, "authorityEndsAt": stamp(ends)}
    }
    with engine.begin() as connection:
        connection.execute(
            text("INSERT INTO control.result_validations VALUES (:id,:sha)"),
            {"id": identifier, "sha": "f" * 64},
        )
        connection.execute(
            text("INSERT INTO payload.result_validations VALUES (:id,CAST(:body AS jsonb))"),
            {"id": identifier, "body": rfc8785.dumps(record).decode()},
        )


def observe(database: tuple[Engine, DatabaseSettings], record: dict[str, Any]) -> Any:
    from mycelial.services.upgrades import observe_settlement

    runtime = create_pool(database[1], 1, control=False)
    try:
        return observe_settlement(runtime, record)
    finally:
        runtime.dispose()


def test_settlement_counts_every_family_bound_to_the_drained_exact_bindings(
    database: tuple[Engine, DatabaseSettings],
) -> None:
    from mycelial.services.upgrades import plan_activation

    engine = database[0]
    installed = Installation()
    plan = drained(installed)
    alpha, beta = installed.ref("alpha"), installed.ref("beta")
    validator = installed.handlers["validator"]["handlerRef"]
    record = {**plan.record, "drainedHandlers": [*plan.record["drainedHandlers"], validator]}

    # Bindings outside the blast radius, or already settled, never block activation.
    insert_request(engine, beta, "pending")
    insert_request(engine, alpha, "declined")
    insert_task(engine, beta, "open")
    finished = insert_task(engine, alpha, "completed")
    insert_job(engine, finished, active=False)
    insert_checkpoint(engine, finished, consumed=True)
    insert_decision(engine, validator, occupied=False)
    insert_validation(engine, validator, ends=datetime.now(UTC) - timedelta(seconds=1))
    assert observe(database, record).settled

    # Each family of original work bound to a drained exact identity is counted.
    insert_request(engine, alpha, "pending")
    open_task = insert_task(engine, alpha, "open")
    stopped_task = insert_task(engine, installed.ref("gamma"), "cancelled")
    insert_job(engine, stopped_task, active=True)  # stop not yet confirmed
    insert_checkpoint(engine, finished, consumed=False)
    insert_decision(engine, validator, occupied=True)
    # Pinned between attempts: no running job, but the validator is still bound.
    insert_validation(engine, validator, ends=datetime.now(UTC) + timedelta(hours=1))
    observed = observe(database, record)
    assert observed.unsettled == {
        "pendingRequests": 1,
        "openTasks": 1,
        "activeWorkerSessions": 1,
        "unconsumedCheckpoints": 1,
        "pinnedValidations": 1,
        "runningDecisionJobs": 1,
    }
    with pytest.raises(ServiceFault) as raised:
        plan_activation(
            record, plan.profile, installed.catalog, installed.manifest, observed, [], {}
        )
    assert raised.value.code == "upgrade_unsettled"
    assert open_task is not None


def test_accepted_versions_pin_first_digest(database: tuple[Engine, DatabaseSettings]) -> None:
    from mycelial.services.upgrades import accepted_versions

    engine = database[0]
    with engine.begin() as connection:
        connection.execute(
            text("INSERT INTO control.work_contracts VALUES ('pinned','7',:sha)"),
            {"sha": "f" * 64},
        )
    runtime = create_pool(database[1], 1, control=False)
    try:
        assert accepted_versions(runtime)[("pinned", "7")] == "f" * 64
    finally:
        runtime.dispose()


def test_operator_cli_reports_settlement_and_activates_only_when_settled(
    database: tuple[Engine, DatabaseSettings], tmp_path: Path
) -> None:
    import json

    from tests.test_upgrades import availability, run_cli, write

    engine, settings = database
    installed = Installation()
    plan = drained(installed)
    sources = []
    for name in ("contracts", "catalog", "manifest"):
        file = write(tmp_path / f"installed-{name}.json", getattr(installed, name))
        sources += [f"--{name}", str(file)]
    planned = run_cli(
        "plan", *sources, "--change", "library:csv-1", "--output", str(tmp_path / "plan")
    )
    assert planned.returncode == 0, planned.stderr
    assert json.loads(planned.stdout) == plan.record
    task = insert_task(engine, installed.ref("alpha"), "open")
    reference = tmp_path / "runtime-database.toml"
    reference.write_text(
        "".join(f"{key}={json.dumps(value)}\n" for key, value in settings.model_dump().items())
    )
    files = [
        "--plan",
        str(write(tmp_path / "plan.json", plan.record)),
        "--database",
        str(reference),
    ]
    unsettled = run_cli("status", *files)
    assert unsettled.returncode == 5, unsettled.stderr
    assert json.loads(unsettled.stdout)["unsettled"]["openTasks"] == 1
    activation = [
        "activate",
        *files,
        "--contracts",
        str(write(tmp_path / "contracts.json", plan.profile)),
        "--catalog",
        str(write(tmp_path / "catalog.json", installed.catalog)),
        "--manifest",
        str(write(tmp_path / "manifest.json", installed.manifest)),
        "--output",
        str(tmp_path / "activation"),
    ]
    refused = run_cli(*activation)
    assert refused.returncode == 5 and "upgrade_unsettled" in refused.stderr
    assert not (tmp_path / "activation").exists()

    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.work_tasks SET record=jsonb_set(record,'{lifecycle}',"
                "'\"completed\"') WHERE task_id=:task"
            ),
            {"task": task},
        )
    assert run_cli("status", *files).returncode == 0
    activated = run_cli(*activation)
    assert activated.returncode == 0, activated.stderr
    profile = json.loads((tmp_path / "activation" / "work-contracts.json").read_text())
    assert availability(profile)["alpha"] == ("available", False)


def test_operator_migrates_an_empty_database_with_the_installed_command(
    database: tuple[Engine, DatabaseSettings], tmp_path: Path
) -> None:
    import json
    import subprocess
    import sys

    from mycelial.services.operator import provision_database
    from tools.identity_fixture import write_private

    first = database[1]
    directory = Path(first.password_file).parent
    roles = {}
    for name in ("runtime", "migrator"):
        password = directory / f"command.{name}.password"
        write_private(password, secrets.token_urlsafe(32))
        roles[name] = first.model_copy(
            update={
                "name": "service_command",
                "role": f"{name}_command",
                "password_file": str(password),
            }
        )
    operator = {"name": "postgres", "role": "fixture_admin"}
    secret = {"password_file": str(directory / "operator.password")}
    provision_database(first.model_copy(update=operator | secret), *roles.values())

    def migrate(name: str) -> tuple[int, str]:
        reference = tmp_path / f"{name}.toml"
        values = roles[name].model_dump().items()
        reference.write_text("".join(f"{key}={json.dumps(value)}\n" for key, value in values))
        done = subprocess.run(
            [sys.executable, "-m", "mycelial", "database", "migrate", "--migrator", str(reference)],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        return done.returncode, done.stdout + done.stderr

    assert migrate("runtime") == (
        7,
        "Database operation failed: operator_migrator_role_required.\n",
    )
    # A second start finds nothing to change.
    for status in ("migrated", "current"):
        code, output = migrate("migrator")
        assert (code, json.loads(output)["status"]) == (0, status)
