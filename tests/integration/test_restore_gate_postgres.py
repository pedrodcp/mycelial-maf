"""Qualify the gate of a restored agent in a real migrated database and service."""

from __future__ import annotations

import json
import os
import platform
import threading
from collections.abc import Iterator
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.control_exports import CONTROL_TABLES
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.migrations.versions.v0105_restore_gate import GATES
from mycelial.services.recovery_delivery_change_types import publisher_digest
from mycelial.services.restore_gate import close_restored_class, require_restored_class
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SERVICE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real TLS PostgreSQL/service qualification",
    ),
]
DIGEST = "a" * 64
CLASSES = {
    "configure": ("configure",),
    "goals": ("configure", "goals"),
    "external": ("configure", "goals", "external"),
    "execute": ("configure", "goals", "execute"),
    "exchange": ("configure", "goals", "exchange"),
    "disclose": ("configure", "goals", "exchange", "disclose"),
    "delegate": ("configure", "goals", "exchange", "disclose", "execute", "delegate"),
}


class Gate:
    """Hold the operator and runtime pools of one agent."""

    def __init__(self, fixture: ServiceFixture) -> None:
        settings, migrator = fixture.provision("gate")
        self.operator = create_pool(migrator, 2, control=False)
        # Only a superuser can write a synthetic row without its triggers.
        self.admin = create_pool(
            fixture.operator_settings().model_copy(update={"name": migrator.name}),
            1,
            control=False,
        )
        self.pools = DatabasePools(settings.database, "agent")
        self.store = ControlStore(self.pools, settings)

    def close(self) -> None:
        self.pools.close()
        self.operator.dispose()
        self.admin.dispose()

    def restored(self) -> None:
        with self.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.restore_state(restore_id,backup_id,closed_epoch,"
                    "head_sequence,head_sha256,projection_sha256) "
                    "VALUES (:id,:id,1,0,:digest,:digest)"
                ),
                {"id": uuid4(), "digest": DIGEST},
            )

    def enable(self, *classes: str, seconds: int = 3600) -> None:
        with self.operator.begin() as connection:
            connection.execute(text("DELETE FROM control.restore_enablements"))
            for name in classes:
                connection.execute(
                    text(
                        "INSERT INTO control.restore_enablements(class,revision,enabled,epoch,"
                        "head_sequence,head_sha256,policy_activation_id,evidence_sha256,"
                        "starts_at,ends_at) VALUES (:class,1,true,2,0,:digest,:policy,:digest,"
                        "clock_timestamp()-interval '1 hour',"
                        "clock_timestamp()+:seconds*interval '1 second')"
                    ),
                    {"class": name, "digest": DIGEST, "policy": uuid4(), "seconds": seconds},
                )


@pytest.fixture(scope="module")
def gate() -> Iterator[Gate]:
    fixture = ServiceFixture.start()
    assert isinstance(fixture, ServiceFixture)
    opened = None
    try:
        opened = Gate(fixture)
        yield opened
    finally:
        if opened is not None:
            opened.close()
        fixture.close()


def _insert(engine: Engine, table: str, row: dict[str, object]) -> None:
    """Try one row. The gate answers before each constraint, so few columns are enough."""
    names = ",".join(row)
    values = ",".join(f":{name}" for name in row)
    with engine.connect() as connection, connection.begin() as transaction:
        connection.execute(
            text(f"INSERT INTO control.{table}({names}) VALUES ({values})"),  # noqa: S608
            row,
        )
        transaction.rollback()


def _row(table: str, identities: tuple[str, ...]) -> dict[str, object]:
    row: dict[str, object] = {}
    for identity in identities:
        for name in identity.split(","):
            row[name] = "event" if name == "channel" else str(uuid4())
    if table == "inbox":
        row["channel"] = "event"
    return row or {"singleton": None}


def _answer(engine: Engine, table: str, row: dict[str, object]) -> str:
    try:
        if "singleton" in row:
            with engine.connect() as connection, connection.begin() as transaction:
                connection.execute(text(f"INSERT INTO control.{table} DEFAULT VALUES"))  # noqa: S608
                transaction.rollback()
        else:
            _insert(engine, table, row)
    except ServiceFault as fault:
        return fault.code
    except SQLAlchemyError:
        return "constraint"
    return "written"


INSERTS = [(table, name, ids) for table, name, event, _, ids in GATES if event == "INSERT"]


def test_an_agent_without_a_restore_has_no_gate(gate: Gate) -> None:
    gate.store.check_ready()
    for table, _, identities in INSERTS:
        assert _answer(gate.operator, table, _row(table, identities)) in {"constraint", "written"}
    with gate.pools.ordinary.begin() as connection:
        require_restored_class(connection, "delegate")
    gate.store.require_entry("POST", "/v1/owner/agents/a/goals")


def test_each_class_opens_only_its_own_work(gate: Gate) -> None:
    gate.restored()
    gate.enable()
    for table, _, identities in INSERTS:
        answer = _answer(gate.operator, table, _row(table, identities))
        assert answer == "restored_operation_not_enabled", table
    for wanted, needs in CLASSES.items():
        gate.enable(*needs)
        for table, name, identities in INSERTS:
            answer = _answer(gate.operator, table, _row(table, identities))
            refused = answer == "restored_operation_not_enabled"
            assert refused == (name not in needs), (wanted, table, answer)
        # Each class that it depends on must be open too.
        for absent in needs[:-1]:
            gate.enable(*(name for name in needs if name != absent))
            with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
                with gate.pools.ordinary.begin() as connection:
                    require_restored_class(connection, wanted)  # type: ignore[arg-type]


def test_a_held_identity_is_refused_in_an_open_class(gate: Gate) -> None:
    gate.enable(*CLASSES["delegate"], "external")
    for table, _, identities in INSERTS:
        for identity in identities:
            row = _row(table, identities)
            parts = [str(row[name]) for name in identity.split(",")]
            with gate.operator.begin() as connection:
                connection.execute(
                    text(
                        "INSERT INTO control.restored_holds VALUES "
                        "('test',control.restored_identity(VARIADIC CAST(:parts AS text[])))"
                    ),
                    {"parts": parts},
                )
            assert _answer(gate.operator, table, row) == "restored_identity_held", identity
            fresh = _answer(gate.operator, table, _row(table, identities))
            assert fresh in {"constraint", "written"}, identity


def test_an_event_is_known_again_by_the_digests_of_its_names(gate: Gate) -> None:
    gate.enable(*CLASSES["exchange"])
    identities = next(row[2] for row in INSERTS if row[0] == "inbox")
    names = [
        'plain "quoted" \\ /path',
        "tab\tline\nbell\x07\x1f\x7f",
        "caf\u00e9 \u2028 \U0001f344",
    ]
    for name in names:
        event = _row("inbox", identities) | {"source_id": name, "external_id": name[::-1]}
        with gate.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.restored_holds VALUES "
                    "('event_digest',control.restored_identity(:source,:external))"
                ),
                {"source": publisher_digest(name), "external": publisher_digest(name[::-1])},
            )
        assert _answer(gate.operator, "inbox", event) == "restored_identity_held", name
        other = event | {"external_id": name}
        assert _answer(gate.operator, "inbox", other) in {"constraint", "written"}


def test_the_runtime_can_close_a_class_but_not_open_one(gate: Gate) -> None:
    gate.enable("configure")
    with gate.pools.ordinary.begin() as connection:
        require_restored_class(connection, "configure")
        assert close_restored_class(connection, "configure")
        assert not close_restored_class(connection, "configure")
    with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
        gate.store.require_entry("POST", "/v1/owner/agents/a/definitions")
    for statement in (
        "UPDATE control.restore_enablements SET enabled=true",
        "DELETE FROM control.restore_state",
        "DELETE FROM control.restored_holds",
        "SELECT count(*) FROM control.restored_holds",
        "INSERT INTO control.restored_holds VALUES ('test',repeat('a',64))",
    ):
        with pytest.raises(SQLAlchemyError), gate.pools.ordinary.begin() as connection:
            connection.execute(text(statement))


def test_an_ended_class_is_closed_without_any_step(gate: Gate) -> None:
    gate.enable("configure", seconds=1)
    gate.store.require_entry("POST", "/v1/owner/agents/a/definitions")
    with gate.operator.begin() as connection:
        connection.execute(text("SELECT pg_sleep(1.1)"))
    with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
        gate.store.require_entry("POST", "/v1/owner/agents/a/definitions")


def test_a_disable_waits_for_one_transaction_and_stops_the_next(gate: Gate) -> None:
    gate.enable("configure")
    done = threading.Event()

    def disable() -> None:
        with gate.operator.begin() as connection:
            connection.execute(text("SET LOCAL lock_timeout='10s'"))
            connection.execute(text("UPDATE control.restore_enablements SET enabled=false"))
        done.set()

    operator = threading.Thread(target=disable)
    with gate.pools.ordinary.begin() as connection:
        require_restored_class(connection, "configure")
        operator.start()
        assert not done.wait(0.5)
    operator.join(timeout=10)
    assert done.is_set()
    with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
        with gate.pools.ordinary.begin() as connection:
            require_restored_class(connection, "configure")


def _synthetic(connection: Connection, table: str, row: dict[str, object]) -> None:
    connection.execute(text("SET LOCAL session_replication_role=replica"))
    names = ",".join(row)
    values = ",".join(
        f"CAST(:{name} AS jsonb)" if name in {"job", "session"} else f":{name}" for name in row
    )
    connection.execute(
        text(f"INSERT INTO control.{table}({names}) VALUES ({values})"),  # noqa: S608
        row,
    )


def test_a_present_job_can_stop_but_not_start_in_a_closed_class(gate: Gate) -> None:
    job = uuid4()
    with gate.admin.begin() as connection:
        _synthetic(
            connection,
            "worker_jobs",
            {
                "job_id": job,
                "task_id": uuid4(),
                "holder": uuid4(),
                "coordinator_generation": 1,
                "session_sha256": DIGEST,
                "session_active": True,
                "job": json.dumps({"generation": 1, "state": "starting"}),
                "session": "{}",
                "result_id": uuid4(),
                "delete_by": "2100-01-01T00:00:00Z",
            },
        )
    change = text("UPDATE control.worker_jobs SET job=job||CAST(:change AS jsonb) WHERE job_id=:id")

    def update(**fields: object) -> None:
        with gate.pools.ordinary.begin() as connection:
            connection.execute(change, {"id": job, "change": json.dumps(fields)})

    gate.enable()
    for fields in ({"state": "running"}, {"generation": 2}):
        with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
            update(**fields)
    update(state="stopping")
    update(state="stopped")
    gate.enable(*CLASSES["execute"])
    update(state="running")
    update(generation=2)
    with gate.admin.begin() as connection:
        connection.execute(text("SET LOCAL session_replication_role=replica"))
        connection.execute(text("DELETE FROM control.worker_jobs WHERE job_id=:id"), {"id": job})


def test_the_archive_view_carries_each_held_identity(gate: Gate) -> None:
    columns = next(columns for name, columns, _ in CONTROL_TABLES if name == "restored_holds")
    with gate.operator.begin() as connection:
        held = connection.execute(text("SELECT count(*) FROM control.restored_holds")).scalar_one()
        rows = connection.execute(
            text(f"SELECT {columns} FROM backup.restored_holds")  # noqa: S608
        ).all()
        # An identity has one digest, however it is written.
        value = UUID(int=7)
        assert connection.execute(
            text(
                "SELECT control.restored_identity(:one)="
                "control.restored_identity(CAST(:two AS uuid)::text)"
            ),
            {"one": str(value), "two": str(value).upper()},
        ).scalar_one()
    assert held == len(rows) > 0
