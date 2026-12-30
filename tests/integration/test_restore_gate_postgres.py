"""Qualify the gate of a restored agent in a real migrated database and service."""

from __future__ import annotations

import json
import os
import platform
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast, get_args
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.control_exports import CONTROL_TABLES
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.migrations.versions.v0105_restore_gate import GATES
from mycelial.services.recovery_delivery_change_types import publisher_digest
from mycelial.services.recovery_journal import JournalCheckpoint, Scope
from mycelial.services.restore_enablement import (
    NEEDS,
    WATCH_SECONDS,
    RestoredClassWatcher,
    disable_restored_class,
    enable_restored_class,
    enable_restored_principal,
    gate_status,
)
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
        assert disable_restored_class(gate.operator, "configure") == ["configure"]
        done.set()

    operator = threading.Thread(target=disable)
    with gate.pools.ordinary.begin() as connection:
        require_restored_class(connection, "configure")
        operator.start()
        # The wait is longer than the lock limit of an ordinary transaction.
        assert not done.wait(1.5)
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


class Live:
    """Give each live answer of a healthy agent; a test changes one of them."""

    def __init__(self, stream: UUID, agent: UUID) -> None:
        self.point: dict[str, Any] = {
            "epoch": 2,
            "streamId": str(stream),
            "headSequence": 5,
            "headHash": "c" * 64,
            "coverageScopes": sorted(get_args(Scope)),
            "authorityRef": SimpleNamespace(id=str(agent)),
            "checkpointRevision": 1,
            "stateRoot": DIGEST,
        }
        self.faults: dict[str, str] = {}

    def _answer(self, name: str) -> None:
        if name in self.faults:
            raise ServiceFault(self.faults[name], 409)

    def custody(self) -> JournalCheckpoint:
        self._answer("custody")
        return JournalCheckpoint.model_construct(**self.point)

    def no_open_charge(self) -> None:
        self._answer("charge")

    def membership(self) -> int:
        self._answer("membership")
        return 3

    def launcher(self) -> bool:
        self._answer("launcher")
        return True


@pytest.fixture
def live(gate: Gate) -> Iterator[Live]:
    """Make the local facts that the link and the owner make on a real successor."""
    gate.enable()
    stream, activation, agent = uuid4(), uuid4(), UUID(gate.store.settings.instance_id)
    record = json.dumps({"state": "active", "kind": "policy", "revision": 1})
    with gate.admin.begin() as connection:
        connection.execute(text("SET LOCAL session_replication_role=replica"))
        connection.execute(
            text(
                "INSERT INTO control.recovery_capture_enrollment(singleton,profile_sha256,"
                "authority_id,stream_id,epoch,service_id) VALUES(true,:digest,:agent,:stream,2,:id)"
            ),
            {"digest": DIGEST, "agent": agent, "stream": stream, "id": uuid4()},
        )
        connection.execute(
            text(
                "INSERT INTO control.definition_activations(activation_id,record) "
                "VALUES(:id,CAST(:record AS jsonb))"
            ),
            {"id": activation, "record": record},
        )
        connection.execute(
            text(
                "INSERT INTO control.activation_slots(slot,revision,activation_id) "
                "VALUES('policy',1,:id)"
            ),
            {"id": activation},
        )
        if not connection.execute(
            text("SELECT EXISTS(SELECT FROM control.restore_state)")
        ).scalar_one():
            connection.execute(
                text(
                    "INSERT INTO control.restore_state(restore_id,backup_id,closed_epoch,"
                    "head_sequence,head_sha256,projection_sha256) "
                    "VALUES (:id,:id,1,0,:digest,:digest)"
                ),
                {"id": uuid4(), "digest": DIGEST},
            )
    try:
        yield Live(stream, agent)
    finally:
        with gate.admin.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role=replica"))
            for table in (
                "recovery_capture_enrollment",
                "definition_activations",
                "activation_slots",
            ):
                connection.execute(text(f"DELETE FROM control.{table}"))  # noqa: S608
        gate.enable()


def _open_classes(gate: Gate) -> set[str]:
    classes = gate_status(gate.operator)["classes"]
    return {name for name, value in classes.items() if value["open"]}


def _enable_all(gate: Gate, live: Live) -> None:
    present = gate_status(gate.operator)["classes"]
    for name in NEEDS:
        enable_restored_class(gate.operator, name, live, revision=present[name]["revision"])
    assert _open_classes(gate) == set(NEEDS)


def test_the_operator_and_the_database_agree_on_the_needs_of_each_class(gate: Gate) -> None:
    with gate.operator.begin() as connection:
        for name, needs in NEEDS.items():
            wanted = connection.execute(
                text("SELECT control.restore_class_needs(:class)"), {"class": name}
            ).scalar_one()
            assert set(wanted) == {name, *needs} == set(CLASSES[name])


def test_a_class_opens_only_with_all_its_evidence(gate: Gate, live: Live) -> None:
    def refused(name: str, code: str, revision: int = 0) -> None:
        with pytest.raises(ServiceFault, match=f"^{code}$"):
            enable_restored_class(gate.operator, cast(Any, name), live, revision=revision)

    refused("goals", "restored_dependency_closed")
    good = dict(live.point)
    for field, value, code in (
        ("epoch", 1, "restored_head_changed"),
        ("epoch", 3, "restored_epoch_changed"),
        ("streamId", str(uuid4()), "restored_epoch_changed"),
        ("headSequence", 0, "restored_head_changed"),
        ("coverageScopes", ["deletion"], "restored_scope_not_covered"),
    ):
        live.point = good | {field: value}
        refused("configure", code)
    live.point = good
    live.faults = {"custody": "journal_unavailable"}
    refused("configure", "journal_unavailable")
    live.faults = {}
    opened = enable_restored_class(gate.operator, "configure", live, revision=0)
    assert (opened["revision"], opened["policyActivationId"]) == (1, None)
    # Of two operators with the same revision, one is refused.
    refused("configure", "restored_revision_conflict")
    renewed = enable_restored_class(
        gate.operator, "configure", live, revision=1, duration=timedelta(days=30)
    )
    assert renewed["revision"] == 2
    for duration in (timedelta(0), timedelta(days=30, seconds=1)):
        with pytest.raises(ServiceFault, match="^invalid_restored_duration$"):
            enable_restored_class(gate.operator, "configure", live, revision=2, duration=duration)
    live.faults = {"charge": "restored_charge_open"}
    refused("goals", "restored_charge_open")
    live.faults = {}
    enable_restored_class(gate.operator, "goals", live, revision=0)
    for name, dependency in (("exchange", "membership"), ("execute", "launcher")):
        live.faults = {dependency: "service_unavailable"}
        refused(name, "service_unavailable")
    live.faults = {}
    # The copied limits of the lost agent are revoked, as each copied activation is.
    limits = uuid4()
    with gate.admin.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.definition_activations(activation_id,record) "
                'VALUES(:id,\'{"state":"revoked"}\')'
            ),
            {"id": limits},
        )
        connection.execute(
            text(
                "INSERT INTO control.activation_slots(slot,revision,activation_id) "
                "VALUES('limits',1,:id)"
            ),
            {"id": limits},
        )
    refused("goals", "restored_limits_not_active", revision=1)
    with gate.admin.begin() as connection:
        connection.execute(text("DELETE FROM control.activation_slots"))
    refused("goals", "restored_policy_not_active", revision=1)
    assert _open_classes(gate) == {"configure", "goals"}


def test_a_closed_class_closes_each_class_that_needs_it(gate: Gate, live: Live) -> None:
    _enable_all(gate, live)
    closed = disable_restored_class(gate.operator, "exchange")
    assert closed == ["delegate", "disclose", "exchange"]
    assert disable_restored_class(gate.operator, "exchange") == []
    revision = gate_status(gate.operator)["classes"]["exchange"]["revision"]
    enable_restored_class(gate.operator, "exchange", live, revision=revision)
    # The two others need their own checks again.
    assert _open_classes(gate) == set(NEEDS) - {"delegate", "disclose"}


def _while_held(gate: Gate, change: str, wait: Callable[[], object]) -> object:
    """Run ``wait`` while another operator has a change that is not committed yet."""
    with ThreadPoolExecutor(1) as pool:
        with gate.admin.begin() as connection:
            connection.execute(text(change))
            waiting = pool.submit(wait)
            time.sleep(0.5)
            assert not waiting.done()
        try:
            return waiting.result(timeout=15)
        except ServiceFault as error:
            return error.code


def test_an_enable_never_undoes_a_disable_at_the_same_time(gate: Gate, live: Live) -> None:
    enable_restored_class(gate.operator, "configure", live, revision=0)
    enable_restored_class(gate.operator, "goals", live, revision=0)
    enable_restored_class(gate.operator, "exchange", live, revision=0)
    close = (
        "UPDATE control.restore_enablements SET enabled=false,revision=revision+1 WHERE class='{}'"
    )
    # The operator renews a class that another operator closes.
    renewed = _while_held(
        gate,
        close.format("exchange"),
        lambda: enable_restored_class(gate.operator, "exchange", live, revision=1),
    )
    assert renewed == "restored_revision_conflict"
    # The operator opens a class while another one closes a class that it needs.
    opened = _while_held(
        gate,
        close.format("goals"),
        lambda: enable_restored_class(gate.operator, "exchange", live, revision=2),
    )
    assert opened == "restored_dependency_closed"
    assert _open_classes(gate) == {"configure"}
    # A disable also closes the class that a present enable opens for the first time.
    enable_restored_class(gate.operator, "goals", live, revision=2)
    added = (
        "WITH held AS (SELECT * FROM control.restore_enablements WHERE class='goals' FOR UPDATE) "
        "INSERT INTO control.restore_enablements SELECT (jsonb_populate_record("
        "CAST(NULL AS control.restore_enablements),"
        "to_jsonb(held)||jsonb_build_object('class','external'))).* FROM held"
    )
    closed = _while_held(gate, added, lambda: disable_restored_class(gate.operator, "goals"))
    assert closed == ["external", "goals"]


def test_the_watcher_closes_a_class_when_its_evidence_ends(gate: Gate, live: Live) -> None:
    now = 1000.0
    watcher = RestoredClassWatcher(gate.store, live, clock=lambda: now)
    good = dict(live.point)
    every = set(NEEDS)
    _enable_all(gate, live)
    watcher.watch_due()
    assert _open_classes(gate) == every
    network, workers = {"exchange", "disclose", "delegate"}, {"execute", "delegate"}
    # A clear contradiction closes at once.
    for fault, ended in (
        ({"membership": "restored_member_not_approved"}, network),
        ({"custody": "restored_epoch_changed"}, every),
    ):
        _enable_all(gate, live)
        live.faults = fault
        watcher.watch_due()
        assert _open_classes(gate) == every - ended, fault
        live.faults = {}
    for change, ended in (
        ({"epoch": 3}, every),
        ({"headSequence": 4}, every),
        ({"headHash": "d" * 64}, every),
        ({"coverageScopes": sorted(set(get_args(Scope)) - {"session"})}, workers),
    ):
        _enable_all(gate, live)
        live.point = good | change
        watcher.watch_due()
        assert _open_classes(gate) == every - ended, change
        live.point = dict(good)
    # Without an answer, a class ends after the limit and not before it.
    for dependency, ended in (("launcher", workers), ("membership", network), ("custody", every)):
        _enable_all(gate, live)
        watcher.watch_due()
        live.faults = {dependency: "service_unavailable"}
        now += WATCH_SECONDS - 1
        watcher.watch_due()
        assert _open_classes(gate) == every
        now += 1
        watcher.watch_due()
        assert _open_classes(gate) == every - ended, dependency
        live.faults = {}
    _enable_all(gate, live)
    with gate.admin.begin() as connection:
        connection.execute(text("SET LOCAL session_replication_role=replica"))
        connection.execute(
            text(
                "UPDATE control.definition_activations "
                "SET record=jsonb_set(record,'{state}','\"revoked\"')"
            )
        )
    watcher.watch_due()
    assert _open_classes(gate) == {"configure"}


def test_only_a_known_and_not_revoked_principal_can_return(gate: Gate, live: Live) -> None:
    with gate.admin.begin() as connection:
        before = (
            connection.execute(text("SELECT principal_id FROM control.principals WHERE enabled"))
            .scalars()
            .all()
        )
        owner = connection.execute(
            text(
                "SELECT principal_id,issuer,client_id FROM control.principals "
                "WHERE enabled AND kind='owner_human'"
            )
        ).first()
        assert owner is not None
        principal, issuer, client = owner
        connection.execute(text("UPDATE control.principals SET enabled=false"))
    with pytest.raises(ServiceFault, match="^restored_owner_required$"):
        enable_restored_class(gate.operator, "configure", live, revision=0)
    with pytest.raises(ServiceFault, match="^restored_credentials_not_replaced$"):
        enable_restored_principal(gate.operator, principal, credentials_replaced=False)
    with pytest.raises(ServiceFault, match="^principal_not_found$"):
        enable_restored_principal(gate.operator, uuid4(), credentials_replaced=True)
    revoke = {"issuer": issuer, "client": client}
    with gate.admin.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.identity_revocations(issuer,kind,reference,reason_code) "
                "VALUES(:issuer,'client',:client,'test')"
            ),
            revoke,
        )
    with pytest.raises(ServiceFault, match="^principal_revoked$"):
        enable_restored_principal(gate.operator, principal, credentials_replaced=True)
    with gate.admin.begin() as connection:
        connection.execute(text("SET LOCAL session_replication_role=replica"))
        connection.execute(text("DELETE FROM control.identity_revocations"))
    enable_restored_principal(gate.operator, principal, credentials_replaced=True)
    enable_restored_class(gate.operator, "configure", live, revision=0)
    # The class ends when its last owner can no longer sign in.
    with gate.admin.begin() as connection:
        connection.execute(text("UPDATE control.principals SET enabled=false"))
    RestoredClassWatcher(gate.store, live).watch_due()
    assert _open_classes(gate) == set()
    for other in before:
        enable_restored_principal(gate.operator, other, credentials_replaced=True)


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
