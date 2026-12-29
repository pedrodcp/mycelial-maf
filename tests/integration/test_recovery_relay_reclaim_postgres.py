"""Prove the shared relay reclaim mechanism on PostgreSQL and independent custody (ticket 62)."""

from __future__ import annotations

import os
import platform
import secrets
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import provision_database, provision_relay_reclaim_role
from mycelial.services.restore_quarantine import _role
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import RELAY_RECLAIM_PRIVILEGE_PROBE
from tools.identity_fixture import write_private
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_relay_reclaim_fixture import install_stand_in, relay_call
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source SDK, TLS PostgreSQL and independent custody",
    ),
]
RELAY = 32_768
RECLAIM = text(
    "SELECT * FROM control.reclaim_relays("
    "CAST(:kind AS control.relay_kind),:keys,:hashes,:operation)"
)
SAVE = text(
    "INSERT INTO control.recovery_relay_reclaim_batch"
    "(operation,relay_kind,relay_keys,terminal_hashes) "
    "VALUES(:operation,CAST(:kind AS control.relay_kind),:keys,:hashes)"
)


@dataclass
class Source:
    """Hold one provisioned agent, its custody and separate database roles."""

    database: RestoreDrillDatabase
    journal: RecoveryJournalFixture
    volume: str
    settings: ServiceSettings
    operator: Engine
    runtime: Engine

    def call(self, operation: str, **values: Any) -> dict[str, Any]:
        """Run one step in the installed source process."""
        return relay_call(self.journal, self.volume, operation, **values)

    def peer(self) -> str:
        """Register one synthetic peer that has its own publisher quota."""
        with self.operator.begin() as connection:
            return str(
                connection.execute(
                    text("""
                        INSERT INTO control.principals
                        SELECT (jsonb_populate_record(p,jsonb_build_object(
                            'principal_id',gen_random_uuid(),
                            'subject','peer-'||gen_random_uuid()))).*
                        FROM control.principals p WHERE principal_id=:owner
                        RETURNING principal_id
                    """),
                    {"owner": UUID(int=301)},
                ).scalar_one()
            )

    def state(self) -> dict[str, Any]:
        """Read every total that a reclaim may change."""
        with self.operator.begin() as connection:
            return dict(
                connection.execute(
                    text("""
                        SELECT (SELECT control_bytes FROM control.storage_usage) AS control,
                            (SELECT count(*) FROM control.recovery_accounting_changes) AS relays,
                            (SELECT count(*) FROM control.recovery_accounting_changes
                                WHERE terminal_receipt IS NULL) AS pending,
                            (SELECT count(*) FROM control.recovery_accounting_gaps) AS gaps,
                            (SELECT count(*) FROM control.recovery_relay_charges) AS charges,
                            (SELECT count(*) FROM control.recovery_relay_tombstones) AS tombstones,
                            (SELECT operation FROM control.recovery_relay_reclaim_batch) AS batch,
                            (SELECT coalesce(sum(control_bytes),0)::bigint
                                FROM control.publication_usage) AS published
                    """)
                )
                .mappings()
                .one()
            )

    def superseded(self, limit: int = 64) -> list[Any]:
        """Return published storage relays below the open head."""
        with self.operator.begin() as connection:
            return list(
                connection.execute(
                    text("""
                        SELECT change_id,terminal_receipt->>'recordHash' AS hash
                        FROM control.recovery_accounting_changes c
                        WHERE family='storage_usage' AND EXISTS(
                            SELECT FROM control.recovery_accounting_changes n
                            WHERE n.family=c.family AND n.subject=c.subject
                                AND n.ordinal>c.ordinal)
                        ORDER BY ordinal LIMIT :limit
                    """),
                    {"limit": limit},
                ).all()
            )


@pytest.fixture(scope="module")
def source() -> Iterator[Source]:
    """Start one PostgreSQL server, one custodian and one installed source."""
    journal = RecoveryJournalFixture.start()
    database: RestoreDrillDatabase | None = None
    engines: list[Engine] = []
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["accounting", "child", "fencing"]
        journal.replace_registry(registry)
        started = RestoreDrillDatabase.start()
        assert isinstance(started, RestoreDrillDatabase)
        database = started
        settings, migrator = database.provision(
            "relay_reclaim", agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        runtime = create_pool(settings.database, 1, control=False)
        engines = [operator, runtime]
        with source_profile(journal, settings) as volume:
            journal.start_custodian()
            yield Source(database, journal, volume, settings, operator, runtime)
    finally:
        for engine in engines:
            engine.dispose()
        if database is not None:
            database.close()
        journal.close()


@pytest.fixture
def stand_in(source: Source) -> Source:
    """Enable the test-only family once, after the default refusal was checked."""
    with source.operator.begin() as connection:
        installed = connection.execute(
            text("SELECT to_regprocedure('control.fixture_accounting_relay()') IS NOT NULL")
        ).scalar_one()
        if not installed:
            install_stand_in(connection)
    return source


def _refused(connection: Connection, statement: Any, values: dict[str, Any], reason: str) -> None:
    with pytest.raises(DBAPIError) as error, connection.begin_nested():
        connection.execute(statement, values)
    assert reason in str(error.value.orig)


def test_every_kind_is_refused_until_its_family_lands(source: Source) -> None:
    """Only a kind whose own delete code landed gets past the first check."""
    with source.runtime.begin() as connection:
        kinds = connection.execute(
            text("SELECT unnest(enum_range(NULL::control.relay_kind))::text")
        ).scalars()
        for kind in list(kinds):
            values = {"kind": kind, "keys": [uuid4()], "hashes": ["0" * 64], "operation": uuid4()}
            _refused(connection, RECLAIM, values, "unsaved_relay_reclaim_batch")
            connection.execute(SAVE, values)
            # An enabled kind still refuses a key that names no relay.
            landed = kind in {
                "accounting_change",
                "action_change",
                "child_change",
                "delivery_change",
                "session_change",
                "worker_session",
                "authority",
                "fencing",
                "membership",
                "allocation",
                "allocation_claim",
                "allocation_closure",
                "allocation_task",
                "allocation_observation",
                "action_observation",
                "action_claim",
                "consent",
                "collection",
                "derived_collection",
                "task_derivation",
                "file_collection",
                "received_collection",
                "file_staging",
                "worker_stop",
                "worker_launch",
                "worker_checkpoint",
                "work_acceptance",
            }
            reason = "premature_relay_reclaim" if landed else "relay_kind_not_reclaimable"
            _refused(connection, RECLAIM, values, reason)
            connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))


def test_runtime_role_has_no_other_path(source: Source) -> None:
    """The runtime role can't delete, truncate, forge a tombstone or call the inner step."""
    tables = ("charges", "tombstones", "reclaim_role", "reclaim_batch")
    forged = (
        "INSERT INTO control.recovery_relay_tombstones VALUES('delivery_change',"
        "gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1,'{}',NULL,'1')"
    )
    with source.runtime.begin() as connection:
        assert connection.execute(text(RELAY_RECLAIM_PRIVILEGE_PROBE)).scalar_one() is True
        for statement in (
            forged,
            "DELETE FROM control.recovery_accounting_changes",
            "DELETE FROM control.recovery_relay_charges",
            "UPDATE control.recovery_relay_charges SET control_bytes=1",
            "SELECT * FROM control.reclaim_relay_rows('delivery_change',ARRAY[gen_random_uuid()])",
            *(f"TRUNCATE control.recovery_relay_{table}" for table in tables),
        ):
            _refused(connection, text(statement), {}, "permission denied")
    # The triggers hold even for the table owner.
    with source.operator.begin() as connection:
        _refused(connection, text(forged), {}, "immutable_relay_reclaim")
        for table in tables:
            truncate = text(f"TRUNCATE control.recovery_relay_{table}")
            _refused(connection, truncate, {}, "immutable_relay_reclaim")


@pytest.mark.parametrize(
    "grant",
    [
        "DELETE ON control.recovery_relay_charges",
        "UPDATE(control_bytes) ON control.recovery_relay_charges",
        "INSERT ON control.recovery_relay_tombstones",
        "EXECUTE ON FUNCTION control.reclaim_relay_rows(control.relay_kind,uuid[])",
        "EXECUTE ON FUNCTION control.reclaim_relays(control.relay_kind,uuid[],text[],uuid)",
    ],
)
def test_startup_probe_refuses_a_wrong_grant(source: Source, grant: str) -> None:
    """Each extra right, also one for another role, stops the service at startup."""
    # The last right is correct for the runtime role and wrong for anyone else.
    outer = "reclaim_relays(" in grant
    role = "PUBLIC" if outer else source.settings.database.role
    engine = source.operator
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(f"GRANT {grant} TO {role}")
        with source.runtime.begin() as connection:
            assert connection.execute(text(RELAY_RECLAIM_PRIVILEGE_PROBE)).scalar_one() is False
    finally:
        with engine.begin() as connection:
            connection.exec_driver_sql(f"REVOKE {grant} FROM {role}")
    with source.runtime.begin() as connection:
        assert connection.execute(text(RELAY_RECLAIM_PRIVILEGE_PROBE)).scalar_one() is True


def test_reclaim_refunds_exactly_what_was_charged(stand_in: Source) -> None:
    """Shared and publisher totals drop by the recorded bytes; the open head stays."""
    source, publisher = stand_in, stand_in.peer()
    assert source.call("grow", count=3, publisher=publisher) == {"grown": 3}
    assert source.call("grow", count=2) == {"grown": 2}
    before = source.state()
    assert before["published"] == 3 * RELAY
    deleted = before["relays"] - 2
    assert source.call("reclaim") == {"reclaimed": True}
    after = source.state()
    # The two open heads stay and the reclaim adds one relay per changed subject.
    assert (after["relays"], after["pending"], after["gaps"]) == (4, 0, 0)
    assert (after["batch"], after["published"], after["charges"]) == (None, 0, 1)
    assert after["control"] == before["control"] - deleted * RELAY + 2 * RELAY
    with source.operator.begin() as connection:
        released = connection.execute(
            text("""
                SELECT (capsule#>>'{after,controlReleased}')::bigint
                FROM control.recovery_accounting_changes WHERE family='storage_usage'
                ORDER BY ordinal DESC LIMIT 1
            """)
        ).scalar_one()
    assert released == before["control"] - after["control"]
    # Nothing is left that would free more than a reclaim costs.
    source.call("reclaim")
    assert source.state()["relays"] <= 4


def test_custody_outage_reclaims_nothing(stand_in: Source) -> None:
    """Without a live custodian no relay is deleted; afterwards the same work proceeds."""
    source = stand_in
    source.call("grow", count=4)
    before = source.state()
    source.journal.stop_custodian()
    try:
        assert "error" in source.call("reclaim")
        assert source.state() == before
    finally:
        source.journal.start_custodian()
    assert source.call("reclaim") == {"reclaimed": True}
    assert source.state()["control"] < before["control"]


@pytest.mark.parametrize("closed", [False, True])
def test_exit_after_reservation_resumes_the_same_batch(stand_in: Source, closed: bool) -> None:
    """The batch refunds once, also after another change closed its reservation."""
    source = stand_in
    source.call("grow", count=4)
    before = source.state()
    assert source.call("reclaim", fault="after_reservation") == {"interrupted": True}
    held = source.state()
    assert held["batch"] is not None
    assert held | {"batch": None} == before
    if closed:
        assert source.call("grow", count=1) == {"grown": 1}
        before = source.state()
        assert before["batch"] == held["batch"]
    assert source.call("reclaim") == {"reclaimed": True}
    after = source.state()
    assert (after["batch"], after["pending"], after["gaps"]) == (None, 0, 0)
    assert after["control"] < before["control"]
    with source.operator.begin() as connection:
        owners = connection.execute(
            text("""
                SELECT count(*) FROM control.recovery_accounting_changes
                WHERE capsule#>>'{plan,ownerOperationId}'=:operation AND family='storage_usage'
            """),
            {"operation": str(held["batch"])},
        ).scalar_one()
    assert owners <= 1
    assert source.call("grow", count=1) == {"grown": 1}


def test_a_batch_refused_after_its_reservation_never_blocks_the_agent(stand_in: Source) -> None:
    """A saved batch that breaks a rule later is settled as a change that freed nothing."""
    source = stand_in
    source.call("grow", count=4, publisher=source.peer())
    before = source.state()
    assert source.call("reclaim", fault="after_reservation") == {"interrupted": True}
    # Make the saved batch false: one relay is no longer the one custody proved.
    with source.operator.begin() as connection:
        connection.exec_driver_sql(
            "ALTER FUNCTION control.reclaim_relay_rows(control.relay_kind,uuid[]) "
            "RENAME TO reclaim_relay_rows_kept"
        )
        connection.exec_driver_sql("""
            CREATE FUNCTION control.reclaim_relay_rows(kind control.relay_kind, keys uuid[])
            RETURNS TABLE(relay_key uuid, subject uuid, row_key uuid, relay_ordinal bigint,
                terminal_receipt jsonb, fixed_bytes integer, sealed boolean, facts jsonb)
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'premature_relay_reclaim'; END $$
        """)
    try:
        # Settling must work at the row cap too, or the reservation stays open.
        source.call("reclaim", maxRelays=before["relays"])
        settled = source.state()
        assert (settled["batch"], settled["pending"], settled["gaps"]) == (None, 0, 0)
        assert settled["published"] == before["published"]
        assert settled["charges"] == before["charges"]
        # It paid only for the relays that record the empty change.
        added = settled["relays"] - before["relays"]
        assert added in {1, 2}
        assert settled["control"] == before["control"] + added * RELAY
        assert source.call("grow", count=1) == {"grown": 1}
    finally:
        with source.operator.begin() as connection:
            connection.exec_driver_sql(
                "DROP FUNCTION control.reclaim_relay_rows(control.relay_kind,uuid[])"
            )
            connection.exec_driver_sql(
                "ALTER FUNCTION control.reclaim_relay_rows_kept(control.relay_kind,uuid[]) "
                "RENAME TO reclaim_relay_rows"
            )
    assert source.call("reclaim") == {"reclaimed": True}
    assert source.state()["published"] == 0


def test_exit_after_commit_never_refunds_twice(stand_in: Source) -> None:
    """The refund stays; only its missing terminal is published later."""
    source = stand_in
    source.call("grow", count=4)
    before = source.state()
    assert source.call("reclaim", fault="after_commit") == {"interrupted": True}
    committed = source.state()
    assert (committed["batch"], committed["pending"]) == (None, 1)
    assert committed["control"] < before["control"]
    assert source.call("publish") == {"published": True}
    assert source.state() == committed | {"pending": 0}


def test_premature_and_forged_batches_change_nothing(stand_in: Source) -> None:
    """The function checks each rule itself and trusts no argument of the caller."""
    source = stand_in
    source.call("grow", count=3)
    before = source.state()
    rows = source.superseded(2)
    keys, hashes = [row[0] for row in rows], [row[1] for row in rows]
    with source.operator.begin() as connection:
        head = connection.execute(
            text("""
                SELECT change_id,terminal_receipt->>'recordHash'
                FROM control.recovery_accounting_changes WHERE family='storage_usage'
                ORDER BY ordinal DESC LIMIT 1
            """)
        ).one()
    cases: list[tuple[list[Any], list[str], str]] = [
        (keys, [hashes[0], "0" * 64], "premature_relay_reclaim"),
        (keys, hashes[::-1], "premature_relay_reclaim"),
        ([*keys, uuid4()], [*hashes, "0" * 64], "premature_relay_reclaim"),
        ([head[0]], [head[1]], "premature_relay_reclaim"),
        ([keys[0], keys[0]], [hashes[0], hashes[0]], "invalid_relay_reclaim_batch"),
    ]
    with source.runtime.begin() as connection:
        for case_keys, case_hashes, reason in cases:
            values = {
                "kind": "accounting_change",
                "keys": case_keys,
                "hashes": case_hashes,
                "operation": uuid4(),
            }
            connection.execute(SAVE, values)
            _refused(connection, RECLAIM, values, reason)
            # Another operation or another key list is not the saved batch.
            other = values | {"operation": uuid4()}
            expected = reason if reason.startswith("invalid") else "unsaved_relay_reclaim_batch"
            _refused(connection, RECLAIM, other, expected)
            connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))
        oversized = {
            "kind": "accounting_change",
            "keys": [uuid4() for _ in range(65)],
            "hashes": ["0" * 64] * 65,
            "operation": uuid4(),
        }
        _refused(connection, SAVE, oversized, "check constraint")
        _refused(connection, RECLAIM, oversized, "invalid_relay_reclaim_batch")
    assert source.state() == before


def test_unpublished_relay_is_never_deleted(stand_in: Source) -> None:
    """A relay without its terminal is the only proof of its change."""
    source = stand_in
    source.call("grow", count=2)
    key, digest = source.superseded(1)[0]
    with source.operator.begin() as connection:
        nested = connection.begin_nested()
        connection.exec_driver_sql(
            "ALTER TABLE control.recovery_accounting_changes DISABLE TRIGGER USER"
        )
        connection.execute(
            text(
                "UPDATE control.recovery_accounting_changes SET terminal_receipt=NULL "
                "WHERE change_id=:key"
            ),
            {"key": key},
        )
        connection.exec_driver_sql(
            "ALTER TABLE control.recovery_accounting_changes ENABLE TRIGGER USER"
        )
        values = {
            "kind": "accounting_change",
            "keys": [key],
            "hashes": [digest],
            "operation": uuid4(),
        }
        connection.execute(SAVE, values)
        _refused(connection, RECLAIM, values, "premature_relay_reclaim")
        nested.rollback()


def test_closed_subject_keeps_one_signed_tombstone(stand_in: Source) -> None:
    """The tombstone costs 2 KiB, authenticates, and can't vouch for another change."""
    source, publisher = stand_in, stand_in.peer()
    source.call("grow", count=3, publisher=publisher)
    # Refund the peer first, so that its own subject has no further change.
    source.call("reclaim")
    source.call("grow", count=3)
    before = source.state()
    assert source.call("tombstone", subject=publisher) == {"found": False, "facts": None}
    assert source.call("reclaim", seal=publisher) == {"reclaimed": True}
    after = source.state()
    assert after["tombstones"] == before["tombstones"] + 1
    assert (before["control"] - after["control"]) % RELAY == RELAY - 2048
    found = source.call("tombstone", subject=publisher)
    assert found == {"found": True, "facts": {"fixture": True}}
    wrong = source.call("tombstone", subject=publisher, wrongChange=True)
    assert wrong == {"error": "journal_capture_pending"}
    with source.operator.begin() as connection:
        size = connection.execute(
            text(
                "SELECT max(octet_length(terminal_receipt::text)) "
                "FROM control.recovery_relay_tombstones"
            )
        ).scalar_one()
    assert size <= 1024


def test_reclaim_runs_when_storage_or_the_row_cap_is_full(stand_in: Source) -> None:
    """A full agent refuses ordinary work, reclaims, and then admits work again."""
    source = stand_in
    source.call("grow", count=6)
    relays = source.state()["relays"]
    assert source.call("grow", count=1, maxRelays=relays)["error"] == "journal_capacity_exceeded"
    assert source.call("reclaim", maxRelays=relays) == {"reclaimed": True}
    assert source.call("grow", count=1, maxRelays=relays) == {"grown": 1}

    source.call("grow", count=6)
    limit = 124 * 1048576
    prior = source.state()["control"]
    adjust = text("UPDATE control.storage_usage SET control_bytes=control_bytes+:amount")
    with source.operator.begin() as connection:
        connection.execute(adjust, {"amount": limit + RELAY - prior})
        connection.execute(adjust, {"amount": 2 * 1048576})
    try:
        # Deep in the safety reserve, the release still leaves the total too high.
        assert source.call("grow", count=1) == {"error": "rate_limited"}
        assert source.call("reclaim") == {"reclaimed": True}
        assert limit < source.state()["control"] < limit + 2 * 1048576
        assert source.call("grow", count=1) == {"error": "rate_limited"}
        with source.operator.begin() as connection:
            connection.execute(adjust, {"amount": -2 * 1048576})
        assert source.state()["control"] < limit
        assert source.call("grow", count=1) == {"grown": 1}
    finally:
        with source.operator.begin() as connection:
            total = connection.execute(
                text("SELECT control_bytes FROM control.storage_usage")
            ).scalar_one()
            added = limit + RELAY - prior + (2 * 1048576 if total > limit else 0)
            connection.execute(adjust, {"amount": -added})


def test_restore_accepts_only_the_owners_exact_reclaim_membership(source: Source) -> None:
    """The restore role check admits this one NOLOGIN role and still refuses the rest."""
    owner = f"{source.settings.database.name}_relay_reclaim"
    migrator = source.settings.database.role.replace("runtime_", "migrator_")
    expected = source.settings.database.model_copy(update={"role": migrator})

    def accepted() -> bool:
        try:
            with source.operator.begin() as connection:
                _role(connection, expected, owner=True)
        except ServiceFault as error:
            assert error.code == "unsafe_restore_database_role"
            return False
        return True

    assert accepted()
    with source.runtime.begin() as connection:
        _role(connection, source.settings.database, owner=False)
    for change, undo in (
        (f"GRANT pg_write_all_data TO {migrator}", f"REVOKE pg_write_all_data FROM {migrator}"),
        (f"GRANT pg_write_all_data TO {owner}", f"REVOKE pg_write_all_data FROM {owner}"),
        (f"ALTER ROLE {owner} LOGIN", f"ALTER ROLE {owner} NOLOGIN"),
        (
            f"GRANT {owner} TO {migrator} WITH ADMIN TRUE",
            f"REVOKE ADMIN OPTION FOR {owner} FROM {migrator}",
        ),
    ):
        with source.database.connect() as administrator:
            administrator.execute(change)
        try:
            assert not accepted(), change
        finally:
            with source.database.connect() as administrator:
                administrator.execute(undo)
        assert accepted(), undo
    # The reader and runtime side gets no exception at all.
    runtime = source.settings.database.role
    with source.database.connect() as administrator:
        administrator.execute(f"GRANT {owner} TO {runtime}")
    try:
        with (
            pytest.raises(ServiceFault, match="unsafe_restore_database_role"),
            source.runtime.begin() as connection,
        ):
            _role(connection, source.settings.database, owner=False)
    finally:
        with source.database.connect() as administrator:
            administrator.execute(f"REVOKE {owner} FROM {runtime}")


def test_existing_database_needs_the_operator_role_first(source: Source) -> None:
    """Migration 82 fails closed without its NOLOGIN owner and passes once it exists."""
    directory, database = source.database.directory, source.database
    for name in ("runtime", "migrator"):
        write_private(directory / f"upgrade.{name}.password", secrets.token_urlsafe(32))
    runtime = database.operator_settings().model_copy(
        update={
            "name": "service_upgrade",
            "role": "runtime_upgrade",
            "password_file": str(directory / "upgrade.runtime.password"),
        }
    )
    migrator = runtime.model_copy(
        update={
            "role": "migrator_upgrade",
            "password_file": str(directory / "upgrade.migrator.password"),
        }
    )
    provision_database(database.operator_settings(), runtime, migrator)
    owner = "service_upgrade_relay_reclaim"
    with database.connect() as connection:
        connection.execute(f"DROP ROLE {owner}")
    with pytest.raises(ServiceFault, match="relay_reclaim_role_required"):
        migrate(migrator)
    # A role that can log in is never accepted as the owner.
    with database.connect() as connection:
        connection.execute(f"CREATE ROLE {owner} LOGIN")
        connection.execute(f"GRANT {owner} TO migrator_upgrade WITH INHERIT TRUE, SET TRUE")
    with pytest.raises(ServiceFault, match="relay_reclaim_role_required"):
        migrate(migrator)
    with pytest.raises(ServiceFault, match="operator_provisioning_failed"):
        provision_relay_reclaim_role(database.operator_settings(), migrator)
    with database.connect() as connection:
        connection.execute(f"DROP ROLE {owner}")
    provision_relay_reclaim_role(database.operator_settings(), migrator)
    migrate(migrator)
    engine = create_pool(migrator, 1, control=False)
    try:
        with engine.begin() as connection:
            creatable = connection.execute(
                text("SELECT has_schema_privilege(:owner,'control','CREATE')"), {"owner": owner}
            ).scalar_one()
        assert creatable is False
    finally:
        engine.dispose()
