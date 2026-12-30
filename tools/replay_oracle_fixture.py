"""Compare a replayed control state with the source that made it, row by row.

A second fenced export of the source is the oracle. It is never registered in custody.
The replay runs the installed projection code on the registered baseline and on the
prefix that the installed reader verified. Only the transport and the target database
are replaced: other cases cover them (``test_restore_epoch_postgres.py`` and others).
"""

from __future__ import annotations

import json
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch
from uuid import uuid4

from sqlalchemy import Engine

from mycelial.services import restore_projection, restore_replay, restore_successor
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.recovery_baseline import FencedBaseline, capture_fenced_baseline
from mycelial.services.recovery_epoch_operator import _open_intents, release_source_fence
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.restore_baseline import BaselineEvidence
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.identity_fixture import write_private
from tools.recovery_baseline_fixture import (
    grant_reader_scopes,
    install_captured_baseline,
    read_verified_evidence,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_successor_fixture import successor_database
from tools.service_fixture import ServiceFixture

Rows = dict[tuple[str, str], dict[str, Any]]
# The columns that name one row. A name never uses a column that custody does not hold.
_NAMED_BY = ("_id", "_key", "name", "kind", "issuer", "reference", "singleton")
_NOT_HELD = {
    "inbox": {"external_id", "source_id"},
    "plan_steps": {"artifact_id", "step_id"},
    "work_searches": {"artifact_id", "name"},
}


class ReplayOracle:
    """Hold the registered baseline of one source and export its later state."""

    def __init__(
        self,
        journal: RecoveryJournalFixture,
        source: RestoreDrillDatabase | ServiceFixture,
        settings: ServiceSettings,
        directory: Path,
    ) -> None:
        """Provision the read-only exporter and register the first fenced baseline."""
        self._journal, self._directory, self._settings = journal, directory, settings
        self._operator: DatabaseSettings = source.operator_settings()
        password = source.directory / "oracle-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        self._exporter = settings.database.model_copy(
            update={"role": "oracle_exporter", "password_file": str(password)}
        )
        provision_backup_exporter(
            self._operator.model_copy(update={"name": self._exporter.name}), self._exporter
        )
        self._baseline = self._export("baseline")
        journal.stop_custodian()
        install_captured_baseline(journal, self._baseline)
        grant_reader_scopes(journal)
        journal.start_custodian()

    def _export(self, name: str) -> FencedBaseline:
        """Fence and export the source, then let this disposable source start again."""
        directory = self._directory / name
        directory.mkdir(mode=0o700)
        checkpoint = JournalCheckpoint.model_validate(
            self._journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        captured = capture_fenced_baseline(
            operator=self._operator,
            exporter=self._exporter,
            authority=AuthorityRef(kind="agent", id=self._journal.authority_id),
            checkpoint=checkpoint,
            directory=directory,
            enrollment_id=uuid4(),
        )
        release_source_fence(self._operator, self._exporter.name, captured, checkpoint)
        return captured

    def compare(self) -> tuple[Rows, Rows, dict[str, Any]]:
        """Return the source rows, the replayed rows and the counts of the projection."""
        observed = [(family, row) for family, row in self._export("observed").iter_records()]
        journal = read_verified_evidence(self._journal)
        baseline = BaselineEvidence(journal.checkpoint, self._baseline)
        target = _Target()

        @contextmanager
        def opened(*_: Any, **__: Any) -> Iterator[Any]:
            yield target, SimpleNamespace(restore_id=str(uuid4()))

        prior = {
            "acceptedHeadSequence": 0,
            "acceptedHeadHash": "0" * 64,
            "checkpointRevision": 0,
        }
        with (
            patch.object(restore_replay, "fetch_current_baseline", lambda *a, **k: baseline),
            patch.object(restore_replay, "read_restore_evidence", lambda *a, **k: journal),
            patch.object(restore_projection, "apply_restore_denials", lambda *a, **k: prior),
            patch.object(restore_projection, "open_restore_target", opened),
            patch.object(restore_projection, "_persist", lambda *a, **k: None),
            patch.object(restore_projection, "_create_projection", lambda *a, **k: None),
            patch.object(restore_projection, "restore_projection_status", lambda *a, **k: {}),
        ):
            restore_projection.apply_restore_snapshot(
                cast(Any, SimpleNamespace(reader_database=SimpleNamespace(role="reader"))),
                journal_profile=Path("/nonexistent"),
                directory=self._directory,
            )
        self._replayed, self._evidence, self._observed = target, journal, observed
        return _named(observed), _named(target.rows), target.state

    @contextmanager
    def successor(self, *, archive: bool = False) -> Iterator[tuple[Engine, dict[str, Any]]]:
        """Fill a new database on the same cluster from the last replay (ticket 50).

        ``archive`` fills it from the last source rows, as if the backup was made after all
        work ended. Only the read of the quarantine database is replaced; another case
        covers it.
        """
        state = self._replayed.state
        status = {
            "restoreId": str(uuid4()),
            "backupId": str(uuid4()),
            "acceptedHeadSequence": state["sequence"],
            "acceptedHeadHash": state["hash"],
            "projectionRoot": state["root"],
            "deferredTransitions": state["deferred"],
        }
        unknown = [
            signed.record.data.model_dump(mode="json") for signed in _open_intents(self._evidence)
        ]
        later = [
            signed.record.data.model_dump(mode="json")
            for signed in self._evidence.records
            if signed.record.phase == "commit" and signed.record.sequence > state["cut"]
        ]
        rows = self._observed if archive else self._replayed.rows
        if archive:
            unknown, later = [], []
        name = "successor_archive" if archive else "successor"
        with (
            successor_database(self._operator, self._directory, self._settings, name) as (
                _,
                engine,
            ),
            patch.object(restore_successor, "_read", lambda *a: (status, list(rows))),
            patch.object(restore_successor, "_unknown", lambda *a: unknown),
            patch.object(restore_successor, "_later", lambda *a: later),
        ):
            yield (
                engine,
                restore_successor.prepare_successor(
                    cast(Any, None), engine, self._settings, closed_epoch=1
                ),
            )


class _Target:
    """Collect the rows that the projection writes, in place of a quarantine database."""

    def __init__(self) -> None:
        self.rows: list[tuple[str, dict[str, Any]]] = []
        self.state: dict[str, Any] = {}

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> Any:
        sql, values = str(statement), parameters or {}
        if "INSERT INTO quarantine.projection_records" in sql:
            self.rows.append((values["family"], json.loads(values["record"])))
        elif "INSERT INTO quarantine.projection_state" in sql:
            self.state = values
        return SimpleNamespace(
            scalar_one_or_none=lambda: None, scalar_one=lambda: datetime.now(UTC)
        )


def _named(rows: list[tuple[str, dict[str, Any]]]) -> Rows:
    named: Rows = {}
    for family, row in rows:
        identity = {
            key: value
            for key, value in row.items()
            if key.endswith(_NAMED_BY)
            and key not in _NOT_HELD.get(family, ())
            and isinstance(value, (str, int))
        }
        key = (family, json.dumps(identity, sort_keys=True))
        if key in named:
            columns = ",".join(sorted(row))
            raise RuntimeError(f"replay_oracle_ambiguous_row:{family}:{columns}")
        named[key] = json.loads(json.dumps(row, default=str))
    return named


def differences(source: Rows, replayed: Rows) -> dict[str, set[str]]:
    """Name each family and column that differs, without private values."""
    found: dict[str, set[str]] = {}
    for key in source.keys() | replayed.keys():
        before, after = source.get(key), replayed.get(key)
        if before is None or after is None:
            found.setdefault(key[0], set()).add("+row" if before is None else "-row")
            continue
        changed = {
            name for name in before.keys() | after.keys() if before.get(name) != after.get(name)
        }
        if changed:
            found.setdefault(key[0], set()).update(changed)
    return found
