"""Check the migration job's rules that need no database."""

from __future__ import annotations

from pathlib import Path

import pytest

from mycelial.services import schema_migration
from mycelial.services.control_backup_v107 import SOURCE_COLUMNS
from mycelial.services.database import SCHEMA_REVISION
from mycelial.services.recovery_journal import BaselineManifest
from mycelial.services.restore_records import SUPPORTED_FAMILIES
from mycelial.services.settings import ServiceFault
from tools.schema_drill import write_revisions


def test_each_protected_value_exists_in_the_reviewed_schema() -> None:
    for group in (schema_migration._USAGE, schema_migration._IDENTITIES):
        for table, columns in group.items():
            assert set(columns) <= set(SOURCE_COLUMNS[table]), table


def test_a_baseline_can_count_each_family() -> None:
    limits = BaselineManifest.model_fields["familyCounts"].metadata
    assert [limit.max_length for limit in limits] == [len(SUPPORTED_FAMILIES)]


def test_each_new_revision_names_its_phase_and_the_build_knows_the_newest() -> None:
    _, scripts = schema_migration._scripts()
    assert scripts.get_heads() == [SCHEMA_REVISION]
    for script in scripts.walk_revisions():
        phase = schema_migration._phase(script)
        if script.revision > "0106_restored_event_holds":
            assert hasattr(script.module, "phase")
        else:
            assert phase == "contract"


def test_the_steps_go_forward_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    revisions = write_revisions(tmp_path, "expand", "backfill", "contract")
    monkeypatch.setattr(
        schema_migration,
        "VERSION_DIRECTORIES",
        [*schema_migration.VERSION_DIRECTORIES, tmp_path],
    )
    _, scripts = schema_migration._scripts()
    steps = schema_migration._steps(scripts, SCHEMA_REVISION)
    assert [step.revision for step in steps] == revisions
    assert [schema_migration._phase(step) for step in steps] == ["expand", "backfill", "contract"]
    assert schema_migration._steps(scripts, revisions[-1]) == []
    with pytest.raises(ServiceFault, match="schema_newer_than_build"):
        schema_migration._steps(scripts, "9999_later")


@pytest.mark.parametrize(
    ("old", "new"),
    [('phase = "expand"', 'phase = "backfill"'), ('phase = "expand"', 'phase = "other"')],
)
def test_an_unclear_phase_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, old: str, new: str
) -> None:
    write_revisions(tmp_path, "expand")
    path = next(tmp_path.glob("v*.py"))
    path.write_text(path.read_text().replace(old, new))
    monkeypatch.setattr(
        schema_migration,
        "VERSION_DIRECTORIES",
        [*schema_migration.VERSION_DIRECTORIES, tmp_path],
    )
    _, scripts = schema_migration._scripts()
    with pytest.raises(ServiceFault, match="invalid_migration_revision"):
        schema_migration._phase(schema_migration._steps(scripts, SCHEMA_REVISION)[0])
