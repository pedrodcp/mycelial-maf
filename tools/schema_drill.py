"""Run the installed commands with extra schema revisions that only a test uses.

``python -m tools.schema_drill DIRECTORY database migrate ...`` adds the revision files of
DIRECTORY after the revisions of the package. The build then acts as a later release. The
drill rows live in their own database schema, so the reviewed control tables do not change.
"""

from __future__ import annotations

import sys
from pathlib import Path

from mycelial import cli
from mycelial.services import database, schema_migration

ROWS = 1000
BATCH = 100

_REVISION = '''"""{name}: a revision that only a test uses."""
from pathlib import Path
import time
from alembic import op
from sqlalchemy import text

revision = "{revision}"
down_revision = "{parent}"
branch_labels = None
depends_on = None
phase = "{phase}"


def upgrade():
    op.execute("""{sql}""")


def downgrade():
    raise RuntimeError("service_schema_downgrade_not_supported")
'''
_BACKFILL = f"""

def backfill(connection, cursor):
    last = 0 if cursor is None else cursor["id"]
    connection.execute(text(
        "UPDATE drill.items SET label='item '||id,changes=changes+1 "
        "WHERE id>:last AND id<=:last+{BATCH}"), {{"last": last}})
    pause = Path(__file__).with_name("pause")
    if last >= {BATCH * 3} and pause.exists():
        # The test stops this process here, with one batch that is not committed.
        pause.with_name("reached").touch()
        time.sleep(120)
    return None if last + {BATCH} >= {ROWS} else {{"id": last + {BATCH}}}
"""  # noqa: S608 - fixed numbers in a test revision
STEPS = {
    "expand": (
        "expand",
        "CREATE SCHEMA drill; CREATE TABLE drill.items(id integer PRIMARY KEY,label text,"
        "changes integer NOT NULL DEFAULT 0); "
        f"INSERT INTO drill.items(id) SELECT generate_series(1,{ROWS});",
    ),
    "backfill": ("backfill", "CREATE INDEX items_label ON drill.items(label);"),
    "contract": ("contract", "ALTER TABLE drill.items ALTER COLUMN label SET NOT NULL;"),
    "later": ("contract", "COMMENT ON SCHEMA drill IS 'later';"),
    # Each of these must be refused by the checks of the job.
    "lost_usage": ("contract", "UPDATE control.storage_usage SET control_bytes=0;"),
    "settled_action": ("contract", "UPDATE control.broker_actions SET state='settled';"),
    "lost_contract": ("contract", "DELETE FROM control.work_contracts;"),
    "unreviewed_table": ("contract", "CREATE TABLE control.unreviewed(id integer);"),
    "open_constraint": (
        "contract",
        "ALTER TABLE payload.deliveries ADD CONSTRAINT late CHECK(id IS NOT NULL) NOT VALID;",
    ),
    "broken": ("contract", "SELECT 1/0;"),
}


def write_revisions(directory: Path, *names: str) -> list[str]:
    """Write one file for each named step, and return the revisions in their order."""
    directory.mkdir(exist_ok=True)
    parent, revisions = database.SCHEMA_REVISION, []
    for number, name in enumerate(names, 9001):
        phase, sql = STEPS[name]
        revision = f"{number}_{name}"
        content = _REVISION.format(
            name=name, revision=revision, parent=parent, phase=phase, sql=sql
        )
        (directory / f"v{revision}.py").write_text(
            content + (_BACKFILL if phase == "backfill" else "")
        )
        revisions.append(revision)
        parent = revision
    return revisions


def main() -> int:
    """Act as the build whose newest revision is the last file of the directory."""
    directory = Path(sys.argv[1])
    schema_migration.VERSION_DIRECTORIES.append(directory)
    revisions = sorted(path.stem[1:] for path in directory.glob("v9*.py"))
    database.SCHEMA_REVISION = revisions[-1]
    sys.argv = ["mycelial", *sys.argv[2:]]
    return cli.main()


if __name__ == "__main__":
    raise SystemExit(main())
