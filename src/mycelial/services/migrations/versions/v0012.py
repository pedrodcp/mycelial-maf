"""Retain observed readiness credit and monotonic capacity snapshots."""

from alembic import op

revision = "0012_scheduling"
down_revision = "0011_workers"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add scheduler state without changing accepted terms or reclaiming existing jobs."""
    op.execute("""
    ALTER TABLE control.work_capacity ADD COLUMN revision bigint NOT NULL DEFAULT 0;
    CREATE FUNCTION control.advance_capacity_revision() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN NEW.revision := OLD.revision + 1; RETURN NEW; END $$;
    CREATE TRIGGER capacity_revision BEFORE UPDATE ON control.work_capacity
        FOR EACH ROW EXECUTE FUNCTION control.advance_capacity_revision();
    CREATE TABLE control.task_scheduling (
        task_id uuid PRIMARY KEY REFERENCES control.work_tasks(task_id),
        base_priority integer NOT NULL CHECK(base_priority BETWEEN 0 AND 3),
        eligible_microseconds bigint NOT NULL DEFAULT 0 CHECK(eligible_microseconds>=0),
        active_microseconds bigint,
        priority_ceiling integer NOT NULL CHECK(priority_ceiling BETWEEN base_priority AND 3),
        priority_age_seconds bigint NOT NULL CHECK(priority_age_seconds>0),
        ready_at timestamptz, observed_at timestamptz, observer varchar(128)
    );
    CREATE INDEX task_ready_order ON control.task_scheduling
        ((LEAST(priority_ceiling,
                base_priority+eligible_microseconds/1000000/priority_age_seconds)) DESC,
         ready_at,task_id)
        WHERE ready_at IS NOT NULL;
    """)


def downgrade() -> None:
    """Do not erase earned waiting credit or capacity evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
