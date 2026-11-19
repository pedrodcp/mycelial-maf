"""Retain the independently published removal of each captured checkpoint's state."""

from alembic import op

revision = "0058_recovery_checkpoint_removal"
down_revision = "0057_recovery_worker_checkpoint"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Bind one immutable terminal receipt to an original captured checkpoint."""
    op.execute("""
    CREATE TABLE control.recovery_worker_checkpoint_removals (
        checkpoint_id uuid PRIMARY KEY
            REFERENCES control.recovery_worker_checkpoints(checkpoint_id),
        terminal_receipt jsonb NOT NULL CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072
            AND terminal_receipt->>'phase'='commit')
    );
    CREATE FUNCTION control.pin_worker_checkpoint_removal() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'immutable_worker_checkpoint_removal';
    END $$;
    CREATE TRIGGER immutable_worker_checkpoint_removal BEFORE UPDATE OR DELETE
        ON control.recovery_worker_checkpoint_removals FOR EACH ROW
        EXECUTE FUNCTION control.pin_worker_checkpoint_removal();
    REVOKE ALL ON control.recovery_worker_checkpoint_removals FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_worker_checkpoint_removal() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase independently published deletion evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
