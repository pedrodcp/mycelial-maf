"""Retain source-local inline-deletion publication progress without granting authority."""

from alembic import op

revision = "0036_recovery_deletion"
down_revision = "0035_recovery_revocation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep fixed identity pins and receipts immutable and within charged storage."""
    op.execute("""
    CREATE TABLE control.recovery_deletion_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$')
    );
    CREATE TABLE control.recovery_deletion_publications (
        content_id uuid PRIMARY KEY REFERENCES control.retained_contents(content_id),
        terminal_receipt jsonb NOT NULL CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_deletion_publication() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'immutable_deletion_publication';
    END $$;
    CREATE TRIGGER immutable_deletion_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_deletion_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_deletion_publication();
    CREATE TRIGGER immutable_deletion_publication BEFORE UPDATE OR DELETE
        ON control.recovery_deletion_publications FOR EACH ROW
        EXECUTE FUNCTION control.pin_deletion_publication();
    REVOKE ALL ON control.recovery_deletion_enrollment,control.recovery_deletion_publications
        FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_deletion_publication() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase published denial/removal history with a blind schema rollback."""
    raise RuntimeError("service_schema_downgrade_not_supported")
