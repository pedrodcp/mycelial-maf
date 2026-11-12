"""Pin source-owner registrations of separate network backup service identities."""

from alembic import op

revision = "0032_configuration_recipients"
down_revision = "0031_network_configuration"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Grant no runtime registration authority and bind each exact OIDC identity."""
    op.execute("""
    CREATE TABLE control.configuration_recipients (
        principal_id uuid PRIMARY KEY REFERENCES control.principals,
        network_id uuid NOT NULL,
        issuer varchar(2048) NOT NULL,
        subject varchar(256) NOT NULL,
        client_id varchar(256) NOT NULL,
        purpose text NOT NULL DEFAULT 'backup' CHECK(purpose='backup'),
        registered_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    REVOKE ALL ON control.configuration_recipients FROM PUBLIC;
    """)
    op.execute("""
    -- Preserve the independently registered public identity tuple, never its
    -- credentials or an inferred permission to copy network configuration.
    CREATE VIEW backup.configuration_recipients WITH (security_barrier=true) AS
        SELECT principal_id,network_id,issuer,subject,client_id,purpose,registered_at
        FROM control.configuration_recipients;
    REVOKE ALL ON backup.configuration_recipients FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never silently remove independent source-owner backup recipient decisions."""
    raise RuntimeError("service_schema_downgrade_not_supported")
