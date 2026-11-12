"""Expose narrow read-only backup projections without granting payload-table access."""

from alembic import op

revision = "0027_control_backup_views"
down_revision = "0026_configuration_retention"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep owner configuration eligibility inside migrator-owned barrier views."""
    op.execute("""
    CREATE SCHEMA backup;
    REVOKE ALL ON SCHEMA backup FROM PUBLIC;
    CREATE VIEW backup.snapshot_header WITH (security_barrier=true) AS
        SELECT i.instance_id,i.kind,i.owner_id,i.network_id,
            p.configuration_seconds,a.version_num AS schema_revision,
            -- A recovery watermark must not postdate the transaction whose
            -- earlier role/catalog queries established its MVCC snapshot.
            -- This conservative time can precede included records committed
            -- between transaction start and its first snapshot-taking query.
            transaction_timestamp() AS snapshot_at
        FROM control.instance i CROSS JOIN control.retention_policy p
            CROSS JOIN control.alembic_version a WHERE i.singleton AND p.singleton;
    CREATE VIEW backup.instance WITH (security_barrier=true) AS
        SELECT singleton,instance_id,kind,owner_id,network_id FROM control.instance;
    CREATE VIEW backup.principals WITH (security_barrier=true) AS
        SELECT principal_id,issuer,subject,client_id,kind,scopes,enabled,
            owner_id,agent_id,network_id FROM control.principals;
    CREATE VIEW backup.definitions WITH (security_barrier=true) AS
        SELECT name,version,sha256,kind,body_id FROM control.definitions;
    CREATE VIEW backup.configuration_metadata WITH (security_barrier=true) AS
        SELECT d.body_id,d.name,d.version,d.sha256,d.kind,r.collected_at,
            r.original_delete_by,r.effective_delete_by,p.configuration_seconds,
            EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='configuration_body' AND q.record_key=d.body_id::text)
                AS quarantined
        FROM control.definitions d LEFT JOIN control.configuration_retention r USING(body_id)
            CROSS JOIN control.retention_policy p WHERE p.singleton;
    CREATE VIEW backup.configuration_bodies WITH (security_barrier=true) AS
        SELECT d.body_id,d.name,d.version,d.sha256,d.kind,r.collected_at,
            r.original_delete_by,
            least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') AS delete_by,
            b.registration
        FROM control.definitions d JOIN control.configuration_retention r USING(body_id)
            JOIN payload.definition_bodies b USING(body_id)
            CROSS JOIN control.retention_policy p CROSS JOIN control.instance i
        WHERE p.singleton AND i.singleton AND i.kind='agent'
            AND p.configuration_seconds IS NOT NULL
            AND r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
            AND r.effective_delete_by IS NOT NULL
            AND least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second')>statement_timestamp()
            AND b.registration->>'kind'=d.kind
            -- Identity locations differ between the closed definition kinds.
            -- Registration and first-collection metadata establish local owner
            -- custody; do not invent policy-only fields on another body type.
            AND CASE
                WHEN d.kind IN ('planning_method','goal_type') THEN
                    b.registration#>>'{body,definitionRef,name}'=d.name
                    AND b.registration#>>'{body,definitionRef,version}'=d.version
                    AND b.registration#>>'{body,definitionRef,sha256}'=d.sha256
                WHEN d.kind='custom_handler' THEN
                    b.registration#>>'{body,handlerRef,name}'=d.name
                    AND b.registration#>>'{body,handlerRef,version}'=d.version
                    AND b.registration#>>'{body,handlerRef,sha256}'=d.sha256
                WHEN d.kind IN ('policy','limits','renewal_policy','capability') THEN
                    b.registration#>>'{body,name}'=d.name
                    AND b.registration#>>'{body,version}'=d.version
                ELSE false END
            AND CASE
                WHEN d.kind IN ('policy','renewal_policy') THEN
                    b.registration#>>'{body,agentId}'=i.instance_id::text
                    AND b.registration#>>'{body,ownerId}'=i.owner_id::text
                WHEN d.kind='capability' THEN
                    b.registration#>>'{body,providerAgentId}'=i.instance_id::text
                WHEN d.kind IN ('limits','planning_method','goal_type','custom_handler') THEN true
                ELSE false END
            AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='configuration_body' AND q.record_key=d.body_id::text);
    REVOKE ALL ON ALL TABLES IN SCHEMA backup FROM PUBLIC;
    """)


def downgrade() -> None:
    """Refuse a schema rollback that could invalidate authenticated backup identities."""
    raise RuntimeError("service_schema_downgrade_not_supported")
