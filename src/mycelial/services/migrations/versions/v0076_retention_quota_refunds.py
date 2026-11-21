"""Hold exact removal refunds until their owning accounting changes are recorded."""

from alembic import op

revision = "0076_retention_quota_refunds"
down_revision = "0075_proof_replay_quota"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Defer logical quota reuse without making deletion depend on custody."""
    op.execute("""
    ALTER TABLE control.retention_removals
        ADD COLUMN quota_refund_id uuid UNIQUE,
        ADD COLUMN quota_storage_bytes bigint NOT NULL DEFAULT 0 CHECK(quota_storage_bytes>=0),
        ADD COLUMN quota_publisher_id uuid,
        ADD COLUMN quota_publisher_change_id uuid UNIQUE,
        ADD COLUMN quota_publisher_bytes bigint NOT NULL DEFAULT 0 CHECK(quota_publisher_bytes>=0),
        ADD COLUMN quota_applied_at timestamptz,
        ADD CHECK((quota_refund_id IS NOT NULL) =
            (quota_storage_bytes>0 OR quota_publisher_bytes>0)),
        ADD CHECK(quota_applied_at IS NULL OR quota_refund_id IS NOT NULL),
        ADD CHECK((quota_publisher_id IS NOT NULL) = (quota_publisher_bytes>0)
            AND (quota_publisher_change_id IS NOT NULL) = (quota_publisher_bytes>0));
    CREATE INDEX retention_quota_refunds_due
        ON control.retention_removals(removed_at,quota_refund_id)
        WHERE quota_refund_id IS NOT NULL AND quota_applied_at IS NULL;

    ALTER FUNCTION control.prove_retention_removal(text,text,timestamptz,bigint)
        RENAME TO prove_retention_removal_before_quota_hold;
    CREATE FUNCTION control.prove_retention_removal(k text,key text,expiry timestamptz,bytes bigint)
    RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE prior_payload bigint; released bigint; publisher uuid; publisher_credit bigint:=0;
        source_id uuid; previously_confirmed boolean;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment) THEN
            PERFORM control.prove_retention_removal_before_quota_hold(k,key,expiry,bytes);
            RETURN;
        END IF;
        SELECT payload_bytes INTO STRICT prior_payload FROM control.storage_usage
            WHERE singleton FOR UPDATE;
        SELECT EXISTS(SELECT FROM control.retention_removals
            WHERE kind=k AND record_key=key) INTO previously_confirmed;
        PERFORM control.prove_retention_removal_before_quota_hold(k,key,expiry,bytes);
        SELECT prior_payload-payload_bytes INTO STRICT released FROM control.storage_usage
            WHERE singleton;

        -- The network cleaner already debited the exact original publisher in
        -- this locked transaction. Restore its hold before leaving the owner.
        IF k='network_configuration' AND bytes>0 THEN
            SELECT publisher_principal_id INTO STRICT publisher
                FROM control.network_configuration_retention WHERE body_id=key::uuid;
            publisher_credit:=bytes;
            UPDATE control.publication_usage SET payload_bytes=payload_bytes+publisher_credit
                WHERE principal_id=publisher;
            IF NOT FOUND THEN RAISE EXCEPTION 'publication_accounting_unavailable'; END IF;
        END IF;
        IF released<=0 AND publisher_credit=0 THEN RETURN; END IF;
        UPDATE control.storage_usage SET payload_bytes=prior_payload WHERE singleton;
        UPDATE control.retention_removals SET quota_refund_id=gen_random_uuid(),
            quota_storage_bytes=released,quota_publisher_id=publisher,
            quota_publisher_change_id=CASE WHEN publisher IS NOT NULL THEN gen_random_uuid() END,
            quota_publisher_bytes=publisher_credit
            WHERE kind=k AND record_key=key AND quota_refund_id IS NULL
                AND delete_by=expiry AND payload_bytes_reclaimed=bytes AND NOT previously_confirmed;
        IF NOT FOUND THEN
            -- The prepaid record is missing or its first refund already exists.
            -- Keep both charges and never synthesize a second confirmed release.
            SELECT instance_id INTO STRICT source_id FROM control.instance WHERE singleton;
            INSERT INTO control.recovery_accounting_gaps(family,subject,first_change_id)
                VALUES('storage_usage',source_id,gen_random_uuid()) ON CONFLICT DO NOTHING;
            IF publisher IS NOT NULL THEN
                INSERT INTO control.recovery_accounting_gaps(family,subject,first_change_id)
                    VALUES('publication_usage',publisher,gen_random_uuid()) ON CONFLICT DO NOTHING;
            END IF;
        END IF;
    END $$;

    CREATE FUNCTION control.apply_retention_quota_refund(id uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE r control.retention_removals%ROWTYPE; instance_quota record; publisher_quota record;
        source_id uuid; storage_proof jsonb; publisher_proof jsonb; overhead integer;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment
            WHERE database_role=session_user) THEN
            RAISE EXCEPTION 'retention_quota_source_required' USING ERRCODE='42501';
        END IF;
        SELECT control_bytes,proof_replay_bytes,payload_bytes INTO STRICT instance_quota
            FROM control.storage_usage WHERE singleton FOR UPDATE;
        SELECT * INTO STRICT r FROM control.retention_removals WHERE quota_refund_id=id FOR UPDATE;
        IF r.quota_applied_at IS NOT NULL THEN RETURN; END IF;
        SELECT instance_id INTO STRICT source_id FROM control.instance WHERE singleton;
        overhead:=CASE WHEN r.quota_publisher_id IS NULL THEN 32768 ELSE 65536 END;
        SELECT capsule INTO STRICT storage_proof FROM control.recovery_accounting_changes
            WHERE change_id=id AND family='storage_usage' AND subject=source_id
                AND mutation_xid=pg_current_xact_id()::text AND terminal_receipt IS NULL;
        IF storage_proof#>>'{plan,operation}' IS DISTINCT FROM 'storage_adjustment'
            OR storage_proof#>>'{plan,ownerOperationId}' IS DISTINCT FROM id::text
            OR (storage_proof#>>'{plan,before,controlBytes}')::bigint IS DISTINCT FROM
                instance_quota.control_bytes-instance_quota.proof_replay_bytes
            OR (storage_proof#>>'{plan,before,payloadBytes}')::bigint IS DISTINCT FROM
                instance_quota.payload_bytes
            OR (storage_proof#>>'{after,controlCharged}')::bigint IS DISTINCT FROM overhead
            OR (storage_proof#>>'{after,payloadReleased}')::bigint IS DISTINCT FROM
                r.quota_storage_bytes
            OR (storage_proof#>>'{after,controlBytes}')::bigint IS DISTINCT FROM
                instance_quota.control_bytes-instance_quota.proof_replay_bytes+overhead
            OR (storage_proof#>>'{after,payloadBytes}')::bigint IS DISTINCT FROM
                instance_quota.payload_bytes-r.quota_storage_bytes
            OR instance_quota.control_bytes+overhead>134217728
            OR instance_quota.payload_bytes<r.quota_storage_bytes THEN
            RAISE EXCEPTION 'retention_quota_storage_mismatch';
        END IF;
        IF r.quota_publisher_id IS NOT NULL THEN
            SELECT control_bytes,payload_bytes INTO STRICT publisher_quota
                FROM control.publication_usage WHERE principal_id=r.quota_publisher_id FOR UPDATE;
            SELECT capsule INTO STRICT publisher_proof FROM control.recovery_accounting_changes
                WHERE change_id=r.quota_publisher_change_id AND family='publication_usage'
                    AND subject=r.quota_publisher_id
                    AND mutation_xid=pg_current_xact_id()::text AND terminal_receipt IS NULL;
            IF publisher_proof#>>'{plan,operation}' IS DISTINCT FROM 'publisher_adjustment'
                OR publisher_proof#>>'{plan,ownerOperationId}' IS DISTINCT FROM id::text
                OR (publisher_proof#>>'{plan,before,controlBytes}')::bigint IS DISTINCT FROM
                    publisher_quota.control_bytes
                OR (publisher_proof#>>'{plan,before,payloadBytes}')::bigint IS DISTINCT FROM
                    publisher_quota.payload_bytes
                OR (publisher_proof#>>'{after,payloadReleased}')::bigint IS DISTINCT FROM
                    r.quota_publisher_bytes
                OR (publisher_proof#>>'{after,controlBytes}')::bigint IS DISTINCT FROM
                    publisher_quota.control_bytes
                OR (publisher_proof#>>'{after,payloadBytes}')::bigint IS DISTINCT FROM
                    publisher_quota.payload_bytes-r.quota_publisher_bytes
                OR publisher_quota.payload_bytes<r.quota_publisher_bytes THEN
                RAISE EXCEPTION 'retention_quota_publisher_mismatch';
            END IF;
            UPDATE control.publication_usage SET payload_bytes=payload_bytes-r.quota_publisher_bytes
                WHERE principal_id=r.quota_publisher_id;
        END IF;
        UPDATE control.storage_usage SET control_bytes=control_bytes+overhead,
            payload_bytes=payload_bytes-r.quota_storage_bytes WHERE singleton;
        UPDATE control.retention_removals SET quota_applied_at=clock_timestamp()
            WHERE quota_refund_id=id;
    END $$;
    REVOKE ALL ON FUNCTION control.prove_retention_removal(text,text,timestamptz,bigint),
        control.prove_retention_removal_before_quota_hold(text,text,timestamptz,bigint),
        control.apply_retention_quota_refund(uuid) FROM PUBLIC;
    """)


def downgrade() -> None:
    """Keep exact removal holds and their original accounting evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
