"""Stage exact mandatory cleanup costs inside the live control cap."""

from alembic import op

revision = "0077_retention_metadata"
down_revision = "0076_retention_quota_refunds"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Protect one open and one frozen batch of retained metadata charges."""
    op.execute("""
    ALTER TABLE control.storage_usage
        ADD COLUMN retention_metadata_bytes bigint NOT NULL DEFAULT 0
            CHECK(retention_metadata_bytes>=0),
        ADD CHECK(proof_replay_bytes+retention_metadata_bytes<=control_bytes);
    ALTER TABLE control.retention_removals
        ADD COLUMN quota_can_fuse_metadata boolean NOT NULL DEFAULT false,
        ADD CHECK(NOT quota_can_fuse_metadata OR quota_refund_id IS NOT NULL);
    ALTER TABLE control.retention_health
        ADD COLUMN quota_open_bytes bigint NOT NULL DEFAULT 0
            CHECK(quota_open_bytes BETWEEN 0 AND 134217728),
        ADD COLUMN quota_open_sha256 varchar(64) NOT NULL DEFAULT repeat('0',64)
            CHECK(quota_open_sha256~'^[0-9a-f]{64}$'),
        ADD COLUMN quota_frozen_id uuid,
        ADD COLUMN quota_frozen_bytes bigint NOT NULL DEFAULT 0
            CHECK(quota_frozen_bytes BETWEEN 0 AND 134217728),
        ADD COLUMN quota_frozen_sha256 varchar(64)
            CHECK(quota_frozen_sha256~'^[0-9a-f]{64}$'),
        ADD COLUMN quota_frozen_applied boolean NOT NULL DEFAULT false,
        ADD COLUMN quota_metadata_gap boolean NOT NULL DEFAULT false,
        ADD CHECK((quota_frozen_id IS NOT NULL)=(quota_frozen_bytes>0)
            AND (quota_frozen_id IS NOT NULL)=(quota_frozen_sha256 IS NOT NULL)
            AND (NOT quota_frozen_applied OR quota_frozen_id IS NOT NULL));

    CREATE FUNCTION control.note_retention_metadata_gap() RETURNS void
    LANGUAGE sql SET search_path=pg_catalog,control AS $$
        UPDATE control.retention_health SET quota_metadata_gap=true WHERE singleton
            AND EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment)
    $$;
    CREATE FUNCTION control.stage_retention_metadata(kind text,ref text,amount bigint) RETURNS void
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment) THEN
            RETURN;
        END IF;
        IF amount IS DISTINCT FROM (CASE kind WHEN 'report' THEN 4096
            WHEN 'quarantine' THEN 1024 WHEN 'tombstone' THEN 1024 WHEN 'removal' THEN 1024 END)
            OR amount IS NULL OR ref IS NULL OR octet_length(ref)>4096 THEN
            RAISE EXCEPTION 'invalid_retention_metadata_charge';
        END IF;
        -- The immutable owner record and the physical charge already belong to
        -- this transaction. Only the eligibility for business accounting moves.
        UPDATE control.storage_usage
            SET retention_metadata_bytes=retention_metadata_bytes+amount WHERE singleton;
        UPDATE control.retention_health SET quota_open_bytes=quota_open_bytes+amount,
            quota_open_sha256=encode(sha256(convert_to(jsonb_build_array(
                quota_open_sha256,kind,ref,amount)::text,'UTF8')),'hex') WHERE singleton;
    END $$;

    CREATE FUNCTION control.charge_retention_metadata_row() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE charge_kind text; charge_ref text; amount bigint;
    BEGIN
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        IF TG_TABLE_NAME='deletion_reports' THEN
            IF EXISTS(SELECT FROM control.deletion_reports WHERE artifact_id=NEW.artifact_id)
                OR EXISTS(SELECT FROM control.recovery_file_collection_outbox
                    WHERE content_id=NEW.artifact_id UNION ALL
                    SELECT FROM control.recovery_received_collections
                    WHERE content_id=NEW.artifact_id) THEN RETURN NEW;
            END IF;
            charge_kind:='report';
            charge_ref:=NEW.report_id::text;
            amount:=4096;
        ELSIF TG_TABLE_NAME='retention_quarantine' THEN
            IF EXISTS(SELECT FROM control.retention_quarantine
                WHERE kind=NEW.kind AND record_key=NEW.record_key) THEN RETURN NEW; END IF;
            charge_kind:='quarantine';
            charge_ref:=jsonb_build_array(NEW.kind,NEW.record_key)::text;
            amount:=1024;
        ELSE RAISE EXCEPTION 'invalid_retention_metadata_owner'; END IF;
        UPDATE control.storage_usage SET control_bytes=control_bytes+amount
            WHERE singleton AND control_bytes+amount<=134217728;
        IF NOT FOUND THEN
            -- No positive charge may exceed the live cap. Skip the optional
            -- evidence, keep deletion/restriction, and record uncertainty.
            IF charge_kind='quarantine' THEN
                UPDATE control.retention_health SET capture_gap=true WHERE singleton;
            END IF;
            PERFORM control.note_retention_metadata_gap();
            RETURN NULL;
        END IF;
        PERFORM control.stage_retention_metadata(charge_kind,charge_ref,amount);
        RETURN NEW;
    END $$;
    CREATE TRIGGER charge_deletion_report BEFORE INSERT ON control.deletion_reports
        FOR EACH ROW EXECUTE FUNCTION control.charge_retention_metadata_row();
    CREATE TRIGGER charge_retention_quarantine BEFORE INSERT ON control.retention_quarantine
        FOR EACH ROW EXECUTE FUNCTION control.charge_retention_metadata_row();

    CREATE FUNCTION control.stage_retention_tombstone() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        -- The existing owning SQL charges only a first, unprepaid tombstone.
        -- This deferred trigger runs after that charge, in the same transaction.
        IF NOT EXISTS(SELECT FROM control.recovery_retention_records
            WHERE record_kind IN ('inbox','outbox') AND record_id=NEW.delivery_id) THEN
            PERFORM control.stage_retention_metadata('tombstone',NEW.delivery_id::text,1024);
        END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER stage_retention_tombstone AFTER INSERT ON control.delivery_tombstones
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.stage_retention_tombstone();

    ALTER FUNCTION control.prove_retention_removal(text,text,timestamptz,bigint)
        RENAME TO prove_retention_removal_before_metadata;
    CREATE FUNCTION control.prove_retention_removal(k text,key text,expiry timestamptz,bytes bigint)
    RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE prior_control bigint; charged bigint; recorded boolean; prepaid boolean; publisher uuid;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment) THEN
            PERFORM control.prove_retention_removal_before_metadata(k,key,expiry,bytes);
            RETURN;
        END IF;
        SELECT control_bytes INTO STRICT prior_control FROM control.storage_usage
            WHERE singleton FOR UPDATE;
        SELECT EXISTS(SELECT FROM control.retention_removals
            WHERE kind=k AND record_key=key) INTO recorded;
        IF k IN ('inbox','outbox') AND NOT EXISTS(SELECT FROM control.delivery_tombstones
            WHERE delivery_id::text=key) THEN
            PERFORM control.note_retention_metadata_gap();
        END IF;
        IF NOT recorded AND prior_control+1024>134217728 THEN
            IF k IN ('registered_content','artifact','checkpoint') THEN
                SELECT k<>'checkpoint' AND EXISTS(
                    SELECT FROM control.recovery_file_collection_outbox
                    WHERE content_id::text=key UNION ALL
                    SELECT FROM control.recovery_received_collections WHERE content_id::text=key)
                    INTO prepaid;
            ELSE
                SELECT EXISTS(SELECT FROM control.recovery_retention_records
                    WHERE record_kind=k AND record_id=control.record_retention_ref(k,key))
                    INTO prepaid;
            END IF;
            IF NOT prepaid THEN
                -- The owner already removed the expired payload. Both original
                -- quota charges stay occupied if its local proof cannot fit.
                IF k='network_configuration' AND bytes>0 THEN
                    SELECT publisher_principal_id INTO STRICT publisher
                        FROM control.network_configuration_retention WHERE body_id=key::uuid;
                    UPDATE control.publication_usage SET payload_bytes=payload_bytes+bytes
                        WHERE principal_id=publisher;
                    IF NOT FOUND THEN RAISE EXCEPTION 'publication_accounting_unavailable'; END IF;
                END IF;
                UPDATE control.retention_health SET capture_gap=true WHERE singleton
                    AND EXISTS(SELECT FROM control.recovery_retention_enrollment);
                PERFORM control.note_retention_metadata_gap();
                RETURN;
            END IF;
        END IF;
        PERFORM control.prove_retention_removal_before_metadata(k,key,expiry,bytes);
        SELECT control_bytes-prior_control INTO STRICT charged FROM control.storage_usage
            WHERE singleton;
        IF charged<>0 THEN
            PERFORM control.stage_retention_metadata('removal',
                jsonb_build_array(k,key,expiry)::text,charged);
        END IF;
        IF NOT recorded THEN
            UPDATE control.retention_removals SET quota_can_fuse_metadata=true
                WHERE kind=k AND record_key=key AND quota_refund_id IS NOT NULL;
        END IF;
    END $$;
    """)

    op.execute("""
    ALTER TABLE control.goal_evaluations ADD COLUMN quota_operation_id uuid,
        ADD COLUMN quota_event_operation_id uuid;
    CREATE INDEX accounting_change_mutation ON control.recovery_accounting_changes(mutation_xid);
    CREATE FUNCTION control.verify_goal_evaluation_quota() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE creation_owner uuid; event_owner uuid:=NEW.quota_event_operation_id;
    BEGIN
        IF TG_OP='INSERT' THEN
            creation_owner:=NEW.quota_operation_id;
        ELSE
            IF NEW.quota_operation_id IS DISTINCT FROM OLD.quota_operation_id
                OR (OLD.quota_event_operation_id IS NOT NULL AND event_owner IS NULL) THEN
                RAISE EXCEPTION 'immutable_goal_evaluation_quota';
            END IF;
            IF event_owner IS NOT DISTINCT FROM OLD.quota_event_operation_id THEN
                event_owner:=NULL;
            END IF;
        END IF;
        IF EXISTS(SELECT FROM (VALUES (creation_owner),(event_owner)) AS owners(operation)
            WHERE owners.operation IS NOT NULL AND NOT EXISTS(
                SELECT FROM control.recovery_accounting_changes c
                JOIN control.instance i ON i.singleton AND i.instance_id=c.subject
                WHERE c.family='storage_usage' AND c.mutation_xid=pg_current_xact_id()::text
                    AND c.capsule#>>'{plan,ownerOperationId}'=owners.operation::text)) THEN
            RAISE EXCEPTION 'goal_evaluation_quota_owner_required';
        END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER verify_goal_evaluation_quota
        AFTER INSERT OR UPDATE OF quota_operation_id,quota_event_operation_id
        ON control.goal_evaluations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.verify_goal_evaluation_quota();
    REVOKE ALL ON FUNCTION control.verify_goal_evaluation_quota() FROM PUBLIC;
    """)

    op.execute("""
    CREATE FUNCTION control.freeze_retention_metadata() RETURNS uuid
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE h control.retention_health%ROWTYPE; r control.retention_removals%ROWTYPE; id uuid;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment
            WHERE database_role=session_user) THEN
            RAISE EXCEPTION 'retention_quota_source_required' USING ERRCODE='42501';
        END IF;
        IF NOT EXISTS(SELECT FROM control.retention_health
                WHERE quota_frozen_id IS NOT NULL OR quota_open_bytes>0)
            AND NOT EXISTS(SELECT FROM control.retention_removals
                WHERE quota_refund_id IS NOT NULL AND quota_applied_at IS NULL)
        THEN RETURN NULL; END IF;
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        SELECT * INTO STRICT h FROM control.retention_health WHERE singleton FOR UPDATE;
        IF h.quota_frozen_id IS NOT NULL THEN RETURN h.quota_frozen_id; END IF;
        SELECT * INTO r FROM control.retention_removals
            WHERE quota_refund_id IS NOT NULL AND quota_applied_at IS NULL
            ORDER BY removed_at,quota_refund_id LIMIT 1;
        IF h.quota_open_bytes=0 OR (r.quota_refund_id IS NOT NULL AND NOT r.quota_can_fuse_metadata)
        THEN
            -- Fix a standalone refund before any remote intent can exist.
            UPDATE control.retention_removals SET quota_can_fuse_metadata=false
                WHERE quota_refund_id=r.quota_refund_id AND quota_can_fuse_metadata;
            RETURN r.quota_refund_id;
        END IF;
        id:=coalesce(r.quota_refund_id,gen_random_uuid());
        UPDATE control.retention_health SET quota_frozen_id=id,
            quota_frozen_bytes=h.quota_open_bytes,quota_frozen_sha256=h.quota_open_sha256,
            quota_open_bytes=0,quota_open_sha256=repeat('0',64) WHERE singleton;
        RETURN id;
    END $$;

    CREATE OR REPLACE FUNCTION control.apply_retention_quota_refund(id uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE r control.retention_removals%ROWTYPE; h control.retention_health%ROWTYPE;
        instance_quota control.storage_usage%ROWTYPE; publisher_quota record;
        source_id uuid; storage_proof jsonb; publisher_proof jsonb; overhead bigint;
        promoted bigint:=0; released bigint; business_before bigint;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment
            WHERE database_role=session_user) THEN
            RAISE EXCEPTION 'retention_quota_source_required' USING ERRCODE='42501';
        END IF;
        SELECT * INTO STRICT instance_quota FROM control.storage_usage WHERE singleton FOR UPDATE;
        SELECT * INTO r FROM control.retention_removals WHERE quota_refund_id=id FOR UPDATE;
        SELECT * INTO STRICT h FROM control.retention_health WHERE singleton FOR UPDATE;
        IF h.quota_frozen_id=id THEN
            IF h.quota_frozen_applied THEN RETURN; END IF;
            promoted:=h.quota_frozen_bytes;
        ELSIF r.quota_refund_id IS NULL THEN RAISE EXCEPTION 'retention_quota_record_missing';
        END IF;
        IF r.quota_applied_at IS NOT NULL THEN RETURN; END IF;
        released:=coalesce(r.quota_storage_bytes,0);
        business_before:=instance_quota.control_bytes-instance_quota.proof_replay_bytes
            -instance_quota.retention_metadata_bytes;
        SELECT instance_id INTO STRICT source_id FROM control.instance WHERE singleton;
        overhead:=CASE WHEN r.quota_publisher_id IS NULL THEN 32768 ELSE 65536 END;
        SELECT capsule INTO STRICT storage_proof FROM control.recovery_accounting_changes
            WHERE change_id=id AND family='storage_usage' AND subject=source_id
                AND mutation_xid=pg_current_xact_id()::text AND terminal_receipt IS NULL;
        IF storage_proof#>>'{plan,operation}' IS DISTINCT FROM 'storage_adjustment'
            OR storage_proof#>>'{plan,ownerOperationId}' IS DISTINCT FROM id::text
            OR (storage_proof#>>'{plan,before,controlBytes}')::bigint IS DISTINCT FROM
                business_before
            OR (storage_proof#>>'{plan,before,payloadBytes}')::bigint IS DISTINCT FROM
                instance_quota.payload_bytes
            OR (storage_proof#>>'{after,controlCharged}')::bigint IS DISTINCT FROM overhead+promoted
            OR (storage_proof#>>'{after,payloadReleased}')::bigint IS DISTINCT FROM released
            OR (storage_proof#>>'{after,controlBytes}')::bigint IS DISTINCT FROM
                business_before+overhead+promoted
            OR (storage_proof#>>'{after,payloadBytes}')::bigint IS DISTINCT FROM
                instance_quota.payload_bytes-released
            OR instance_quota.control_bytes+overhead>134217728
            OR instance_quota.retention_metadata_bytes<promoted
            OR instance_quota.payload_bytes<released THEN
            RAISE EXCEPTION 'retention_quota_storage_mismatch';
        END IF;
        IF r.quota_publisher_id IS NOT NULL THEN
            SELECT control_bytes,payload_bytes INTO STRICT publisher_quota
                FROM control.publication_usage WHERE principal_id=r.quota_publisher_id FOR UPDATE;
            SELECT capsule INTO STRICT publisher_proof FROM control.recovery_accounting_changes
                WHERE change_id=r.quota_publisher_change_id AND family='publication_usage'
                    AND subject=r.quota_publisher_id AND mutation_xid=pg_current_xact_id()::text
                    AND terminal_receipt IS NULL;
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
            retention_metadata_bytes=retention_metadata_bytes-promoted,
            payload_bytes=payload_bytes-released WHERE singleton;
        UPDATE control.retention_removals SET quota_applied_at=clock_timestamp()
            WHERE quota_refund_id=id;
        UPDATE control.retention_health SET quota_frozen_applied=true
            WHERE quota_frozen_id=id;
    END $$;

    CREATE FUNCTION control.acknowledge_retention_metadata(id uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NOT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment
            WHERE database_role=session_user) THEN
            RAISE EXCEPTION 'retention_quota_source_required' USING ERRCODE='42501';
        END IF;
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        UPDATE control.retention_health SET quota_frozen_id=NULL,quota_frozen_bytes=0,
            quota_frozen_sha256=NULL,quota_frozen_applied=false
            WHERE quota_frozen_id=id AND quota_frozen_applied
            AND EXISTS(SELECT FROM control.recovery_accounting_changes WHERE change_id=id
                AND family='storage_usage' AND terminal_receipt IS NOT NULL)
            AND NOT EXISTS(SELECT FROM control.retention_removals r
                WHERE r.quota_refund_id=id AND r.quota_publisher_change_id IS NOT NULL
                    AND NOT EXISTS(SELECT FROM control.recovery_accounting_changes
                        WHERE change_id=r.quota_publisher_change_id AND family='publication_usage'
                            AND terminal_receipt IS NOT NULL));
    END $$;
    REVOKE ALL ON FUNCTION control.note_retention_metadata_gap(),
        control.stage_retention_metadata(text,text,bigint),control.charge_retention_metadata_row(),
        control.stage_retention_tombstone(),
        control.prove_retention_removal(text,text,timestamptz,bigint),
        control.prove_retention_removal_before_metadata(text,text,timestamptz,bigint),
        control.freeze_retention_metadata(),control.acknowledge_retention_metadata(uuid)
        FROM PUBLIC;

    DO $$
    DECLARE runtime name;
    BEGIN
        SELECT database_role INTO runtime FROM control.recovery_accounting_changes_enrollment;
        IF runtime IS NOT NULL THEN
            -- An enrolled role may still have the V76 table-level
            -- grant. Revoke the direct legacy grant before exposing new columns.
            EXECUTE format(
                'REVOKE UPDATE ON control.storage_usage,control.retention_health FROM %I',runtime);
        END IF;
    END $$;
    """)


def downgrade() -> None:
    """Keep mandatory occupancy and the evidence of quota-dependent evaluations."""
    raise RuntimeError("service_schema_downgrade_not_supported")
