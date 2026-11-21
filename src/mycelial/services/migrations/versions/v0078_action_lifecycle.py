"""Keep action lifecycle evidence in the owning source transaction."""

from alembic import op

revision = "0078_action_lifecycle"
down_revision = "0077_retention_metadata"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add bounded relays and preserve explicit mandatory denial gaps."""
    op.execute("""
    ALTER TABLE control.approvals ADD COLUMN recovery_change_id uuid;
    ALTER TABLE control.broker_actions ADD COLUMN recovery_proposal_id uuid,
        ADD COLUMN recovery_receipt_id uuid;
    ALTER TABLE control.action_reconciliations ADD COLUMN recovery_change_id uuid;
    ALTER TABLE control.configuration_claims ADD COLUMN recovery_action_change_id uuid;
    ALTER TABLE control.disclosure_decisions ADD COLUMN recovery_action_change_id uuid;
    ALTER TABLE control.disclosure_sends ADD COLUMN recovery_action_change_id uuid;
    ALTER TABLE control.work_attempts ADD COLUMN recovery_action_change_id uuid;
    CREATE TABLE control.recovery_action_change_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_action_changes (
        change_id uuid PRIMARY KEY,
        ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        family text NOT NULL CHECK(family IN
            ('approvals','broker_actions','configuration_claims','disclosure_decisions',
                'disclosure_sends','work_attempts')),
        subject uuid NOT NULL,
        mutation_xid text NOT NULL DEFAULT pg_current_xact_id()::text,
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE INDEX action_change_subject
        ON control.recovery_action_changes(family,subject,ordinal DESC);
    CREATE TABLE control.recovery_action_change_gaps (
        change_id uuid PRIMARY KEY,
        family text NOT NULL CHECK(family IN
            ('approvals','broker_actions','configuration_claims','disclosure_decisions',
                'disclosure_sends','work_attempts')),
        subject uuid NOT NULL,
        mutation_xid text NOT NULL DEFAULT pg_current_xact_id()::text
    );
    CREATE INDEX action_gap_subject ON control.recovery_action_change_gaps(family,subject);
    CREATE TABLE control.recovery_action_change_health (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        gap_overflow boolean NOT NULL DEFAULT false
    );
    INSERT INTO control.recovery_action_change_health DEFAULT VALUES;
    CREATE FUNCTION control.pin_action_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE
        plan jsonb := NEW.capsule->'plan';
        approval jsonb := NEW.capsule->'approval';
        operation text := plan->>'operation';
        prior_revision bigint := (plan->>'revision')::bigint;
        owns boolean;
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_action_relay'; END IF;
        IF TG_OP='UPDATE' THEN
            IF to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
                OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
                OR NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'
            THEN RAISE EXCEPTION 'immutable_action_relay'; END IF;
            RETURN NEW;
        END IF;
        IF NEW.terminal_receipt IS NOT NULL
            OR NEW.mutation_xid IS DISTINCT FROM pg_current_xact_id()::text
            OR NEW.capsule->>'kind' IS DISTINCT FROM 'action_changed'
            OR plan->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR plan->>'family' IS DISTINCT FROM NEW.family
            OR plan->>'subjectId' IS DISTINCT FROM NEW.subject::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR NOT EXISTS(SELECT FROM control.recovery_action_change_enrollment
                WHERE profile_sha256=NEW.profile_sha256 AND database_role=current_user)
        THEN RAISE EXCEPTION 'invalid_action_relay'; END IF;
        CASE NEW.family
        WHEN 'approvals' THEN
            SELECT EXISTS(SELECT FROM control.approvals a WHERE a.approval_id=NEW.subject
                AND a.recovery_change_id=NEW.change_id AND a.action_id::text=plan->>'actionId'
                AND a.binding_sha256=plan->>'bindingSha256'
                AND a.policy_activation_id::text=plan->>'policyActivationId'
                AND a.policy_revision=(plan->>'policyRevision')::bigint
                AND (a.record->>'revision')::bigint=prior_revision+1
                AND a.record->>'updatedAt'=plan->>'occurredAt'
                AND a.record->>'state'=CASE operation
                    WHEN 'approval_proposed' THEN 'pending'
                    WHEN 'approval_granted' THEN 'granted'
                    WHEN 'approval_expired' THEN 'expired'
                    ELSE 'revoked' END) INTO owns;
        WHEN 'configuration_claims' THEN
            SELECT EXISTS(SELECT FROM control.configuration_claims c
                WHERE c.claim_id=NEW.subject AND c.recovery_action_change_id=NEW.change_id
                AND c.action_id::text=plan->>'actionId'
                AND c.recipient_principal_id::text=plan->>'recipientPrincipalId'
                AND c.policy_activation_id::text=plan->>'policyActivationId'
                AND c.policy_revision=(plan->>'policyRevision')::bigint
                AND c.request_sha256=plan->>'requestSha256'
                AND c.record->>'state'='claimed') INTO owns;
        WHEN 'disclosure_decisions' THEN
            SELECT EXISTS(SELECT FROM control.disclosure_decisions d
                WHERE d.disclosure_id=NEW.subject AND d.recovery_action_change_id=NEW.change_id
                AND d.revision=prior_revision+1 AND d.request_sha256=plan->>'requestSha256'
                AND d.state=plan->>'state'
                AND d.claim_id::text IS NOT DISTINCT FROM plan->>'claimId') INTO owns;
        WHEN 'disclosure_sends' THEN
            SELECT EXISTS(SELECT FROM control.disclosure_sends d
                WHERE d.action_id=NEW.subject AND d.recovery_action_change_id=NEW.change_id
                AND d.revision=prior_revision+1 AND d.body_sha256=plan->>'requestSha256'
                AND d.state=plan->>'state'
                AND d.claim_id::text IS NOT DISTINCT FROM plan->>'claimId'
                AND d.outcome IS NOT DISTINCT FROM plan->>'outcome') INTO owns;
        WHEN 'broker_actions' THEN
            IF operation='effect_reconciled' THEN
                SELECT EXISTS(SELECT FROM control.action_reconciliations r
                    WHERE r.action_id=NEW.subject AND r.recovery_change_id=NEW.change_id
                    AND r.request_sha256=plan->>'requestSha256'
                    AND r.receipt->>'receiptId'=plan->'observation'->>'receiptId'
                    AND r.receipt->>'effectState'=plan->'observation'->>'effectState') INTO owns;
            ELSE
                SELECT EXISTS(SELECT FROM control.broker_actions b
                    WHERE b.action_id=NEW.subject AND b.request_sha256=plan->>'requestSha256'
                    AND b.body_sha256=plan->>'bodySha256'
                    AND (CASE operation WHEN 'broker_proposed' THEN
                        b.recovery_proposal_id=NEW.change_id AND b.claim_id IS NULL
                        ELSE b.recovery_receipt_id=NEW.change_id
                            AND b.receipt->>'receiptId'=plan->'observation'->>'receiptId'
                            AND b.receipt->>'effectState'=plan->'observation'->>'effectState'
                            AND b.claim_id::text IS NOT DISTINCT FROM
                                plan->'observation'->>'claimId'
                        END)) INTO owns;
            END IF;
        WHEN 'work_attempts' THEN
            SELECT EXISTS(SELECT FROM control.work_attempts a
                WHERE a.action_id=NEW.subject AND a.recovery_action_change_id=NEW.change_id
                AND a.goal_id::text=plan->>'goalId' AND a.operation_id::text=plan->>'operationId'
                AND a.request_id::text=plan->>'requestId'
                AND a.provider_id::text=plan->>'recipientId'
                AND a.record->>'claimId'=plan->>'claimId'
                AND a.record->>'dispatchedAt'=plan->>'occurredAt'
                AND EXISTS(SELECT FROM control.work_searches s
                    WHERE (s.goal_id,s.operation_id)=(a.goal_id,a.operation_id)
                    AND (s.record->>'attemptsUsed')::bigint=
                        (plan->>'attemptsBefore')::bigint+1)) INTO owns;
        ELSE owns := false;
        END CASE;
        IF NOT coalesce(owns,false) THEN RAISE EXCEPTION 'action_relay_owner_required'; END IF;
        IF jsonb_typeof(approval)='object' AND NOT EXISTS(
            SELECT FROM control.approvals a
            WHERE a.approval_id=(approval->>'approvalId')::uuid
            AND a.binding_sha256=approval->>'bindingSha256'
            AND a.consumed_claim_id=(plan->>'claimId')::uuid
            AND a.record->>'state'='consumed'
            AND a.record->>'revision'=approval->>'afterRevision'
            AND a.record->>'consumedAt'=approval->>'consumedAt'
        ) THEN RAISE EXCEPTION 'action_relay_approval_required'; END IF;
        IF (SELECT count(*) FROM control.recovery_action_changes)>=4096
        THEN RAISE EXCEPTION 'action_relay_capacity'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_action_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_action_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_action_change();

    CREATE FUNCTION control.guard_action_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE
        live jsonb := to_jsonb(NEW);
        prior jsonb := CASE WHEN TG_OP='UPDATE' THEN to_jsonb(OLD) END;
        state text := coalesce(live->'record'->>'state',live->>'state');
        marker text := 'recovery_action_change_id';
        entity_id uuid;
        required boolean;
        restrictive boolean := false;
        change uuid;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.instance WHERE singleton AND kind='agent')
        THEN RETURN NULL; END IF;
        IF NOT EXISTS(SELECT FROM control.recovery_action_change_enrollment)
        THEN RETURN NULL; END IF;
        CASE TG_TABLE_NAME
        WHEN 'approvals' THEN
            entity_id:=NEW.approval_id;
            marker:='recovery_change_id';
            required:=state<>'consumed' AND (live->'record'->>'revision')
                IS DISTINCT FROM (prior->'record'->>'revision');
            restrictive:=state IN ('revoked','expired');
        WHEN 'broker_actions' THEN
            entity_id:=NEW.action_id;
            IF TG_OP='INSERT' THEN
                marker:='recovery_proposal_id';
                required:=true;
            ELSE
                marker:='recovery_receipt_id';
                required:=NEW.receipt IS NOT NULL
                    AND NEW.receipt IS DISTINCT FROM OLD.receipt
                    AND (NEW.claim_id IS NULL OR NEW.claim_id<>NEW.action_id);
                restrictive:=required AND NEW.claim_id IS NULL AND NEW.response_status IS NULL
                    AND NEW.receipt->>'outcome'='failed'
                    AND NEW.receipt->>'effectState'='confirmed_not_applied';
                IF NEW.recovery_proposal_id IS DISTINCT FROM OLD.recovery_proposal_id
                THEN RAISE EXCEPTION 'immutable_broker_proposal_marker'; END IF;
            END IF;
        WHEN 'action_reconciliations' THEN
            entity_id:=NEW.action_id;
            marker:='recovery_change_id';
            required:=TG_OP='INSERT';
        WHEN 'configuration_claims' THEN
            entity_id:=NEW.claim_id;
            required:=NEW.approval_id IS NOT NULL AND state='claimed'
                AND state IS DISTINCT FROM prior->'record'->>'state';
        WHEN 'disclosure_decisions' THEN
            entity_id:=NEW.disclosure_id;
            required:=(live->>'revision') IS DISTINCT FROM (prior->>'revision');
            restrictive:=state IN ('revoked','expired');
        WHEN 'disclosure_sends' THEN
            entity_id:=NEW.action_id;
            required:=(live->>'revision') IS DISTINCT FROM (prior->>'revision');
        WHEN 'work_attempts' THEN
            entity_id:=NEW.action_id;
            required:=(live->'record'->>'claimId') IS NOT NULL AND
                (live->'record'->>'claimId') IS DISTINCT FROM (prior->'record'->>'claimId');
        END CASE;
        IF live->>marker IS NOT DISTINCT FROM prior->>marker THEN
            IF required THEN RAISE EXCEPTION 'action_source_relay_required'; END IF;
            RETURN NULL;
        END IF;
        change:=(live->>marker)::uuid;
        IF change IS NULL THEN RAISE EXCEPTION 'immutable_action_source_marker'; END IF;
        IF EXISTS(SELECT FROM control.recovery_action_changes r
            WHERE r.change_id=change AND r.family=TG_ARGV[0] AND r.subject=entity_id
                AND r.mutation_xid=pg_current_xact_id()::text) THEN RETURN NULL; END IF;
        IF restrictive AND (
            EXISTS(SELECT FROM control.recovery_action_change_gaps g
                WHERE g.change_id=change AND g.family=TG_ARGV[0] AND g.subject=entity_id
                    AND g.mutation_xid=pg_current_xact_id()::text)
            OR (SELECT gap_overflow FROM control.recovery_action_change_health)
        ) THEN RETURN NULL; END IF;
        RAISE EXCEPTION 'action_source_relay_required';
    END $$;
    REVOKE ALL ON control.recovery_action_changes,control.recovery_action_change_gaps,
        control.recovery_action_change_enrollment,control.recovery_action_change_health FROM PUBLIC;
    """)
    for table, family in (
        ("approvals", "approvals"),
        ("broker_actions", "broker_actions"),
        ("action_reconciliations", "broker_actions"),
        ("configuration_claims", "configuration_claims"),
        ("disclosure_decisions", "disclosure_decisions"),
        ("disclosure_sends", "disclosure_sends"),
        ("work_attempts", "work_attempts"),
    ):
        op.execute(f"""
        CREATE CONSTRAINT TRIGGER require_action_change_relay
            AFTER INSERT OR UPDATE ON control.{table}
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
            EXECUTE FUNCTION control.guard_action_change('{family}');
        """)  # noqa: S608 -- static migration table and family names.


def downgrade() -> None:
    """Keep independently reserved action evidence and spent approval markers."""
    raise RuntimeError("service_schema_downgrade_not_supported")
