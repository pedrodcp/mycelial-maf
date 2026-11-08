"""Persist bounded request admission and accepted tasks independently of worker execution."""

from alembic import op

revision = "0010_work"
down_revision = "0009_disclosure"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep safe identity/terms/decisions in control and private request/input bytes in payload."""
    op.execute("""
    CREATE TABLE control.work_searches (
        goal_id uuid NOT NULL, operation_id uuid NOT NULL, scope_id uuid NOT NULL,
        artifact_id uuid NOT NULL, name varchar(256) NOT NULL, record jsonb NOT NULL,
        PRIMARY KEY(goal_id,operation_id)
    );
    CREATE TABLE control.work_attempts (
        action_id uuid PRIMARY KEY, goal_id uuid NOT NULL, operation_id uuid NOT NULL,
        provider_id uuid NOT NULL, request_id uuid UNIQUE NOT NULL, record jsonb NOT NULL
    );
    CREATE TABLE payload.work_attempts (
        action_id uuid PRIMARY KEY, message jsonb NOT NULL, contract jsonb NOT NULL
    );
    CREATE TABLE control.work_capacity (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        pending integer NOT NULL DEFAULT 0 CHECK(pending>=0),
        running integer NOT NULL DEFAULT 0 CHECK(running>=0),
        return_reserved integer NOT NULL DEFAULT 0 CHECK(return_reserved>=0),
        CHECK(return_reserved=running)
    );
    INSERT INTO control.work_capacity DEFAULT VALUES;
    CREATE TABLE control.work_contracts (
        name varchar(256) NOT NULL,
        version varchar(256) NOT NULL,
        sha256 varchar(64) NOT NULL,
        PRIMARY KEY(name,version)
    );
    CREATE TABLE control.work_requests (
        requester_id uuid NOT NULL,
        request_id uuid NOT NULL,
        principal_id uuid NOT NULL,
        sender_trust jsonb NOT NULL,
        request_sha256 varchar(64) NOT NULL,
        message_sha256 varchar(64) NOT NULL,
        disclosure_receipt_id uuid NOT NULL,
        received_at timestamptz NOT NULL,
        accept_ends_at timestamptz NOT NULL,
        delete_by timestamptz NOT NULL,
        terms jsonb NOT NULL,
        decision jsonb NOT NULL,
        reserved boolean NOT NULL,
        approval_id uuid,
        task_id uuid UNIQUE,
        PRIMARY KEY(requester_id,request_id)
    );
    CREATE INDEX work_pending_admission ON control.work_requests
        (received_at,requester_id,request_id) WHERE decision->>'decision'='pending';
    CREATE TABLE payload.work_requests (
        requester_id uuid NOT NULL,
        request_id uuid NOT NULL,
        message jsonb NOT NULL,
        PRIMARY KEY(requester_id,request_id)
    );
    CREATE TABLE control.work_tasks (
        task_id uuid PRIMARY KEY,
        requester_id uuid NOT NULL,
        request_id uuid NOT NULL,
        input_received boolean NOT NULL,
        input_sha256 varchar(64),
        input_delete_by timestamptz,
        record jsonb NOT NULL,
        UNIQUE(requester_id,request_id)
    );
    CREATE INDEX work_open_tasks ON control.work_tasks(task_id)
        WHERE record->>'lifecycle'='open';
    CREATE TABLE payload.work_tasks (
        task_id uuid PRIMARY KEY,
        contract jsonb NOT NULL,
        input jsonb,
        provenance jsonb NOT NULL
    );
    """)


def downgrade() -> None:
    """Never erase acceptance, pending reservations or uncertain request history."""
    raise RuntimeError("service_schema_downgrade_not_supported")
