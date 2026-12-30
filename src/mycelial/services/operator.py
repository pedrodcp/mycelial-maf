"""Provision dedicated owner/network databases and immutable trusted bootstrap records.

These APIs require an explicit cluster operator or migrator credential. They are
never exposed as service routes or invoked with a runtime role at startup.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
import rfc8785
from psycopg import sql
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import relay_reclaim_role, require_schema
from mycelial.services.event_configuration_retention import (
    EventSourceRetention,
    event_source_digest,
)
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings, read_secret
from mycelial.services.store import charge


def provision_database(
    operator: DatabaseSettings, runtime: DatabaseSettings, migrator: DatabaseSettings
) -> None:
    """Create a private DB in a dedicated cluster; refuse adoption of existing roles/DBs.

    This explicit operator operation revokes PUBLIC CONNECT/TEMP on the cluster's
    databases. Use a separately controlled dedicated cluster per owner, as Q6
    requires; do not run it against unrelated applications' shared clusters.
    Partial failure requires operator forward repair, never destructive cleanup.
    """
    if runtime.name != migrator.name or runtime.role == migrator.role:
        raise ServiceFault("invalid_database_provisioning")
    try:
        url = operator.url()
        with psycopg.connect(
            host=url.host,
            port=url.port,
            dbname=url.database,
            user=url.username,
            password=url.password,
            sslmode="verify-full",
            sslrootcert=operator.ca_file,
            connect_timeout=2,
            autocommit=True,
        ) as connection:
            for name, password in (
                (runtime.role, read_secret(Path(runtime.password_file))),
                (migrator.role, read_secret(Path(migrator.password_file))),
            ):
                # PostgreSQL DDL does not accept a bind placeholder at PASSWORD.
                # psycopg quotes this operator-only secret; never log SQL/exceptions.
                connection.execute(
                    sql.SQL(
                        "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                        "NOINHERIT NOBYPASSRLS PASSWORD {}"
                    ).format(sql.Identifier(name), sql.Literal(password))
                )
            _create_relay_reclaim_role(connection, runtime.name, migrator.role)
            connection.execute(
                sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(runtime.name), sql.Identifier(migrator.role)
                )
            )
            databases = connection.execute(
                "SELECT datname FROM pg_database WHERE NOT datistemplate"
            ).fetchall()
            for row in databases:
                connection.execute(
                    sql.SQL("REVOKE CONNECT,TEMPORARY ON DATABASE {} FROM PUBLIC").format(
                        sql.Identifier(row[0])
                    )
                )
            connection.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}, {}").format(
                    sql.Identifier(runtime.name),
                    sql.Identifier(runtime.role),
                    sql.Identifier(migrator.role),
                )
            )
    except psycopg.Error:
        raise ServiceFault("operator_provisioning_failed") from None
    # Schema ownership and absence of runtime DDL are established in the target DB.
    url = migrator.url()
    try:
        with psycopg.connect(
            host=url.host,
            port=url.port,
            dbname=url.database,
            user=url.username,
            password=url.password,
            sslmode="verify-full",
            sslrootcert=migrator.ca_file,
            connect_timeout=2,
            autocommit=True,
        ) as connection:
            connection.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            connection.execute(
                sql.SQL("REVOKE CREATE,TEMPORARY ON DATABASE {} FROM {}").format(
                    sql.Identifier(runtime.name), sql.Identifier(runtime.role)
                )
            )
    except psycopg.Error:
        raise ServiceFault("operator_provisioning_failed") from None


def _create_relay_reclaim_role(
    connection: psycopg.Connection[Any], database: str, migrator: str
) -> None:
    """Create the function owner without a login; only the migrator may act as it."""
    owner = sql.Identifier(relay_reclaim_role(database))
    connection.execute(
        sql.SQL(
            "CREATE ROLE {} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS"
        ).format(owner)
    )
    # The migrator owns every control table already, so this adds no data access.
    # It lets a forward migration replace and grant the functions of this owner.
    connection.execute(
        sql.SQL("GRANT {} TO {} WITH INHERIT TRUE, SET TRUE").format(
            owner, sql.Identifier(migrator)
        )
    )


def provision_relay_reclaim_role(operator: DatabaseSettings, migrator: DatabaseSettings) -> None:
    """Prepare an existing database for migration ``0082_relay_reclaim``.

    New databases get this role from ``provision_database``. An existing role is
    refused, never adopted, because its members could delete capture relays.
    """
    try:
        url = operator.url()
        with (
            psycopg.connect(
                host=url.host,
                port=url.port,
                dbname=url.database,
                user=url.username,
                password=url.password,
                sslmode="verify-full",
                sslrootcert=operator.ca_file,
                connect_timeout=2,
            ) as connection,
            connection.transaction(),
        ):
            _create_relay_reclaim_role(connection, migrator.name, migrator.role)
    except psycopg.Error:
        raise ServiceFault("operator_provisioning_failed") from None


def bootstrap(
    engine: Engine,
    settings: ServiceSettings,
    principals: list[PrincipalRegistration],
    *,
    runtime_role: str,
    administrator_id: UUID | None = None,
    network_service_id: UUID | None = None,
) -> None:
    """Insert reviewed identities and exact service ownership, then grant only runtime DML."""
    if not principals or len(principals) > 1000 or runtime_role != settings.database.role:
        raise ServiceFault("invalid_service_bootstrap")
    identities = {row.identity.principal_id: row for row in principals}
    if len(identities) != len(principals):
        raise ServiceFault("invalid_service_bootstrap")
    for row in principals:
        if row.identity.issuer not in {trust.issuer for trust in settings.trusts}:
            raise ServiceFault("unregistered_bootstrap_issuer")
        if row.identity.kind == "agent" and (row.agent_id is None or row.owner_id is None):
            raise ServiceFault("invalid_bootstrap_agent")
        if row.identity.kind in {"owner_human", "owner_service"} and (
            settings.kind != "agent"
            or str(row.owner_id) != settings.owner_id
            or row.agent_id not in {None, UUID(settings.instance_id)}
        ):
            raise ServiceFault("invalid_bootstrap_owner")
        if (
            row.identity.kind in {"network_admin", "network_service", "agent"}
            and str(row.network_id) != settings.network_id
        ):
            raise ServiceFault("invalid_bootstrap_network")
    if settings.kind == "network":
        admin = identities.get(administrator_id) if administrator_id is not None else None
        service = identities.get(network_service_id) if network_service_id is not None else None
        if (
            admin is None
            or service is None
            or admin.identity.kind != "network_admin"
            or service.identity.kind != "network_service"
            or administrator_id == network_service_id
        ):
            raise ServiceFault("invalid_network_authority")
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            metadata = {
                "instanceId": settings.instance_id,
                "kind": settings.kind,
                "ownerId": settings.owner_id,
                "networkId": settings.network_id,
            }
            logical_bytes = len(rfc8785.dumps(metadata))
            for registration in principals:
                identity = registration.identity
                record: dict[str, Any] = {
                    "principalId": str(identity.principal_id),
                    "issuer": identity.issuer,
                    "subject": identity.subject,
                    "clientId": identity.client_id,
                    "kind": identity.kind,
                    "allowedScopes": sorted(identity.allowed_scopes),
                    "enabled": identity.enabled,
                    "ownerId": str(registration.owner_id) if registration.owner_id else None,
                    "agentId": str(registration.agent_id) if registration.agent_id else None,
                    "networkId": str(registration.network_id) if registration.network_id else None,
                }
                encoded = rfc8785.dumps(record)
                if len(encoded) > 65536:
                    raise ServiceFault("payload_too_large", 413)
                logical_bytes += len(encoded)
            if settings.kind == "network":
                logical_bytes += len(
                    rfc8785.dumps(
                        {
                            "administratorId": str(administrator_id),
                            "serviceId": str(network_service_id),
                        }
                    )
                )
            charge(connection, logical_bytes, 0, safety=True)
            connection.execute(
                text(
                    "INSERT INTO control.instance(instance_id,kind,owner_id,network_id) "
                    "VALUES (:id,:kind,:owner,:network)"
                ),
                {
                    "id": UUID(settings.instance_id),
                    "kind": settings.kind,
                    "owner": UUID(settings.owner_id) if settings.owner_id else None,
                    "network": UUID(settings.network_id),
                },
            )
            for row in principals:
                identity = row.identity
                connection.execute(
                    text(
                        "INSERT INTO control.principals VALUES "
                        "(:id,:issuer,:subject,:client,:kind,:scopes,:enabled,:owner,:agent,:network)"
                    ),
                    {
                        "id": identity.principal_id,
                        "issuer": identity.issuer,
                        "subject": identity.subject,
                        "client": identity.client_id,
                        "kind": identity.kind,
                        "scopes": sorted(identity.allowed_scopes),
                        "enabled": identity.enabled,
                        "owner": row.owner_id,
                        "agent": row.agent_id,
                        "network": row.network_id,
                    },
                )
            if settings.kind == "network":
                connection.execute(
                    text(
                        "INSERT INTO control.network_authority(administrator_id,service_id) "
                        "VALUES (:admin,:service)"
                    ),
                    {"admin": administrator_id, "service": network_service_id},
                )
            configure_retention(connection, settings)
            grant_runtime(connection, runtime_role)
    except SQLAlchemyError:
        raise ServiceFault("operator_bootstrap_failed") from None


def configure_retention(connection: Connection, settings: ServiceSettings) -> None:
    """Apply bootstrap/legacy periods; enrolled changes require the outer operator adapter."""
    from mycelial.services.recovery_retention_floor import require_retention_operation

    require_retention_operation(connection, settings)
    connection.execute(
        text(
            "UPDATE control.retention_policy SET input_seconds=:input,result_seconds=:result,"
            "knowledge_seconds=:knowledge,history_seconds=:history,"
            "configuration_seconds=:configuration WHERE singleton"
        ),
        {
            "input": settings.input_retention_seconds,
            "result": settings.result_retention_seconds,
            "knowledge": settings.knowledge_retention_seconds,
            "history": settings.history_retention_seconds,
            "configuration": settings.configuration_retention_seconds,
        },
    )


def reconfigure_retention(
    engine: Engine,
    settings: ServiceSettings,
    *,
    operation_id: UUID,
    journal_profile: Path,
) -> dict[str, Any]:
    """Own independently published original-content floors and restrictive failure handling."""
    from mycelial.services.recovery_retention_floor import reconfigure_retention as captured

    return captured(engine, settings, operation_id=operation_id, journal_profile=journal_profile)


def grant_runtime(connection: Connection, runtime_role: str) -> None:
    """Grant the reviewed DML set explicitly after migration, without changing authority.

    Use an operator/migrator transaction. Existing installations call this after
    migration; startup never expands its own privileges or adopts another role.
    """
    import re

    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", runtime_role):
        raise ServiceFault("invalid_runtime_role")
    role = connection.dialect.identifier_preparer.quote(runtime_role)
    statements: tuple[str, ...] = (
        f"GRANT USAGE ON SCHEMA control,payload TO {role}",
        (
            "GRANT SELECT ON control.alembic_version,control.instance,"
            f"control.principals,control.network_authority TO {role}"
        ),
        f"REVOKE UPDATE ON control.storage_usage FROM {role}",
        f"GRANT SELECT ON control.storage_usage TO {role}",
        "GRANT UPDATE(control_bytes,payload_bytes,proof_replay_bytes) "
        f"ON control.storage_usage TO {role}",
        f"GRANT SELECT ON control.storage_pressure,control.event_sources TO {role}",
        f"GRANT SELECT ON control.identity_revocations,control.membership_publishers TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.membership_observations TO {role}",
        "GRANT SELECT,INSERT ON control.membership_events,"
        f"payload.safety_command_results TO {role}",
        "GRANT SELECT,INSERT,UPDATE ON control.inbox,control.outbox,"
        f"control.delivery_publishers TO {role}",
        f"GRANT SELECT,UPDATE ON control.delivery_usage,control.coordinator TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_capture_enrollment,"
        f"control.recovery_journal_outbox TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_journal_outbox TO {role}",
        "GRANT SELECT ON control.recovery_revocation_enrollment,"
        f"control.recovery_revocation_outbox TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_deletion_enrollment,"
        f"control.recovery_deletion_publications TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_collection_enrollment,"
        f"control.recovery_collection_outbox TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_collection_outbox TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_derived_collection_outbox TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_derived_collection_outbox TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_task_derivation_outbox TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_task_derivation_outbox TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_consent_outbox TO {role}",
        "GRANT UPDATE(profile_sha256,intent_receipt,terminal_receipt) "
        f"ON control.recovery_consent_outbox TO {role}",
        f"GRANT SELECT ON control.recovery_consent_health TO {role}",
        f"GRANT UPDATE(capture_gap) ON control.recovery_consent_health TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_file_staging TO {role}",
        "GRANT UPDATE(intent_receipt,admission_xid,end_outcome,ended_at,end_xid,completion,"
        f"completion_xid,terminal_receipt) ON control.recovery_file_staging TO {role}",
        f"GRANT SELECT ON control.recovery_file_staging_health TO {role}",
        f"GRANT UPDATE(capture_gap) ON control.recovery_file_staging_health TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_accounting_enrollment,"
        f"control.recovery_accounting_outbox TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_accounting_outbox TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_accounting_changes_enrollment,"
        f"control.recovery_accounting_changes,control.recovery_accounting_gaps TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_accounting_changes TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_child_changes_enrollment,"
        f"control.recovery_child_changes,control.recovery_child_gaps TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_child_changes TO {role}",
        # Session capture (ticket 47): append-only relays and sticky gaps.
        "GRANT SELECT,INSERT ON control.recovery_session_changes,"
        f"control.recovery_session_gaps TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_session_changes TO {role}",
        # Delivery capture (ticket 48): append-only relays, sticky gaps and the
        # pinned enrollment. Only the terminal receipt column may be updated;
        # no DELETE, UPDATE of gaps or TRUNCATE is ever granted.
        "GRANT SELECT,INSERT ON control.recovery_delivery_enrollment,"
        f"control.recovery_delivery_changes,control.recovery_delivery_gaps TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_delivery_changes TO {role}",
        # Ticket 62: the runtime role never deletes a relay or writes a tombstone.
        # It can only ask the reclaim function, whose NOLOGIN owner holds DELETE.
        "GRANT SELECT ON control.recovery_relay_reclaim_role,"
        f"control.recovery_relay_tombstones TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_relay_charges TO {role}",
        f"GRANT SELECT,INSERT,DELETE ON control.recovery_relay_reclaim_batch TO {role}",
        "GRANT EXECUTE ON FUNCTION "
        f"control.reclaim_relays(control.relay_kind,uuid[],text[],uuid) TO {role}",
        "GRANT EXECUTE ON FUNCTION control.relay_marker_subject(text,uuid),"
        "control.action_item_closed(text,uuid),"
        f"control.child_item_closed(text,uuid,jsonb) TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_allocation_closures TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_allocation_closures TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_allocation_claims TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_allocation_claims TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_allocation_observations TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_allocation_observations TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_work_enrollment TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_worker_checkpoints TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_worker_checkpoints TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_worker_checkpoint_removals TO {role}",
        "GRANT SELECT,INSERT,UPDATE(terminal_receipt) "
        f"ON control.recovery_worker_checkpoint_quarantines TO {role}",
        f"GRANT SELECT ON control.recovery_checkpoint_bound_gaps TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.checkpoint_bound_pending(uuid) TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_worker_stops TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_worker_stops TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_worker_sessions TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_worker_sessions TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_worker_launches TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_worker_launches TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_work_acceptances TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_work_acceptances TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_allocation_tasks TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_allocation_tasks TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_action_enrollment,"
        f"control.recovery_action_claims TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_action_claims TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_action_observations TO {role}",
        f"GRANT UPDATE(terminal_receipt) ON control.recovery_action_observations TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_file_collection_enrollment,"
        f"control.recovery_file_collection_outbox TO {role}",
        "GRANT UPDATE(completion,terminal_receipt) "
        f"ON control.recovery_file_collection_outbox TO {role}",
        "GRANT SELECT,INSERT ON control.recovery_retention_enrollment,"
        f"control.recovery_retention_records TO {role}",
        f"GRANT UPDATE(capture_gap) ON control.recovery_retention_enrollment TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.retention_record_exists(text,text) TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.retention_candidates(), "
        "control.record_retention_bound(text,text),"
        f"control.record_retention_ref(text,text) TO {role}",
        "GRANT UPDATE(intent_receipt,admission_xid,completion,completion_xid,terminal_receipt,"
        "removal_intent_receipt,removal_terminal_receipt,removal_gap) "
        f"ON control.recovery_retention_records TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_received_collections TO {role}",
        "GRANT UPDATE(intent_receipt,admission_xid,completion,completion_xid,terminal_receipt) "
        f"ON control.recovery_received_collections TO {role}",
        "REVOKE ALL ON control.recovery_retention_floor_enrollment,"
        "control.recovery_file_floor_health,"
        f"control.recovery_retention_floor_operations FROM {role}",
        f"GRANT EXECUTE ON FUNCTION control.file_floor_capture_pending(uuid) TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.deletion_capture_gap() TO {role}",
        # A restored agent can read its gate and close a class. Only an operator opens one.
        f"GRANT SELECT ON control.restore_state,control.restore_enablements TO {role}",
        "GRANT EXECUTE ON FUNCTION control.require_restored_class(text),"
        f"control.close_restored_class(text) TO {role}",
        f"GRANT SELECT,INSERT ON payload.deliveries TO {role}",
        f"GRANT SELECT,INSERT,DELETE ON control.proof_replay TO {role}",
        f"GRANT SELECT,INSERT ON control.commands,payload.command_results TO {role}",
        f"GRANT SELECT,INSERT ON control.definitions,payload.definition_bodies TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.broker_actions,payload.broker_actions TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.approvals TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.goals,control.request_allocations TO {role}",
        f"GRANT SELECT,INSERT ON payload.goal_inputs TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.origin_contents TO {role}",
        f"GRANT SELECT,INSERT ON payload.origin_contents TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.disclosure_decisions TO {role}",
        f"GRANT SELECT,INSERT ON payload.disclosure_decisions TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.disclosure_offers TO {role}",
        f"GRANT SELECT,INSERT ON control.work_contracts TO {role}",
        f"GRANT SELECT,UPDATE ON control.work_capacity TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.task_scheduling TO {role}",
        f"GRANT SELECT,INSERT ON control.task_limits TO {role}",
        f"GRANT SELECT,INSERT ON control.work_withdrawals TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.publication_usage TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.worker_jobs TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.decision_jobs TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.plan_runs,control.plan_checks TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.plan_steps TO {role}",
        f"GRANT SELECT,INSERT ON payload.plan_bodies TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.goal_watches,control.goal_evaluations TO {role}",
        f"GRANT SELECT,INSERT ON control.goal_event_sources,control.goal_events TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.goal_check_runs,control.goal_work TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.goal_renewal_policies TO {role}",
        f"GRANT SELECT,INSERT ON control.goal_renewals TO {role}",
        f"GRANT SELECT,INSERT ON control.performance_samples TO {role}",
        f"GRANT SELECT ON control.retained_contents,control.retention_policy TO {role}",
        f"GRANT SELECT,INSERT ON control.configuration_retention TO {role}",
        f"GRANT SELECT ON control.event_source_retention TO {role}",
        "GRANT EXECUTE ON FUNCTION "
        f"control.cleanup_expired_event_configurations(integer) TO {role}",
        f"GRANT SELECT,INSERT ON control.configuration_claims TO {role}",
        f"GRANT UPDATE(record,recovery_action_change_id) ON control.configuration_claims TO {role}",
        f"GRANT SELECT ON control.configuration_recipients TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.cleanup_expired_configurations(integer) TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.retention_bindings TO {role}",
        "GRANT SELECT,INSERT ON control.retention_quarantine,"
        f"control.worker_result_retention TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.deletion_reports TO {role}",
        f"REVOKE UPDATE ON control.retention_health FROM {role}",
        f"GRANT SELECT ON control.retention_health TO {role}",
        "GRANT UPDATE(checked_at,observing_since,state,cleaned,failures,quarantined,pending,"
        "pending_truncated,cursor_kind,cursor_key,capture_gap) "
        f"ON control.retention_health TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.retention_bound(uuid) TO {role}",
        f"GRANT SELECT ON control.retention_removals,control.delivery_tombstones TO {role}",
        f"GRANT EXECUTE ON FUNCTION control.retention_history_bound(timestamptz),"
        f"control.retention_candidates(),control.cleanup_expired_payloads(integer),"
        f"control.finish_artifact_cleanup(uuid,uuid),"
        f"control.apply_retention_quota_refund(uuid),control.freeze_retention_metadata(),"
        f"control.acknowledge_retention_metadata(uuid) TO {role}",
        f"GRANT SELECT,INSERT ON control.observations TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.selection_cursors TO {role}",
        f"GRANT SELECT,INSERT ON control.result_validations TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON payload.result_validations TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.artifacts,payload.artifacts TO {role}",
        f"GRANT SELECT,INSERT,DELETE ON control.artifact_streams TO {role}",
        f"GRANT SELECT,INSERT ON control.worker_history TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.worker_checkpoints TO {role}",
        f"GRANT SELECT,INSERT ON payload.worker_checkpoints TO {role}",
        f"GRANT SELECT,INSERT ON control.recovery_decisions TO {role}",
        f"GRANT SELECT,INSERT ON control.action_reconciliations TO {role}",
        f"GRANT SELECT,INSERT ON control.worker_evidence TO {role}",
        f"GRANT SELECT,INSERT ON payload.worker_results TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.work_searches,control.work_attempts TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON payload.work_attempts TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON control.work_requests,control.work_tasks TO {role}",
        f"GRANT SELECT,INSERT,UPDATE ON payload.work_requests,payload.work_tasks TO {role}",
        f"GRANT SELECT,INSERT ON payload.disclosure_offers TO {role}",
        "GRANT SELECT,INSERT,UPDATE ON control.disclosure_sends,"
        f"payload.disclosure_sends TO {role}",
        "GRANT SELECT,INSERT,UPDATE ON control.activation_slots,"
        f"control.definition_activations TO {role}",
    )
    if connection.execute(text("SELECT kind FROM control.instance")).scalar_one() == "network":
        statements += (
            f"GRANT SELECT,INSERT ON control.network_configuration_retention TO {role}",
            "GRANT UPDATE(effective_delete_by) ON control.network_configuration_retention "
            f"TO {role}",
            f"GRANT SELECT,INSERT ON control.network_configuration_commands TO {role}",
            "GRANT EXECUTE ON FUNCTION "
            f"control.cleanup_expired_network_configurations(integer) TO {role}",
            "GRANT SELECT,INSERT ON control.recovery_membership_enrollment,"
            f"control.recovery_membership_changes TO {role}",
            f"GRANT UPDATE(terminal_receipt) ON control.recovery_membership_changes TO {role}",
            f"GRANT EXECUTE ON FUNCTION control.membership_relay_record(jsonb) TO {role}",
            f"GRANT SELECT ON control.membership_receivers TO {role}",
            f"GRANT SELECT,INSERT,UPDATE ON control.membership_change_events TO {role}",
            "GRANT SELECT,INSERT ON payload.membership_change_events,"
            f"payload.membership_reasons TO {role}",
            "GRANT SELECT,INSERT,UPDATE ON control.memberships,"
            f"control.directory_entries TO {role}",
            f"GRANT SELECT,INSERT ON control.capabilities,payload.capability_bodies TO {role}",
        )
    else:
        # Re-provisioned agent roles may retain the earlier common grants.
        # Column privileges are separate and require an explicit revocation.
        statements += (
            "GRANT SELECT,INSERT ON control.recovery_authority_enrollment,"
            f"control.recovery_authority_outbox TO {role}",
            f"GRANT UPDATE(terminal_receipt) ON control.recovery_authority_outbox TO {role}",
            "GRANT SELECT,INSERT ON control.recovery_action_change_enrollment,"
            f"control.recovery_action_changes,control.recovery_action_change_gaps TO {role}",
            f"GRANT SELECT ON control.recovery_action_change_health TO {role}",
            f"GRANT UPDATE(gap_overflow) ON control.recovery_action_change_health TO {role}",
            f"GRANT UPDATE(terminal_receipt) ON control.recovery_action_changes TO {role}",
            f"GRANT UPDATE(recovery_change_id) ON control.action_reconciliations TO {role}",
            "REVOKE ALL ON control.recovery_membership_enrollment,"
            f"control.recovery_membership_changes FROM {role}",
            f"REVOKE UPDATE(terminal_receipt) ON control.recovery_membership_changes FROM {role}",
            f"REVOKE EXECUTE ON FUNCTION control.membership_relay_record(jsonb) FROM {role}",
            f"REVOKE SELECT,INSERT ON control.network_configuration_retention FROM {role}",
            f"REVOKE UPDATE(effective_delete_by) ON control.network_configuration_retention "
            f"FROM {role}",
            f"REVOKE SELECT,INSERT ON control.network_configuration_commands FROM {role}",
            "REVOKE EXECUTE ON FUNCTION "
            f"control.cleanup_expired_network_configurations(integer) FROM {role}",
        )
    for statement in statements:
        connection.exec_driver_sql(statement)


def report_disk_usage(engine: Engine, used_percent: int) -> None:
    """Publish DB-node disk pressure using a separately trusted monitor credential.

    The monitor samples all PostgreSQL data/WAL/temp filesystems and reports their
    maximum percentage at least every ten seconds. Runtime has SELECT only.
    """
    if type(used_percent) is not int or not 0 <= used_percent <= 100:
        raise ServiceFault("invalid_disk_telemetry")
    try:
        with engine.begin() as connection:
            # Serialize the sampled high-water change with ordinary admission.
            connection.execute(text("SELECT pg_advisory_xact_lock(73194506)"))
            connection.execute(
                text(
                    "INSERT INTO control.storage_pressure VALUES(true,:used,clock_timestamp()) "
                    "ON CONFLICT(singleton) DO UPDATE SET used_percent=excluded.used_percent,"
                    "observed_at=excluded.observed_at"
                ),
                {"used": used_percent},
            )
    except SQLAlchemyError:
        raise ServiceFault("disk_monitor_unavailable") from None


def register_event_source(
    engine: Engine,
    principal_id: UUID,
    source_id: str,
    type_name: str,
    type_version: str,
    payload_schema: dict[str, Any] | bool,
    *,
    journal_profile: Path | None = None,
) -> None:
    """Install an immutable owner event source/type binding under operator authority.

    This provisioning function does not register a principal or expand its scopes.
    Live authority changes remain a separate boundary in ticket 07.
    """
    from mycelial.schema_validation import validate_schemas

    if any(
        not isinstance(value, str) or not 1 <= len(value) <= 256 or "\x00" in value
        for value in (source_id, type_name, type_version)
    ):
        raise ServiceFault("invalid_event_source", 400)
    from mycelial.services.signal_events import validate_signal_source

    validate_signal_source(payload_schema)
    validate_schemas([payload_schema])
    values: dict[str, Any] = {
        "principal": principal_id,
        "source": source_id,
        "name": type_name,
        "version": type_version,
    }
    encoded = rfc8785.dumps(payload_schema)
    from mycelial.services.recovery_first_bound import FirstBoundCapture, record_id

    capture = FirstBoundCapture.for_operator(engine, journal_profile)
    key = [str(principal_id), source_id, type_name, type_version]
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            authority = connection.execute(
                text("SELECT instance_id::text FROM control.instance WHERE singleton")
            ).scalar_one()
            prior_id = connection.execute(
                text(
                    "SELECT body_id FROM control.event_source_retention "
                    "WHERE principal_id=:principal "
                    "AND source_id=:source AND type_name=:name AND type_version=:version"
                ),
                values,
            ).scalar_one_or_none()
    except SQLAlchemyError:
        raise ServiceFault("operator_event_source_failed") from None
    body_id = prior_id or record_id("event_configuration", authority, key)

    def authorize(connection: Connection) -> bool:
        if (
            connection.execute(
                text("SELECT has_table_privilege(current_user,'control.event_sources','INSERT')")
            ).scalar_one()
            is not True
        ):
            raise ServiceFault("forbidden", 403)

        permitted = connection.execute(
            text(
                "SELECT 1 FROM control.principals p CROSS JOIN control.instance i "
                "WHERE p.principal_id=:principal AND p.enabled AND i.kind='agent' AND ("
                "(p.kind IN ('owner_human','owner_service') AND p.owner_id=i.owner_id "
                "AND 'owner:event:publish'=ANY(p.scopes) "
                "AND (p.agent_id IS NULL OR p.agent_id=i.instance_id)) OR "
                "(p.kind='agent' AND p.network_id=i.network_id "
                "AND 'peer:event:publish'=ANY(p.scopes)))"
            ),
            values,
        ).scalar_one_or_none()
        if permitted is None:
            raise ServiceFault("forbidden", 403)
        return (
            connection.execute(
                text(
                    "SELECT 1 FROM control.event_sources WHERE principal_id=:principal "
                    "AND source_id=:source "
                    "AND type_name=:name AND type_version=:version"
                ),
                values,
            ).scalar_one_or_none()
            is not None
        )

    bound = capture.prepare(
        "event_configuration",
        body_id,
        key,
        event_source_digest(values, payload_schema),
        len(encoded),
        guard=authorize,
    )
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            authorize(connection)
            existing = (
                connection.execute(
                    text(
                        "SELECT payload_schema IS NOT NULL AS body_present "
                        "FROM control.event_sources "
                        "WHERE principal_id=:principal "
                        "AND source_id=:source AND type_name=:name AND type_version=:version"
                    ),
                    values,
                )
                .mappings()
                .one_or_none()
            )
            retention = EventSourceRetention()
            digest = event_source_digest(values, payload_schema)
            if existing is not None:
                retained = retention.require(connection, values)
                body_id = retained["body_id"]
                if retained["sha256"] != digest:
                    raise ServiceFault("conflict", 409)
                if not existing["body_present"]:
                    raise ServiceFault("configuration_unavailable", 503)
            else:
                metadata = {**values, "principal": str(principal_id), "schema": payload_schema}
                charge(connection, len(rfc8785.dumps(metadata)) + 4096, 0)
                connection.execute(
                    text(
                        "INSERT INTO control.event_sources VALUES "
                        "(:principal,:source,:name,:version,CAST(:schema AS jsonb))"
                    ),
                    {**values, "schema": encoded.decode()},
                )
                retention.bind(connection, values, digest, capture=bound)
                if bound is not None:
                    capture.complete(connection, bound, encoded, metadata)
        # Recheck actual progress even if this call planned in legacy mode.
        # Another caller can enroll and commit this row before the owning lock.
        capture.publish("event_configuration", body_id)
    except SQLAlchemyError:
        raise ServiceFault("operator_event_source_failed") from None


def register_configuration_recipient(engine: Engine, network: UUID, principal: UUID) -> None:
    """Register a separately provisioned, exact-scope network backup recipient.

    The source owner supplies a privileged operator connection. This helper creates
    neither a credential nor a principal and grants no membership, publication or
    owner authority. Identity rotation requires explicit registration of another
    principal; changing an existing principal's issuer/client never silently
    transfers its old registration.
    """
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            candidate = (
                connection.execute(
                    text(
                        "SELECT p.principal_id,p.network_id,p.issuer,p.subject,p.client_id "
                        "FROM control.principals p JOIN control.membership_publishers m "
                        "ON m.network_id=p.network_id JOIN control.principals publisher "
                        "ON publisher.principal_id=m.principal_id JOIN control.instance i "
                        "ON i.network_id=m.network_id WHERE i.singleton AND i.kind='agent' "
                        "AND i.network_id=:network AND p.principal_id=:principal "
                        "AND p.enabled AND p.kind='network_service' "
                        "AND p.owner_id IS NULL AND p.agent_id IS NULL "
                        "AND p.scopes=ARRAY['network:configuration:claim']::text[] "
                        "AND publisher.enabled AND publisher.kind='network_service' "
                        "AND publisher.network_id=:network AND p.issuer=publisher.issuer "
                        "AND p.principal_id<>publisher.principal_id "
                        "AND p.client_id<>publisher.client_id AND p.subject<>publisher.subject "
                        "FOR UPDATE OF p,publisher"
                    ),
                    {"network": network, "principal": principal},
                )
                .mappings()
                .one_or_none()
            )
            if candidate is None:
                raise ServiceFault("invalid_configuration_recipient", 400)
            existing = (
                connection.execute(
                    text(
                        "SELECT principal_id,network_id,issuer,subject,client_id "
                        "FROM control.configuration_recipients WHERE principal_id=:principal"
                    ),
                    {"principal": principal},
                )
                .mappings()
                .one_or_none()
            )
            if existing is not None:
                if dict(existing) != dict(candidate):
                    raise ServiceFault("conflict", 409)
                return
            charge(connection, 4096, 0)
            connection.execute(
                text(
                    "INSERT INTO control.configuration_recipients "
                    "(principal_id,network_id,issuer,subject,client_id) "
                    "VALUES (:principal_id,:network_id,:issuer,:subject,:client_id)"
                ),
                dict(candidate),
            )
    except SQLAlchemyError:
        raise ServiceFault("operator_configuration_recipient_failed") from None


def register_membership_publisher(
    engine: Engine, network: UUID, principal: UUID, agent_principal: UUID
) -> None:
    """Pin the network's service identity using operator credentials, never event input."""
    try:
        with engine.begin() as connection:
            accepted = connection.execute(
                text(
                    "SELECT p.principal_id FROM control.principals p JOIN control.instance i "
                    "ON i.network_id=p.network_id WHERE i.kind='agent' AND i.network_id=:network "
                    "AND p.principal_id=:principal AND p.enabled AND p.kind='network_service' "
                    "AND 'network:membership:publish'=ANY(p.scopes)"
                ),
                {"network": network, "principal": principal},
            ).scalar_one_or_none()
            if accepted is None:
                raise ServiceFault("invalid_membership_publisher")
            connection.execute(
                text(
                    "INSERT INTO control.membership_publishers "
                    "VALUES (:network,:principal,:agent_principal)"
                ),
                {"network": network, "principal": principal, "agent_principal": agent_principal},
            )
    except SQLAlchemyError:
        raise ServiceFault("operator_publisher_registration_failed") from None


def revoke_identity(
    engine: Engine,
    issuer: str,
    kind: str,
    reference: str,
    reason: str,
    *,
    recovery_journal_profile: Path | None = None,
) -> None:
    """Append an irreversible scoped denial; runtime roles cannot revoke or un-revoke trust.

    Issuer signing keys use kid, clients use registered client_id, and DPoP keys
    use the public JWK thumbprint. Rotation uses a new reference and preserves
    the separately registered principal; a directory write cannot alter these rows.
    A separately registered revocation producer may retain independent custody.
    Once enrolled, omitting that protected profile cannot bypass its barrier.
    """
    if (
        type(kind) is not str
        or kind not in {"issuer", "client", "proof", "client_key"}
        or type(issuer) is not str
        or not 1 <= len(issuer) <= 2048
        or "\x00" in issuer
        or type(reference) is not str
        or not 1 <= len(reference) <= 256
        or "\x00" in reference
        or type(reason) is not str
        or not 1 <= len(reason) <= 64
        or not reason.isascii()
        or not all(c.isalnum() or c == "_" for c in reason)
    ):
        raise ServiceFault("invalid_identity_revocation")
    try:
        from mycelial.services.recovery_revocation import (
            require_revocation_profile,
            revoke_captured,
        )

        if recovery_journal_profile is not None:
            revoke_captured(engine, issuer, kind, reference, reason, recovery_journal_profile)
            return
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            require_revocation_profile(connection)
            if (
                connection.execute(
                    text("SELECT EXISTS(SELECT 1 FROM control.principals WHERE issuer=:issuer)"),
                    {"issuer": issuer},
                ).scalar_one()
                is not True
            ):
                raise ServiceFault("unregistered_revocation_issuer")
            connection.execute(
                text(
                    "INSERT INTO control.identity_revocations(issuer,kind,reference,reason_code) "
                    "VALUES (:issuer,:kind,:reference,:reason) ON CONFLICT DO NOTHING"
                ),
                {"issuer": issuer, "kind": kind, "reference": reference, "reason": reason},
            )
    except SQLAlchemyError:
        raise ServiceFault("operator_revocation_failed") from None


def register_membership_receiver(engine: Engine, agent: UUID, origin: str) -> None:
    """Pin an affected agent's explicit control origin; never derive it from its public port."""
    from urllib.parse import urlsplit

    from mycelial.identity._wire import canonical_uri

    try:
        if agent.version != 4 or canonical_uri(origin) != origin or urlsplit(origin).path != "/":
            raise ValueError
        with engine.begin() as connection:
            if (
                connection.execute(text("SELECT kind FROM control.instance")).scalar_one()
                != "network"
            ):
                raise ServiceFault("network_operator_required")
            connection.execute(
                text("INSERT INTO control.membership_receivers VALUES (:agent,:origin)"),
                {"agent": agent, "origin": origin},
            )
    except ValueError:
        raise ServiceFault("invalid_membership_receiver") from None
    except SQLAlchemyError:
        raise ServiceFault("operator_receiver_registration_failed") from None


def publish_event_source_removals(engine: Engine, *, journal_profile: Path) -> dict[str, bool]:
    """Publish actual event-schema erasure only through its separate protected operator producer."""
    from mycelial.services.recovery_first_bound import FirstBoundCapture
    from mycelial.services.recovery_record_removal import RecordRemovalCapture

    source = RecordRemovalCapture(FirstBoundCapture.for_operator(engine, journal_profile))
    source.prepare_pending()
    source.publish()
    return {"pending": source.pending()}
