"""Keep service identity, durable proof replay and private relationships in PostgreSQL."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import IdentityDenied, PrincipalIdentity, ProofUse
from mycelial.identity.models import AuthenticatedIdentity, IdentityUnavailable, PrincipalKind
from mycelial.services.database import DatabasePools, require_schema
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import ServiceFault, ServiceSettings

if TYPE_CHECKING:
    from mycelial.services.recovery_relay_reclaim import RelayKind

CONTROL_LIMIT = 124 * 1048576
PAYLOAD_LIMIT = 256 * 1048576
ORDINARY_PAYLOAD_LIMIT = 252 * 1048576
PUBLISHER_CONTROL_LIMIT = 4 * 1048576

# Startup least-privilege probe for the ticket 48 delivery evidence tables
# (delivery matrix decision 22, Standards/Spec review S-5). It is true only
# when the runtime role can update exactly ``terminal_receipt`` on the relay
# table and nothing else on the three tables:
#
# - ``has_table_privilege(..., 'UPDATE')`` reports only a table-level grant,
#   so it is checked explicitly next to ``DELETE`` and ``TRUNCATE``.
# - A column-level ``UPDATE`` grant is invisible to that check, so every live
#   column of every table is probed with ``has_column_privilege``. The only
#   column allowed is the relay's ``terminal_receipt``. Enumerating
#   ``pg_attribute`` keeps a column added by a later migration covered.
#
# The v0081 triggers still refuse such updates; this probe refuses to start
# with a mis-granted role instead of relying on that second layer alone.
DELIVERY_EVIDENCE_PRIVILEGE_PROBE = """
    SELECT has_column_privilege(current_user,
        'control.recovery_delivery_changes','terminal_receipt','UPDATE')
    AND NOT has_table_privilege(current_user,
        'control.recovery_delivery_changes','UPDATE,DELETE,TRUNCATE')
    AND NOT has_table_privilege(current_user,
        'control.recovery_delivery_gaps','UPDATE,DELETE,TRUNCATE')
    AND NOT has_table_privilege(current_user,
        'control.recovery_delivery_enrollment','UPDATE,DELETE,TRUNCATE')
    AND NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid IN (
                'control.recovery_delivery_changes'::regclass,
                'control.recovery_delivery_gaps'::regclass,
                'control.recovery_delivery_enrollment'::regclass)
            AND a.attnum > 0
            AND NOT a.attisdropped
            AND NOT (
                a.attrelid = 'control.recovery_delivery_changes'::regclass
                AND a.attname = 'terminal_receipt')
            AND has_column_privilege(current_user, a.attrelid, a.attnum, 'UPDATE'))
"""

# Startup probe for ticket 62. The runtime role may only call the outer reclaim
# function. Nobody else but its NOLOGIN owner may, and the runtime role may not
# write a tombstone, change a recorded charge or reach the per-kind delete step.
RELAY_RECLAIM_PRIVILEGE_PROBE = """
    SELECT has_function_privilege(current_user,
        'control.reclaim_relays(control.relay_kind,uuid[],text[],uuid)','EXECUTE')
    AND NOT has_function_privilege(current_user,
        'control.reclaim_relay_rows(control.relay_kind,uuid[])','EXECUTE')
    AND (
        SELECT count(*)=2 AND bool_and(p.prosecdef=(p.proname='reclaim_relays')
            AND NOT o.rolcanlogin AND NOT o.rolsuper
            AND o.rolname=(SELECT database_role FROM control.recovery_relay_reclaim_role)
            AND NOT EXISTS (
                SELECT 1 FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) AS a
                WHERE a.grantee<>p.proowner AND NOT (p.proname='reclaim_relays'
                    AND a.grantee=(SELECT oid FROM pg_roles WHERE rolname=current_user))))
        FROM pg_catalog.pg_proc AS p JOIN pg_catalog.pg_roles AS o ON o.oid=p.proowner
        WHERE p.pronamespace='control'::regnamespace
            AND p.proname IN ('reclaim_relays','reclaim_relay_rows'))
    AND has_table_privilege(current_user,'control.recovery_relay_tombstones','SELECT')
    AND has_table_privilege(current_user,'control.recovery_relay_charges','SELECT')
    AND has_table_privilege(current_user,'control.recovery_relay_charges','INSERT')
    AND has_table_privilege(current_user,'control.recovery_relay_reclaim_batch','SELECT')
    AND has_table_privilege(current_user,'control.recovery_relay_reclaim_batch','INSERT')
    AND has_table_privilege(current_user,'control.recovery_relay_reclaim_batch','DELETE')
    AND NOT has_any_column_privilege(current_user,'control.recovery_relay_tombstones',
        'INSERT,UPDATE')
    AND NOT has_any_column_privilege(current_user,'control.recovery_relay_reclaim_role',
        'INSERT,UPDATE')
    AND NOT has_any_column_privilege(current_user,'control.recovery_relay_charges','UPDATE')
    AND NOT has_any_column_privilege(current_user,'control.recovery_relay_reclaim_batch','UPDATE')
    AND NOT has_table_privilege(current_user,'control.recovery_relay_tombstones','DELETE,TRUNCATE')
    AND NOT has_table_privilege(current_user,'control.recovery_relay_charges','DELETE,TRUNCATE')
    AND NOT has_table_privilege(current_user,
        'control.recovery_relay_reclaim_role','DELETE,TRUNCATE')
    AND NOT has_table_privilege(current_user,'control.recovery_relay_reclaim_batch','TRUNCATE')
"""


def check_disk(connection: Connection, *, dispatch: bool = False) -> None:
    """Fail closed on absent/stale PostgreSQL-node telemetry, preserving control I/O.

    A separately privileged node monitor updates this row at least every ten seconds.
    Runtime roles cannot forge disk evidence. Do not probe a remote DB using local disk.
    """
    connection.execute(text("SELECT pg_advisory_xact_lock_shared(73194506)"))
    accepted = connection.execute(
        text(
            "SELECT 1 FROM control.storage_pressure WHERE singleton "
            "AND observed_at BETWEEN clock_timestamp()-interval '30 seconds' "
            "AND clock_timestamp()+interval '5 seconds' AND used_percent<:limit"
        ),
        {"limit": 90 if dispatch else 80},
    ).scalar_one_or_none()
    if accepted is None:
        raise ServiceFault("storage_pressure")


def charge(
    connection: Connection,
    control: int,
    payload: int,
    *,
    safety: bool = False,
    admission: bool = True,
    capture: bool = True,
) -> None:
    """Reserve logical storage atomically, retaining the four-MiB safety reserve."""
    if admission and not safety:
        check_disk(connection)
    control_limit = 128 * 1048576 if safety or control <= 0 else CONTROL_LIMIT
    # Non-growing bookkeeping may run while a safety reserve is in use;
    # new ordinary payload may never consume that reserved headroom.
    payload_limit = PAYLOAD_LIMIT if safety or payload <= 0 else ORDINARY_PAYLOAD_LIMIT
    if capture:
        from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE

        quota = connection.info.get(QUOTA_CAPTURE)
        if quota is not None:
            quota.prepare(
                connection,
                "storage",
                quota.instance,
                control,
                payload,
                (control_limit, payload_limit),
                safety=safety,
            )
    accepted = connection.execute(
        text(
            "UPDATE control.storage_usage SET control_bytes=control_bytes+:control, "
            "payload_bytes=payload_bytes+:payload WHERE control_bytes+:control BETWEEN 0 "
            "AND :control_limit AND payload_bytes+:payload BETWEEN 0 AND :payload_limit "
            "RETURNING singleton"
        ),
        {
            "control": control,
            "payload": payload,
            "control_limit": control_limit,
            "payload_limit": payload_limit,
        },
    ).scalar_one_or_none()
    if accepted is None:
        raise ServiceFault("rate_limited", 429)


def charge_publisher(
    connection: Connection,
    principal_id: UUID,
    control: int,
    payload: int,
    *,
    safety: bool = False,
) -> None:
    """Charge the authenticated publisher's retained records, never a body-selected identity.

    Call within the same transaction and global admission lock as publication/result
    writes. Quota counters are bounded bookkeeping, not another publication payload.
    """
    from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE

    quota = connection.info.get(QUOTA_CAPTURE)
    if quota is not None:
        quota.prepare(
            connection,
            "publisher",
            principal_id,
            control,
            payload,
            (PUBLISHER_CONTROL_LIMIT, 16777216),
            safety=safety,
        )
    connection.execute(
        text(
            "INSERT INTO control.publication_usage(principal_id) VALUES (:principal) "
            "ON CONFLICT DO NOTHING"
        ),
        {"principal": principal_id},
    )
    accepted = connection.execute(
        text(
            "UPDATE control.publication_usage SET control_bytes=control_bytes+:control,"
            "payload_bytes=payload_bytes+:payload WHERE principal_id=:principal "
            "AND control_bytes+:control BETWEEN 0 AND :limit "
            "AND payload_bytes+:payload BETWEEN 0 AND 16777216 RETURNING principal_id"
        ),
        {
            "principal": principal_id,
            "control": control,
            "payload": payload,
            "limit": PUBLISHER_CONTROL_LIMIT,
        },
    ).scalar_one_or_none()
    if accepted is None:
        raise ServiceFault("rate_limited", 429)


def peer_publisher(connection: Connection, own_agent: str, agent: UUID) -> UUID | None:
    """Name the principal whose limit pays for a relay that another agent caused.

    Without a known principal the shared budget pays, as for this agent's own work.
    """
    if str(agent) == own_agent:
        return None
    found = connection.execute(
        text(
            "SELECT principal_id FROM control.principals "
            "WHERE agent_id=:agent AND kind='agent' ORDER BY enabled DESC,principal_id LIMIT 1"
        ),
        {"agent": agent},
    ).scalar_one_or_none()
    return None if found is None else UUID(str(found))


def charge_relay(
    connection: Connection,
    kind: RelayKind,
    key: UUID,
    amount: int,
    *,
    publisher: UUID | None = None,
    safety: bool = False,
    admission: bool = False,
) -> None:
    """Charge one capture relay and record what a later reclaim must refund.

    ``publisher`` is the authenticated peer whose request caused the relay, and
    None for an owner or local change (ticket 62, Q1). A mandatory relay never
    charges the peer: that quota has no reserve, and a stop must not be refused.
    """
    if safety:
        publisher = None
    charge(connection, amount, 0, safety=safety, admission=admission)
    if publisher is not None:
        charge_publisher(connection, publisher, amount, 0)
    connection.execute(
        text(
            "INSERT INTO control.recovery_relay_charges"
            "(relay_kind,relay_key,control_bytes,publisher_id) "
            "VALUES(CAST(:kind AS control.relay_kind),:key,:amount,:publisher)"
        ),
        {"kind": kind, "key": key, "amount": amount, "publisher": publisher},
    )


class ControlStore:
    """Read only operator-provisioned identity; no body claim can create a principal."""

    def __init__(
        self, pools: DatabasePools, settings: ServiceSettings, *, control: bool = True
    ) -> None:
        """Bind the caller's bounded pools to exactly one configured service."""
        self.pools = pools
        self.settings = settings
        self._identity_pool = pools.control if control else pools.ordinary
        self._control = control
        from mycelial.services.recovery_accounting_changes import AccountingCapture
        from mycelial.services.recovery_action_changes import ActionChanges

        self.accounting = AccountingCapture(self)
        pools.control.accounting = pools.ordinary.accounting = self.accounting
        self.actions = ActionChanges(self)
        pools.control.actions = pools.ordinary.actions = self.actions
        from mycelial.services.recovery_child_changes import ChildCapture

        # Child-task capture (ticket 46) is wired here; owners call it explicitly.
        self.child = ChildCapture(self)
        from mycelial.services.recovery_session_changes import SessionCapture

        # Session capture (ticket 47) is wired here; owners call it explicitly.
        self.session = SessionCapture(self)
        from mycelial.services.recovery_delivery_changes import DeliveryCapture

        # Delivery capture (ticket 48) is wired here; owners call it explicitly.
        # ``delivery`` already names ``DeliveryStore`` in callers (decision 1).
        self.delivery_changes = DeliveryCapture(self)
        from mycelial.services.recovery_accounting_changes import AccountingRelays
        from mycelial.services.recovery_action import BrokerClaimRelays, BrokerObservationRelays
        from mycelial.services.recovery_action_changes import ActionRelays
        from mycelial.services.recovery_allocation_reclaim import allocation_relays
        from mycelial.services.recovery_authority import AuthorityRelays
        from mycelial.services.recovery_capture import FencingRelays
        from mycelial.services.recovery_child_changes import ChildRelays
        from mycelial.services.recovery_consent import ConsentRelays
        from mycelial.services.recovery_content_reclaim import content_relays
        from mycelial.services.recovery_delivery_changes import DeliveryRelays
        from mycelial.services.recovery_membership import MembershipRelays
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        from mycelial.services.recovery_session_changes import SessionRelays
        from mycelial.services.recovery_work import WorkAcceptanceRelays
        from mycelial.services.recovery_worker_checkpoint import WorkerCheckpointRelays
        from mycelial.services.recovery_worker_launch import WorkerLaunchRelays
        from mycelial.services.recovery_worker_session import WorkerSessionRelays
        from mycelial.services.recovery_worker_stop import WorkerStopRelays

        # Relay reclaim (ticket 62). A family registers with its own delete code.
        self.relays = RelayReclaimer(
            self,
            (
                DeliveryRelays(self.delivery_changes),
                AccountingRelays(self.accounting),
                ChildRelays(self.child),
                ActionRelays(self.actions),
                SessionRelays(self.session),
                WorkerSessionRelays(self),
                AuthorityRelays(self),
                FencingRelays(self),
                MembershipRelays(self),
                *allocation_relays(self),
                BrokerObservationRelays(self),
                BrokerClaimRelays(self),
                ConsentRelays(self),
                *content_relays(self),
                WorkerStopRelays(self),
                WorkerLaunchRelays(self),
                WorkerCheckpointRelays(self),
                WorkAcceptanceRelays(self),
            ),
        )

    def require_quota_publication(
        self, connection: Connection, publisher: UUID | None = None
    ) -> None:
        """Deny fresh use of source storage or an exact publisher budget pending proof."""
        self.accounting.require(connection, "storage_usage", UUID(self.settings.instance_id))
        if publisher is not None:
            self.accounting.require(connection, "publication_usage", publisher)

    @staticmethod
    def check_clock(connection: Connection) -> None:
        """Deny fresh authority when the application and authoritative database diverge."""
        observed = connection.execute(
            text("SELECT extract(epoch FROM clock_timestamp())")
        ).scalar_one()
        if abs(float(observed) - time.time()) > 5:
            raise ServiceFault("untrustworthy_clock")

    @staticmethod
    def assert_trust(
        connection: Connection,
        issuer: str,
        kid: str,
        client: str,
        proof: str,
        *,
        assertion: str | None = None,
    ) -> None:
        """Check public bindings while the caller holds its mutation storage lock."""
        ControlStore.check_clock(connection)
        revoked = connection.execute(
            text(
                "SELECT 1 FROM control.identity_revocations WHERE issuer=:issuer AND "
                "((kind='issuer' AND reference=:kid) OR (kind='client' AND reference=:client) "
                "OR (kind='proof' AND reference=:proof) OR "
                "(kind='client_key' AND reference=:assertion)) LIMIT 1"
            ),
            {
                "issuer": issuer,
                "kid": kid,
                "client": client,
                "proof": proof,
                "assertion": assertion,
            },
        ).scalar_one_or_none()
        if revoked is not None:
            raise ServiceFault("identity_revoked", 401)

    def assert_identity_current(
        self, connection: Connection, identity: AuthenticatedIdentity
    ) -> None:
        """Fence verified identity against revocation before a protected mutation.

        Explicit compatibility callers supply already authenticated identities;
        production verification always retains its verified public trust tuple.
        """
        if identity.trust is not None:
            trust = identity.trust
            self.assert_trust(
                connection, trust.issuer, trust.issuer_kid, trust.client_id, trust.proof_thumbprint
            )

    def check_identity_trust(self, issuer: str, kid: str, client: str, proof: str) -> None:
        """Recheck persisted operator revocations for every call, even with warm keys."""
        try:
            with self._identity_pool.begin() as connection:
                require_schema(connection, runtime=True)
                self.assert_trust(connection, issuer, kid, client, proof)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def check_ready(self) -> None:
        """Probe compatibility, role privilege, clock and immutable service bindings."""
        try:
            with self.pools.control.connect() as connection:
                require_schema(connection, runtime=True)
                row = connection.execute(text("SELECT * FROM control.instance")).mappings().one()
                if (
                    str(row["instance_id"]) != self.settings.instance_id
                    or row["kind"] != self.settings.kind
                    or (str(row["owner_id"]) if row["owner_id"] else None) != self.settings.owner_id
                    or str(row["network_id"]) != self.settings.network_id
                ):
                    raise ServiceFault("service_database_binding_mismatch")
                self.check_clock(connection)
                grants = connection.execute(
                    text("""
                    SELECT bool_and(has_table_privilege(current_user,p.table_name,u.operation))
                    FROM (VALUES
                        ('control.storage_pressure',ARRAY['SELECT']),
                        ('control.approvals',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goals',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.request_allocations',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.goal_inputs',ARRAY['SELECT','INSERT']),
                        ('control.origin_contents',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.recovery_collection_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_collection_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_derived_collection_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_task_derivation_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_consent_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_consent_health',ARRAY['SELECT']),
                        ('control.recovery_file_staging',ARRAY['SELECT','INSERT']),
                        ('control.recovery_file_staging_health',ARRAY['SELECT']),
                        ('control.recovery_accounting_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_accounting_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_accounting_changes_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_accounting_changes',ARRAY['SELECT','INSERT']),
                        ('control.recovery_accounting_gaps',ARRAY['SELECT','INSERT']),
                        ('control.recovery_child_changes_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_child_changes',ARRAY['SELECT','INSERT']),
                        ('control.recovery_child_gaps',ARRAY['SELECT','INSERT']),
                        ('control.recovery_session_changes',ARRAY['SELECT','INSERT']),
                        ('control.recovery_session_gaps',ARRAY['SELECT','INSERT']),
                        ('control.recovery_delivery_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_delivery_changes',ARRAY['SELECT','INSERT']),
                        ('control.recovery_delivery_gaps',ARRAY['SELECT','INSERT']),
                        ('control.recovery_allocation_closures',ARRAY['SELECT','INSERT']),
                        ('control.recovery_allocation_claims',ARRAY['SELECT','INSERT']),
                        ('control.recovery_allocation_observations',ARRAY['SELECT','INSERT']),
                        ('control.recovery_work_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_worker_checkpoints',ARRAY['SELECT','INSERT']),
                        ('control.recovery_worker_checkpoint_removals',ARRAY['SELECT','INSERT']),
                        ('control.recovery_worker_checkpoint_quarantines',
                            ARRAY['SELECT','INSERT']),
                        ('control.recovery_checkpoint_bound_gaps',ARRAY['SELECT']),
                        ('control.recovery_worker_stops',ARRAY['SELECT','INSERT']),
                        ('control.recovery_worker_sessions',ARRAY['SELECT','INSERT']),
                        ('control.recovery_worker_launches',ARRAY['SELECT','INSERT']),
                        ('control.recovery_work_acceptances',ARRAY['SELECT','INSERT']),
                        ('control.recovery_allocation_tasks',ARRAY['SELECT','INSERT']),
                        ('control.recovery_action_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_action_claims',ARRAY['SELECT','INSERT']),
                        ('control.recovery_file_collection_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_file_collection_outbox',ARRAY['SELECT','INSERT']),
                        ('control.recovery_retention_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_retention_records',ARRAY['SELECT','INSERT']),
                        ('control.recovery_received_collections',ARRAY['SELECT','INSERT']),
                        ('payload.origin_contents',ARRAY['SELECT','INSERT']),
                        ('control.disclosure_decisions',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.disclosure_decisions',ARRAY['SELECT','INSERT']),
                        ('control.performance_samples',ARRAY['SELECT','INSERT']),
                        ('control.retained_contents',ARRAY['SELECT']),
                        ('control.retention_policy',ARRAY['SELECT']),
                        ('control.retention_bindings',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.retention_quarantine',ARRAY['SELECT','INSERT']),
                        ('control.worker_result_retention',ARRAY['SELECT','INSERT']),
                        ('control.deletion_reports',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.retention_health',ARRAY['SELECT']),
                        ('control.retention_removals',ARRAY['SELECT']),
                        ('control.recovery_deletion_enrollment',ARRAY['SELECT','INSERT']),
                        ('control.recovery_deletion_publications',ARRAY['SELECT','INSERT']),
                        ('control.delivery_tombstones',ARRAY['SELECT']),
                        ('control.selection_cursors',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.result_validations',ARRAY['SELECT','INSERT']),
                        ('payload.result_validations',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.work_capacity',ARRAY['SELECT','UPDATE']),
                        ('control.work_searches',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.work_attempts',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.work_attempts',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.work_contracts',ARRAY['SELECT','INSERT']),
                        ('control.work_requests',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.work_tasks',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.work_requests',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.work_tasks',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.disclosure_offers',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.disclosure_offers',ARRAY['SELECT','INSERT']),
                        ('control.disclosure_sends',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.disclosure_sends',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.broker_actions',ARRAY['SELECT','INSERT','UPDATE']),
                        ('payload.broker_actions',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.definitions',ARRAY['SELECT','INSERT']),
                        ('payload.definition_bodies',ARRAY['SELECT','INSERT']),
                        ('control.activation_slots',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.definition_activations',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_check_runs',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_renewal_policies',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_renewals',ARRAY['SELECT','INSERT']),
                        ('control.goal_work',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_watches',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_evaluations',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.goal_event_sources',ARRAY['SELECT','INSERT']),
                        ('control.goal_events',ARRAY['SELECT','INSERT']),
                        ('control.event_sources',ARRAY['SELECT']),
                        ('control.identity_revocations',ARRAY['SELECT']),
                        ('control.membership_publishers',ARRAY['SELECT']),
                        ('control.configuration_recipients',ARRAY['SELECT']),
                        ('control.membership_observations',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.membership_events',ARRAY['SELECT','INSERT']),
                        ('payload.safety_command_results',ARRAY['SELECT','INSERT']),
                        ('control.inbox',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.outbox',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.delivery_publishers',ARRAY['SELECT','INSERT','UPDATE']),
                        ('control.delivery_usage',ARRAY['SELECT','UPDATE']),
                        ('control.coordinator',ARRAY['SELECT','UPDATE']),
                        ('payload.deliveries',ARRAY['SELECT','INSERT'])
                    ) AS p(table_name,operations)
                    CROSS JOIN LATERAL unnest(p.operations) AS u(operation)
                """)
                ).scalar_one()
                cleanup_grants = connection.execute(
                    text("""
                        SELECT bool_and(has_function_privilege(current_user,p.signature,'EXECUTE'))
                        FROM (VALUES
                            ('control.retention_bound(uuid)'),
                            ('control.retention_history_bound(timestamptz)'),
                            ('control.retention_candidates()'),
                            ('control.cleanup_expired_payloads(integer)'),
                            ('control.finish_artifact_cleanup(uuid,uuid)'),
                            ('control.apply_retention_quota_refund(uuid)'),
                            ('control.freeze_retention_metadata()'),
                            ('control.acknowledge_retention_metadata(uuid)')
                        ) AS p(signature)
                    """)
                ).scalar_one()
                private_proof_access = connection.execute(
                    text("""
                        SELECT bool_or(has_function_privilege(current_user,p.signature,'EXECUTE'))
                        FROM (VALUES
                            ('control.prove_retention_removal(text,text,timestamptz,bigint)'),
                            ('control.prove_retention_removal_before_records(text,text,timestamptz,bigint)'),
                            ('control.prove_retention_removal_before_quota_hold(text,text,timestamptz,bigint)'),
                            ('control.prove_retention_removal_before_metadata(text,text,timestamptz,bigint)'),
                            ('control.stage_retention_metadata(text,text,bigint)'),
                            ('control.note_retention_metadata_gap()')
                        ) AS p(signature)
                    """)
                ).scalar_one()
                retained_metadata_grants = connection.execute(
                    text("""
                        SELECT bool_and(has_column_privilege(current_user,p.relation,p.column_name,
                            'UPDATE') = p.allowed)
                        FROM (VALUES
                            ('control.storage_usage','control_bytes',true),
                            ('control.storage_usage','payload_bytes',true),
                            ('control.storage_usage','proof_replay_bytes',true),
                            ('control.storage_usage','retention_metadata_bytes',false),
                            ('control.retention_health','checked_at',true),
                            ('control.retention_health','observing_since',true),
                            ('control.retention_health','state',true),
                            ('control.retention_health','cleaned',true),
                            ('control.retention_health','failures',true),
                            ('control.retention_health','quarantined',true),
                            ('control.retention_health','pending',true),
                            ('control.retention_health','pending_truncated',true),
                            ('control.retention_health','cursor_kind',true),
                            ('control.retention_health','cursor_key',true),
                            ('control.retention_health','capture_gap',true),
                            ('control.retention_health','quota_open_bytes',false),
                            ('control.retention_health','quota_open_sha256',false),
                            ('control.retention_health','quota_frozen_id',false),
                            ('control.retention_health','quota_frozen_sha256',false),
                            ('control.retention_health','quota_frozen_bytes',false),
                            ('control.retention_health','quota_frozen_applied',false),
                            ('control.retention_health','quota_metadata_gap',false),
                            ('control.retention_removals','quota_can_fuse_metadata',false)
                        ) AS p(relation,column_name,allowed)
                    """)
                ).scalar_one()
                if (
                    self.settings.kind == "agent"
                    and not connection.execute(
                        text("""
                        SELECT has_table_privilege(
                            current_user,'control.recovery_authority_enrollment','SELECT')
                        AND has_table_privilege(
                            current_user,'control.recovery_authority_enrollment','INSERT')
                        AND has_table_privilege(
                            current_user,'control.recovery_authority_outbox','SELECT')
                        AND has_table_privilege(
                            current_user,'control.recovery_authority_outbox','INSERT')
                        AND has_column_privilege(current_user,'control.recovery_authority_outbox',
                            'terminal_receipt','UPDATE')
                        """)
                    ).scalar_one()
                ):
                    raise ServiceFault("runtime_role_incompatible")
                if (
                    self.settings.kind == "agent"
                    and not connection.execute(
                        text("""
                        SELECT has_table_privilege(current_user,
                            'control.recovery_action_change_enrollment','SELECT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_change_enrollment','INSERT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_change_gaps','SELECT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_change_gaps','INSERT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_changes','SELECT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_changes','INSERT')
                        AND has_table_privilege(current_user,
                            'control.recovery_action_change_health','SELECT')
                        AND has_column_privilege(current_user,
                            'control.recovery_action_change_health','gap_overflow','UPDATE')
                        AND has_column_privilege(current_user,
                            'control.recovery_action_changes','terminal_receipt','UPDATE')
                        AND NOT has_column_privilege(current_user,
                            'control.recovery_action_changes','capsule','UPDATE')
                        AND NOT has_table_privilege(current_user,
                            'control.recovery_action_changes','DELETE')
                        AND has_column_privilege(current_user,
                            'control.action_reconciliations','recovery_change_id','UPDATE')
                        AND NOT has_column_privilege(current_user,
                            'control.action_reconciliations','receipt','UPDATE')
                        AND has_column_privilege(current_user,
                            'control.configuration_claims','recovery_action_change_id','UPDATE')
                        AND NOT has_column_privilege(current_user,
                            'control.configuration_claims','request_sha256','UPDATE')
                    """)
                    ).scalar_one()
                ):
                    raise ServiceFault("runtime_role_incompatible")
                if (
                    cleanup_grants is not True
                    or private_proof_access is not False
                    or retained_metadata_grants is not True
                    or not connection.execute(
                        text("""
                            SELECT has_column_privilege(current_user,
                                'control.recovery_accounting_changes','terminal_receipt','UPDATE')
                            AND NOT has_column_privilege(current_user,
                                'control.recovery_accounting_changes','capsule','UPDATE')
                            AND NOT has_table_privilege(current_user,
                                'control.recovery_accounting_changes','DELETE')
                            AND has_column_privilege(current_user,
                                'control.recovery_child_changes','terminal_receipt','UPDATE')
                            AND NOT has_column_privilege(current_user,
                                'control.recovery_child_changes','capsule','UPDATE')
                            AND NOT has_table_privilege(current_user,
                                'control.recovery_child_changes','DELETE')
                            AND has_column_privilege(current_user,
                                'control.recovery_session_changes','terminal_receipt','UPDATE')
                            AND NOT has_column_privilege(current_user,
                                'control.recovery_session_changes','capsule','UPDATE')
                            AND NOT has_table_privilege(current_user,
                                'control.recovery_session_changes','DELETE')
                            AND NOT has_table_privilege(current_user,
                                'control.recovery_session_gaps','DELETE,UPDATE')
                        """)
                    ).scalar_one()
                    or connection.execute(text(DELIVERY_EVIDENCE_PRIVILEGE_PROBE)).scalar_one()
                    is not True
                    or connection.execute(text(RELAY_RECLAIM_PRIVILEGE_PROBE)).scalar_one()
                    is not True
                    or grants is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_collection_outbox','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_derived_collection_outbox','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_consent_health','capture_gap','UPDATE') AND "
                            "has_column_privilege(current_user,'control.recovery_consent_outbox',"
                            "'profile_sha256','UPDATE') AND has_column_privilege(current_user,"
                            "'control.recovery_consent_outbox','intent_receipt','UPDATE') AND "
                            "has_column_privilege(current_user,'control.recovery_consent_outbox',"
                            "'terminal_receipt','UPDATE') AND "
                            "has_column_privilege(current_user,'control.recovery_file_staging_health',"
                            "'capture_gap','UPDATE') AND (SELECT bool_and(has_column_privilege("
                            "current_user,'control.recovery_file_staging',column_name,'UPDATE')) "
                            "FROM unnest(ARRAY['intent_receipt','admission_xid','end_outcome',"
                            "'ended_at','end_xid','completion','completion_xid',"
                            "'terminal_receipt']) "
                            "AS columns(column_name)) AND (SELECT bool_and(has_column_privilege("
                            "current_user,'control.recovery_received_collections',column_name,"
                            "'UPDATE')) FROM unnest(ARRAY['intent_receipt','admission_xid',"
                            "'completion','completion_xid','terminal_receipt']) "
                            "AS columns(column_name))"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_task_derivation_outbox',"
                            "'terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_accounting_outbox','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_allocation_closures','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_allocation_claims','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_allocation_observations',"
                            "'terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_allocation_tasks','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_worker_stops','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_worker_checkpoints','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_worker_checkpoint_quarantines',"
                            "'terminal_receipt','UPDATE') AND has_function_privilege("
                            "current_user,'control.checkpoint_bound_pending(uuid)','EXECUTE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_worker_sessions','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_worker_launches','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_work_acceptances','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_action_claims','terminal_receipt','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text(
                            "SELECT has_column_privilege(current_user,"
                            "'control.recovery_file_collection_outbox',"
                            "'terminal_receipt','UPDATE') "
                            "AND has_column_privilege(current_user,"
                            "'control.recovery_file_collection_outbox','completion','UPDATE')"
                        )
                    ).scalar_one()
                    is not True
                    or connection.execute(
                        text("""
                            SELECT bool_or(has_table_privilege(current_user,t.name,o.operation))
                            FROM (VALUES ('control.storage_pressure'),('control.event_sources'),
                                ('control.identity_revocations'),('control.membership_publishers'),
                                ('control.configuration_recipients'),
                                ('control.recovery_retention_floor_enrollment'),
                                ('control.recovery_file_floor_health'),
                                ('control.recovery_checkpoint_bound_gaps'),
                                ('control.recovery_retention_floor_operations'))
                                AS t(name)
                            CROSS JOIN (VALUES ('INSERT'),('UPDATE'),('DELETE'),('TRUNCATE'))
                                AS o(operation)
                        """)
                    ).scalar_one()
                    is not False
                ):
                    raise ServiceFault("runtime_database_grants_missing")
                count = connection.execute(
                    text("SELECT count(*) FROM control.principals WHERE enabled")
                ).scalar_one()
                if not count:
                    raise ServiceFault("identity_registry_empty")
                if self.settings.kind == "network":
                    grants = connection.execute(
                        text("""
                        SELECT bool_and(has_table_privilege(current_user,p.table_name,u.operation))
                        FROM (VALUES
                            ('control.memberships',ARRAY['SELECT','INSERT','UPDATE']),
                            ('control.membership_receivers',ARRAY['SELECT']),
                            ('control.membership_change_events',ARRAY['SELECT','INSERT','UPDATE']),
                            ('payload.membership_change_events',ARRAY['SELECT','INSERT']),
                            ('payload.membership_reasons',ARRAY['SELECT','INSERT']),
                            ('control.directory_entries',ARRAY['SELECT','INSERT','UPDATE']),
                            ('control.capabilities',ARRAY['SELECT','INSERT']),
                            ('control.publication_usage',ARRAY['SELECT','INSERT','UPDATE']),
                            ('payload.capability_bodies',ARRAY['SELECT','INSERT'])
                        ) AS p(table_name,operations)
                        CROSS JOIN LATERAL unnest(p.operations) AS u(operation)
                    """)
                    ).scalar_one()
                    if grants is not True:
                        raise ServiceFault("runtime_database_grants_missing")
                    valid = connection.execute(
                        text("""
                        SELECT count(*) FROM control.network_authority a
                        JOIN control.principals p ON p.principal_id=a.administrator_id
                        JOIN control.principals s ON s.principal_id=a.service_id
                        WHERE p.kind='network_admin' AND s.kind='network_service'
                        AND p.enabled AND s.enabled AND p.network_id=:network
                        AND s.network_id=:network
                    """),
                        {"network": UUID(self.settings.network_id)},
                    ).scalar_one()
                    if valid != 1:
                        raise ServiceFault("network_authority_invalid")
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def check_work_ready(self) -> None:
        """Check dynamic disk admission without disabling startup of the control plane."""
        try:
            with self.pools.control.begin() as connection:
                check_disk(connection, dispatch=True)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    @staticmethod
    def _registration(row: Any) -> PrincipalRegistration:
        identity = PrincipalIdentity(
            row["principal_id"],
            row["issuer"],
            row["subject"],
            row["client_id"],
            cast(PrincipalKind, row["kind"]),
            frozenset(row["scopes"]),
            row["enabled"],
        )
        return PrincipalRegistration(identity, row["owner_id"], row["agent_id"], row["network_id"])

    def lookup(self, issuer: str, subject: str, client_id: str) -> PrincipalRegistration:
        """Select a registered identity using untrusted hints; this is not authentication."""
        try:
            with self._identity_pool.connect() as connection:
                row = (
                    connection.execute(
                        text(
                            "SELECT * FROM control.principals WHERE issuer=:issuer AND "
                            "subject=:subject AND client_id=:client"
                        ),
                        {"issuer": issuer, "subject": subject, "client": client_id},
                    )
                    .mappings()
                    .one_or_none()
                )
            if row is None:
                raise ServiceFault("unauthenticated", 401)
            return self._registration(row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def authorize(
        self, connection: Connection, principal_id: UUID, scope: str, target_id: UUID
    ) -> PrincipalRegistration:
        """Recheck current stored authority; foreign and unknown resources look identical."""
        if str(target_id) != self.settings.instance_id:
            raise ServiceFault("not_found", 404)
        row = (
            connection.execute(
                text("SELECT * FROM control.principals WHERE principal_id=:id"),
                {"id": principal_id},
            )
            .mappings()
            .one_or_none()
        )
        if row is None or not row["enabled"]:
            raise ServiceFault("forbidden", 403)
        principal = self._registration(row)
        if scope not in principal.identity.allowed_scopes:
            raise ServiceFault("forbidden", 403)
        if self.settings.kind == "agent":
            if (
                principal.identity.kind not in {"owner_human", "owner_service"}
                or str(principal.owner_id) != self.settings.owner_id
                or principal.agent_id not in {None, target_id}
            ):
                raise ServiceFault("not_found", 404)
        else:
            if principal.identity.kind == "agent":
                if (
                    str(principal.network_id) != self.settings.network_id
                    or principal.agent_id is None
                    or principal.owner_id is None
                    or scope
                    not in {
                        "network:membership:enroll",
                        "network:membership:verify",
                        "network:directory:read",
                        "network:directory:publish",
                    }
                ):
                    raise ServiceFault("forbidden", 403)
                if scope in {"network:directory:read", "network:directory:publish"}:
                    state = connection.execute(
                        text(
                            "SELECT state FROM control.memberships WHERE agent_id=:agent "
                            "AND principal_id=:principal AND network_id=:network"
                        ),
                        {
                            "agent": principal.agent_id,
                            "principal": principal_id,
                            "network": UUID(self.settings.network_id),
                        },
                    ).scalar_one_or_none()
                    if state != "approved":
                        raise ServiceFault("forbidden", 403)
                    from mycelial.services.recovery_membership import require_membership_publication

                    require_membership_publication(self, connection, principal.agent_id)
                return principal
            administrator = connection.execute(
                text("SELECT administrator_id FROM control.network_authority")
            ).scalar_one()
            if (
                principal.identity.kind != "network_admin"
                or principal_id != administrator
                or str(principal.network_id) != self.settings.network_id
            ):
                raise ServiceFault("forbidden", 403)
        return principal

    def require_entry(self, method: str, path: str) -> None:
        """Refuse an operation of a restored agent before it makes a record or a call."""
        from mycelial.services.restore_gate import entry_class, require_restored_class

        if self.settings.kind != "agent":
            return
        restored = entry_class(method, path)
        if restored is None:
            return
        try:
            with self._identity_pool.begin() as connection:
                require_restored_class(connection, restored)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def authorize_read(self, principal_id: UUID, scope: str, target_id: UUID) -> None:
        """Close the relationship transaction before remote identity or response I/O."""
        try:
            with self.pools.control.begin() as connection:
                self.authorize(connection, principal_id, scope, target_id)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def consume(self, use: ProofUse) -> None:
        """Consume proofs atomically with quota, bounded expiry cleanup and no raw JWTs."""
        if use.receiver_id != UUID(self.settings.instance_id) or use.retain_until < max(
            use.seen_at + 120, use.valid_until
        ):
            raise IdentityDenied("invalid_proof_retention")
        try:
            with self._identity_pool.begin() as connection:
                require_schema(connection, runtime=True)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                freed = connection.execute(
                    text("""
                    WITH expired AS (
                        SELECT receiver_id,key_thumbprint,proof_id FROM control.proof_replay
                        WHERE retain_until<clock_timestamp() ORDER BY retain_until LIMIT 1000
                    ), removed AS (
                        DELETE FROM control.proof_replay p USING expired e
                        WHERE (p.receiver_id,p.key_thumbprint,p.proof_id)=
                              (e.receiver_id,e.key_thumbprint,e.proof_id)
                        RETURNING logical_bytes
                    ) SELECT coalesce(sum(logical_bytes),0) FROM removed
                """)
                ).scalar_one()
                metadata = {
                    "receiverId": str(use.receiver_id),
                    "keyThumbprint": use.thumbprint,
                    "proofId": use.proof_id,
                    "seenAt": datetime.fromtimestamp(use.seen_at, UTC).isoformat(),
                    "validUntil": datetime.fromtimestamp(use.valid_until, UTC).isoformat(),
                    "retainUntil": datetime.fromtimestamp(use.retain_until, UTC).isoformat(),
                }
                logical = len(rfc8785.dumps(metadata))
                values = {
                    "receiver": use.receiver_id,
                    "thumbprint": use.thumbprint,
                    "proof": use.proof_id,
                    "seen": datetime.fromtimestamp(use.seen_at, UTC),
                    "valid": datetime.fromtimestamp(use.valid_until, UTC),
                    "retain": datetime.fromtimestamp(use.retain_until, UTC),
                    "bytes": logical,
                }
                inserted = connection.execute(
                    text(
                        "INSERT INTO control.proof_replay VALUES "
                        "(:receiver,:thumbprint,:proof,:seen,:valid,:retain,:bytes) ON "
                        "CONFLICT DO NOTHING RETURNING 1"
                    ),
                    values,
                ).scalar_one_or_none()
                if inserted is None:
                    raise IdentityDenied("proof_replay")
                # Keep the original live cap. Only business quota depends on
                # journal custody, so replay consumption stays available for stops.
                delta = logical - int(freed)
                limit = 128 * 1048576 if self._control or delta <= 0 else CONTROL_LIMIT
                measured = connection.execute(
                    text("""
                        UPDATE control.storage_usage SET control_bytes=control_bytes+:delta,
                            proof_replay_bytes=proof_replay_bytes+:delta
                        WHERE singleton AND control_bytes+:delta BETWEEN 0 AND :control_limit
                            AND proof_replay_bytes+:delta>=0
                            AND payload_bytes BETWEEN 0 AND :payload_limit
                        RETURNING singleton
                    """),
                    {"delta": delta, "control_limit": limit, "payload_limit": PAYLOAD_LIMIT},
                ).scalar_one_or_none()
                if measured is None:
                    raise ServiceFault("rate_limited", 429)
        except SQLAlchemyError, ServiceFault:
            raise IdentityUnavailable("replay_store_unavailable") from None
