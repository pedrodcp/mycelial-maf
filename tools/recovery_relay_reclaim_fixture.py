"""Drive the installed relay reclaimer over real custody.

A stand-in family deletes superseded ticket 44 relays and also seals a
publisher, which the real accounting family never does. So these cases prove the
shared mechanism, tombstones included. Its SQL is installed only in disposable
fixture databases, by the migrator, in the way that a family's own migration
does it. ``reclaim_accounting`` runs the real accounting family instead.
"""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import Connection, text

from tools.recovery_capture_fixture import run_captured_source_sdk
from tools.recovery_journal_fixture import RecoveryJournalFixture

_STAND_IN = """
CREATE FUNCTION control.fixture_accounting_relay() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
BEGIN
    IF NOT control.is_relay_reclaim() THEN RAISE EXCEPTION 'immutable_accounting_relay'; END IF;
    RETURN OLD;
END $$;
DROP TRIGGER guard_accounting_reclaim ON control.recovery_accounting_changes;
CREATE TRIGGER fixture_accounting_relay BEFORE DELETE
    ON control.recovery_accounting_changes FOR EACH ROW
    EXECUTE FUNCTION control.fixture_accounting_relay();
CREATE OR REPLACE FUNCTION control.reclaim_relay_rows(kind control.relay_kind, keys uuid[])
RETURNS TABLE(relay_key uuid, subject uuid, row_key uuid, relay_ordinal bigint,
    terminal_receipt jsonb, fixed_bytes integer, sealed boolean, facts jsonb)
LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
#variable_conflict use_column
BEGIN
    IF kind<>'accounting_change' THEN RAISE EXCEPTION 'relay_kind_not_reclaimable'; END IF;
    -- An open head is refused. A publisher's head counts as a closed subject here.
    IF EXISTS(SELECT FROM control.recovery_accounting_changes c WHERE c.change_id=ANY(keys)
        AND c.family<>'publication_usage' AND NOT EXISTS(
            SELECT FROM control.recovery_accounting_changes n
            WHERE n.family=c.family AND n.subject=c.subject AND n.ordinal>c.ordinal))
    THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
    RETURN QUERY WITH heads AS (
        SELECT c.family,c.subject,max(c.ordinal) AS head
        FROM control.recovery_accounting_changes c GROUP BY 1,2
    ) DELETE FROM control.recovery_accounting_changes d USING heads h
        WHERE d.change_id=ANY(keys) AND h.family=d.family AND h.subject=d.subject
        RETURNING d.change_id,d.subject,d.subject,d.ordinal,d.terminal_receipt,32768,
            d.ordinal=h.head,jsonb_build_object('fixture',true);
END $$;
"""

_SOURCE = """
import json, os, sys
from pathlib import Path
from uuid import UUID, uuid4
from sqlalchemy import text
from mycelial.services import recovery_accounting_changes as accounting
from mycelial.services import recovery_capture as fencing
from mycelial.services import recovery_child_change_types as changes
from mycelial.services import recovery_child_changes as child
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.database import DatabasePools
from mycelial.services.delegation_tracker import DelegationTracker
from mycelial.services.delivery import DeliveryStore
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.recovery_quota_accounting import bind_quota_owner, quota_change_id
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate, RelayPage, RelayReclaimer, retained_head)
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore, charge_relay

request = json.load(sys.stdin)
settings = ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings = settings.model_copy(
    update={'recovery_accounting_journal_profile': '/producer/profile.json',
        'recovery_journal_profile': '/producer/profile.json'})
pools = DatabasePools(settings.database, settings.kind)
store = ControlStore(pools, settings)
instance = UUID(settings.instance_id)
if 'maxRelays' in request:
    accounting.MAX_RELAYS = request['maxRelays']

class StandIn:
    kind = 'accounting_change'
    def page(self, connection, after, limit):
        rows = connection.execute(text('''
            SELECT c.*,NOT EXISTS(SELECT FROM control.recovery_accounting_changes n
                WHERE n.family=c.family AND n.subject=c.subject AND n.ordinal>c.ordinal) AS head
            FROM control.recovery_accounting_changes c
            WHERE c.ordinal>:after AND c.terminal_receipt IS NOT NULL ORDER BY c.ordinal
        '''), {'after': after}).mappings().all()
        profile = store.accounting._profile(connection)
        chosen = []
        for row in rows:
            seals = row['head'] and str(row['subject']) == request.get('seal')
            if row['head'] and not seals or len(chosen) == limit:
                continue
            relay = store.accounting._validate_relay(row, profile)
            chosen.append(RelayCandidate(row['change_id'], row['ordinal'],
                relay.intent.transactionId, relay.terminal, 32768, seals))
        more = len(chosen) == limit
        return RelayPage(profile.path, tuple(chosen), chosen[-1].ordinal if more else None)

def grow(count, publisher=None):
    # One owner or peer change per transaction, each with one ledger row.
    keys = []
    for _ in range(count):
        operation = uuid4()
        keys.append(quota_change_id(operation, instance, 'storage', instance))
        with pools.ordinary.begin() as connection:
            connection.execute(text('SELECT 1 FROM control.storage_usage FOR UPDATE'))
            bind_quota_owner(connection, operation)
            charge_relay(connection, 'accounting_change', keys[-1], 32768,
                publisher=UUID(publisher) if publisher else None)
    return keys

def child_state(family, subject, revision, decision=None):
    clock = '2026-01-01T00:00:00Z'
    if decision:
        closed = revision > 1
        return changes.ProviderDecisionState(requesterId=str(instance), requestId=decision,
            messageSha256='a' * 64, decision='declined' if closed else 'pending',
            declineCode='busy' if closed else None, revision=revision,
            decidedAt=clock if closed else None)
    if family == 'work_tasks':
        return changes.TaskCancellationState(taskId=subject, requesterId=str(instance),
            requestId=str(instance), revision=revision, lifecycle='open',
            cancellationState='requested', reason='owner_cancelled',
            cancellationUpdatedAt=clock, childrenStopState='unconfirmed', updatedAt=clock)
    return changes.DelegationState(parentTaskId=str(instance), actionId=subject,
        requestId=str(instance), providerId=str(instance), claimed=True, stopKind='none',
        providerRevision=revision, providerSha256=f'{revision:064x}')

def grow_child(family, subject, count, decision=None):
    # Synthetic but valid changes of one row, each captured and published for real.
    operation = {'work_tasks': 'task_cancel_requested', 'work_attempts': 'child_observed'}[family]
    if decision:
        operation = 'provider_decision_closed'
        subject = str(changes.provider_decision_subject(str(instance), decision))
    keys = []
    for revision in range(1, count + 1):
        keys.append(uuid4())
        with pools.ordinary.begin() as connection:
            connection.execute(text('SELECT 1 FROM control.storage_usage FOR UPDATE'))
            bind_quota_owner(connection, keys[-1])
            prepared = store.child.prepare(connection, operation, UUID(subject), keys[-1],
                child_state(family, subject, revision, decision))
            store.child.save(connection, prepared,
                child_state(family, subject, revision + 1, decision))
        store.child.publish(keys[-1])
    return {'keys': [str(key) for key in keys], 'subject': subject}

def grow_fencing(count):
    # Each new holder takes over an expired lease, so each one adds a generation.
    for _ in range(count):
        with pools.ordinary.begin() as connection:
            connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
        holder = DeliveryCoordinator(DeliveryStore(store), compatibility_only=True)
        if not holder.acquire():
            raise RuntimeError('fixture_lease_not_acquired')
        holder.renew()
        with pools.ordinary.begin() as connection:
            generation = holder.fence(connection)
    return generation

def interrupted(*_, **__):
    print(json.dumps({'interrupted': True}), flush=True)
    os._exit(8)

try:
    if request['operation'] == 'grow':
        grow(request['count'], request.get('publisher'))
        result = {'grown': request['count']}
    elif request['operation'] == 'publish':
        store.accounting.publish_due()
        result = {'published': True}
    elif request['operation'] == 'tombstone':
        subject = UUID(request['subject'])
        with pools.ordinary.begin() as connection:
            profile = store.accounting._profile(connection)
            value = profile.value
            head = retained_head(connection, 'accounting_change', subject, value,
                lambda key: 'x' * 64 if request.get('wrongChange')
                else accounting.accounting_change_transaction_id(value.authorityRef,
                    value.streamId, value.epoch, value.serviceId, value.keyId, str(key)))
        result = {'found': head is not None, 'facts': head.facts if head else None}
    elif request['operation'] == 'reclaim_accounting':
        RelayReclaimer(store, [accounting.AccountingRelays(store.accounting)]).reclaim_due()
        result = {'reclaimed': True}
    elif request['operation'] == 'grow_child':
        result = grow_child(request['family'], request.get('subject'), request['count'],
            request.get('decision'))
    elif request['operation'] == 'reclaim_child':
        RelayReclaimer(store, [child.ChildRelays(store.child)]).reclaim_due()
        result = {'reclaimed': True}
    elif request['operation'] == 'read_child':
        subject = UUID(request['subject'])
        with pools.ordinary.begin() as connection:
            store.child.require_child_history(connection, [(request['family'], subject)])
            state = store.child.latest_state(connection, request['family'], subject)
            proven = store.child.prove_delegations(
                store.child.delegation_rows(connection, [subject]))
            prior = DelegationTracker._prior_revision(None, connection, subject)
        proof = proven[subject].after if subject in proven else None
        result = {'state': state.model_dump(mode='json') if state else None,
            'delegation': getattr(proof, 'providerRevision', None),
            'marked': [proof.parentTaskId, proof.childState]
                if isinstance(proof, child.MarkedDelegation) else None,
            'prior': prior[0]}
    elif request['operation'] == 'grow_fencing':
        result = {'generation': grow_fencing(request['count'])}
    elif request['operation'] == 'reclaim_fencing':
        RelayReclaimer(store, [fencing.FencingRelays(store)]).reclaim_due()
        result = {'reclaimed': True}
    elif request['operation'] == 'late_publisher':
        # Custody confirms a change, but its own publisher stops before SQL. Another
        # publisher stores the terminal, and a reclaim then deletes the relay.
        accounting.MIN_RECLAIM_RELAYS = 2
        commit, seen = JournalClient.commit_intent, []
        def slow(client, intent, capsule):
            receipt = commit(client, intent, capsule)
            if not seen:
                seen.append(UUID(capsule.plan.changeId))
                store.accounting.publish(seen[0])
                grow(3)
                RelayReclaimer(store, [accounting.AccountingRelays(store.accounting)]).reclaim_due()
                with pools.ordinary.begin() as connection:
                    seen.append(store.accounting.absent(connection, seen[0]))
            return receipt
        JournalClient.commit_intent = slow
        grown = grow(1)
        result = {'deleted': seen[1], 'same': grown[0] == seen[0]}
    elif request['operation'] == 'require':
        with pools.ordinary.begin() as connection:
            store.accounting.require_change(connection, UUID(request['key']), required=True)
        result = {'proven': True}
    else:
        fault = request.get('fault')
        if fault == 'after_reservation':
            save = accounting.AccountingCapture.save
            accounting.AccountingCapture.save = interrupted
        elif fault == 'after_commit':
            JournalClient.commit_intent = interrupted
        RelayReclaimer(store, [StandIn()]).reclaim_due()
        result = {'reclaimed': True}
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error': error.code}))
finally:
    pools.close()
"""


def install_stand_in(connection: Connection) -> None:
    """Enable the stand-in family with the migrator, as a family migration would."""
    role = connection.dialect.identifier_preparer.quote(
        connection.execute(
            text("SELECT database_role::text FROM control.recovery_relay_reclaim_role")
        ).scalar_one()
    )
    connection.exec_driver_sql(f"GRANT CREATE ON SCHEMA control TO {role}")
    connection.exec_driver_sql(_STAND_IN)
    connection.exec_driver_sql(f"REVOKE CREATE ON SCHEMA control FROM {role}")
    connection.exec_driver_sql(
        f"GRANT SELECT,DELETE ON control.recovery_accounting_changes TO {role}"
    )


def relay_call(
    journal: RecoveryJournalFixture, volume: str, operation: str, **values: Any
) -> dict[str, Any]:
    """Run one installed source process as the registered producer identity."""
    return run_captured_source_sdk(
        journal,
        volume,
        _SOURCE,
        content=json.dumps({"operation": operation, **values}),
        timeout=60,
    )
