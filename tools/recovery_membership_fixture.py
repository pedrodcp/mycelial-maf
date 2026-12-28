"""Run stored-scope network SDK operations under the actual network producer identity.

The protected SDK compatibility seam uses the fixture's operator-registered
principals and real TLS PostgreSQL. It deliberately starts no IdP and therefore
makes no production OIDC claim. Custody has independent volumes/UIDs; source
processes receive only their actual runtime database/profile credentials.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tools.network_fixture import NetworkFixture
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture
from tools.restore_drill_fixture import RestoreDrillDatabase

_SOURCE = """
import json,os,sys,time
from pathlib import Path
from uuid import UUID
import rfc8785
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import DatabasePools
from mycelial.services.network import NetworkStore
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate_json(Path('/source/settings.json').read_bytes())
settings=settings.model_copy(update={'recovery_journal_profile':
    None if value.get('omitProfile') else '/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
if (value.get('gateCommit') or value.get('interruptAfterTerminal')
        or value.get('interruptBeforeTerminal')):
    from mycelial.services.recovery_journal import JournalClient
    actual_commit=JournalClient.commit_intent
    def controlled_commit(client,receipt,capsule):
        # Commit the first bounds of private values, unless the test selects them.
        if capsule.kind=='first_retention_bound' and value.get('terminalKind')!=capsule.kind:
            return actual_commit(client,receipt,capsule)
        if value.get('interruptBeforeTerminal'):
            print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
            os._exit(8)
        if value.get('gateCommit'):
            Path('/gate/commit-ready').touch(mode=0o600)
            deadline=time.monotonic()+20
            while not Path('/gate/commit-release').exists():
                if time.monotonic()>deadline:
                    raise RuntimeError('membership_fixture_gate_timeout')
                time.sleep(0.01)
        result=actual_commit(client,receipt,capsule)
        if value.get('interruptAfterTerminal'):
            print(json.dumps({'interruptedAfterTerminal':True}),flush=True)
            os._exit(8)
        return result
    JournalClient.commit_intent=controlled_commit
identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),'harness','fresh')
try:
    network=NetworkStore(ControlStore(pools,settings))
    body=rfc8785.dumps(value['body'])
    operation=value['operation']
    if operation=='enroll':
        result=network.enroll(identity,body)
    elif operation=='manage':
        result=network.manage(identity,body)
    elif operation=='publishMembershipOnly':
        from mycelial.services.recovery_membership import MembershipCapture
        result={'published':MembershipCapture(network.store).publish_one_pending()}
    elif operation=='reclaimMembership':
        from mycelial.services import recovery_membership as membership
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        membership.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(network.store,[membership.MembershipRelays(network.store)]).reclaim_due()
        result={'reclaimed':True}
    elif operation=='verifyMembership':
        from mycelial.services.recovery_membership import require_membership_publication
        with pools.ordinary.begin() as connection:
            require_membership_publication(network.store,connection,UUID(value['body']['agentId']))
        result={'verified':True}
    elif operation=='corruptPendingMarker':
        from sqlalchemy import text
        # Corrupt only disposable source-local progress. Independent custody and
        # its signatures remain untouched; no fabricated journal is installed.
        with pools.control.begin() as connection:
            connection.execute(text(
                "UPDATE control.recovery_membership_changes SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE agent_id=CAST(:agent AS uuid) AND terminal_receipt IS NULL"),
                {'agent':value['body']['agentId']})
        result={'corrupted':True}
    elif operation=='replayHistoricalMembership':
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError
        # Attack only the actual source runtime role, never operator credentials
        # or manufactured journal receipts. Exercise the owning SQL guard.
        try:
            with pools.control.begin() as connection:
                connection.execute(text(
                    'UPDATE control.memberships m SET '
                    "state=r.capsule->>'afterState',revision=r.after_revision,"
                    'record=control.membership_relay_record(r.capsule) '
                    'FROM control.recovery_membership_changes r '
                    'WHERE m.agent_id=CAST(:agent AS uuid) AND r.agent_id=m.agent_id '
                    'AND r.after_revision=:revision'),
                    {'agent':value['body']['agentId'],'revision':value['body']['revision']})
            result={'rejected':False}
        except DBAPIError:
            result={'rejected':True}
    elif operation=='status':
        result=network.status(identity,body)
    else:
        raise ValueError('membership_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    pools.close()
"""


class RecoveryNetworkDatabase(NetworkFixture, RestoreDrillDatabase):
    """Preserve normal reviewed network registrations while omitting unused IdP startup."""

    def start_issuer(self) -> None:
        """Keep live authentication unavailable rather than fabricating transport tokens."""


def membership_call(
    journal: RecoveryJournalFixture,
    source_volume: str,
    request: dict[str, Any],
    *,
    gate_directory: Path | None = None,
    image: str | None = None,
) -> dict[str, Any]:
    """Invoke installed NetworkStore with its real source role and protected profile."""
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
    arguments = [
        "run",
        "--rm",
        "--interactive",
        "--pull",
        "never",
        "--network",
        "host",
        "--read-only",
        "--user",
        f"{PRODUCER_UID}:{PRODUCER_UID}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--memory",
        "256m",
        "--cpus",
        "1",
        "--pids-limit",
        "64",
        "--volume",
        f"{source_volume}:/source:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        image or journal.image,
        "-I",
        "-c",
        _SOURCE,
    ]
    if gate_directory is not None:
        arguments[1:1] = ["--volume", f"{gate_directory}:/gate"]
    result = journal._run(*arguments, content=json.dumps(request), check=False)
    interrupted = request.get("interruptAfterTerminal") or request.get("interruptBeforeTerminal")
    allowed = {0, 7, 8} if interrupted else {0, 7}
    if result.returncode not in allowed or len(result.stdout.encode()) > 1048576:
        raise RuntimeError("membership_fixture_source_failed")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("membership_fixture_invalid_response")
    return value
