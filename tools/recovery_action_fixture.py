"""Exercise the protected broker using separate source and custody identities.

Only synthetic installed-context authority is provided by this compatibility
harness. Network membership, protected content, SQL, journal RPCs and destination
HTTPS are real; the source cannot read custodian storage or its signing keys.
"""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SETUP = """
import json,os,sys
for name,value in json.load(sys.stdin).items():
    path='/effect/'+name
    with open(path,'x',encoding='utf-8') as target:
        target.write(value)
    os.chmod(path,0o600)
    os.chown(path,10001,10001)
os.chmod('/effect',0o700)
os.chown('/effect',10001,10001)
"""

_BROKER = """
import hashlib,json,os,ssl,sys,time
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid4
from joserfc.jwk import RSAKey,ECKey
from sqlalchemy import text
from mycelial.broker import OperationManifest,OperationRegistry
from mycelial.broker_http import BrokerHttp
from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.broker import BrokerContext,ProtectedBroker
from mycelial.services.database import DatabasePools
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import OriginStore
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={'recovery_journal_profile':
    None if value.get('omitProfile') else '/producer/profile.json'})
if value.get('captureActionChanges'):
    settings=settings.model_copy(update={'recovery_action_journal_profile':
        '/producer/profile.json'})
if value.get('captureAccounting'):
    settings=settings.model_copy(update={'recovery_accounting_journal_profile':
        '/producer/profile.json'})
profile=json.loads(Path('/network/profile.json').read_text())
tls=ssl.create_default_context(cafile='/network/ca.crt')
session=ServiceTokenClient(profile['clientId'],profile['tokenEndpoint'],
    RSAKey.import_key(json.loads(Path('/network/assertion.jwk').read_text())),
    ECKey.import_key(json.loads(Path('/network/proof.jwk').read_text())),tls=tls)
gate=value.get('gate')
if gate not in {None,'old','new'}:
    raise ValueError('invalid_fixture_gate')
def wait_flag(name,seconds=10):
    deadline=time.monotonic()+seconds
    while not Path('/gate/'+name).exists():
        if time.monotonic()>=deadline:
            raise RuntimeError('action_fixture_gate_timeout')
        time.sleep(.01)
class GateNetworkClient(NetworkClient):
    def status(self,*arguments,**keywords):
        result=super().status(*arguments,**keywords)
        if (gate and value.get('gateMembership',True)
                and not getattr(self,'observed_fixture_gate',False)):
            self.observed_fixture_gate=True
            Path('/gate/'+gate+'-membership').touch(mode=0o600)
            wait_flag(gate+'-network-release')
        return result
network=GateNetworkClient(profile['networkOrigin'],UUID(settings.network_id),session,tls=tls)
pools=DatabasePools(settings.database,settings.kind)
if value.get('sqlGate'):
    # Bound a real PostgreSQL fault gate without changing source behavior.
    with pools.ordinary.connect() as connection:
        connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
        connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
        connection.commit()
store=ControlStore(pools,settings)
authority=LiveAuthority(AuthorityStore(store),network,issuer=profile['issuer'],
                        principal=UUID(profile['principalId']))
manifest=OperationManifest.model_validate_json(Path('/effect/manifest.json').read_bytes())
http=BrokerHttp(tls=ssl.create_default_context(cafile='/effect/ca.pem'))
if value.get('gateObservationPreparation'):
    # Trace the real enrollment SELECT after HTTPS, then pause only after its
    # actual PostgreSQL COMMIT. Earlier response-retention commits do not count.
    # No source SQL lock, permission, query result or response is fabricated.
    import psycopg
    real_send=http.send
    real_database_commit=psycopg.Connection.commit
    real_database_execute=psycopg.Cursor.execute
    observed_http=False
    observed_preparation=False
    observed_commit=False
    def observed_send(*arguments,**keywords):
        global observed_http
        result=real_send(*arguments,**keywords)
        observed_http=True
        return result
    def observed_database_execute(cursor,query,*arguments,**keywords):
        global observed_preparation
        result=real_database_execute(cursor,query,*arguments,**keywords)
        if observed_http and query==(
                'SELECT 1 FROM control.recovery_action_enrollment WHERE singleton'):
            observed_preparation=True
        return result
    def observed_database_commit(connection):
        global observed_commit
        result=real_database_commit(connection)
        if observed_preparation and not observed_commit:
            observed_commit=True
            if gate is None:
                raise ValueError('missing_observation_prepare_gate')
            Path('/gate/'+gate+'-observed').touch(mode=0o600)
            wait_flag(gate+'-observed-release',15)
        return result
    http.send=observed_send
    psycopg.Connection.commit=observed_database_commit
    psycopg.Cursor.execute=observed_database_execute
def context(connection,opaque):
    if type(opaque) is not str:
        raise ServiceFault('unauthenticated',401)
    row=connection.execute(text('SELECT record FROM payload.compatibility_broker_jobs '
        'WHERE session_sha256=:sha'),{'sha':hashlib.sha256(opaque.encode()).hexdigest()}
        ).scalar_one_or_none()
    if row is None:
        raise ServiceFault('unauthenticated',401)
    return BrokerContext(job=row['job'],
        identity=AuthenticatedIdentity(UUID(int=301),UUID(settings.instance_id),'harness','fresh'),
        peer_agent=UUID(value['peerAgentId']),allowed_adapters=tuple(row['allowedAdapters']),
        trusted_facts={'/data/classification':'internal'},
        authority_started_at=datetime.fromisoformat(row['startedAt']),
        allowed_content_refs=tuple(row.get('allowedContentRefs',[])))
if value.get('gateIntent'):
    real_reserve=JournalClient.reserve_intent
    def controlled_reserve(client,request):
        result=real_reserve(client,request)
        if gate is None:
            raise ValueError('missing_intent_gate')
        Path('/gate/'+gate+'-intent').touch(mode=0o600)
        wait_flag(gate+'-intent-release',20)
        return result
    JournalClient.reserve_intent=controlled_reserve
if (value.get('gateCommit') or value.get('interruptAfterTerminal')
        or value.get('interruptBeforeTerminal') or value.get('interruptActionChange')):
    # Inject loss/delay only at the approved public custody SDK boundary. The
    # original real signed RPC runs unless the source exits first; no receipt
    # or transaction outcome is fabricated.
    real_commit=JournalClient.commit_intent
    terminal_kind=value.get('terminalKind')
    if terminal_kind not in {None,'action_claimed','approved_action_claimed','action_observed',
                             'first_retention_bound'}:
        raise ValueError('invalid_fixture_terminal_kind')
    def controlled_commit(client,receipt,capsule):
        change_plan=getattr(capsule,'plan',None)
        if (value.get('interruptActionChange')
                and getattr(change_plan,'operation',None)==value['interruptActionChange']):
            print(json.dumps({'interruptedActionChange':change_plan.operation,
                              'actionId':change_plan.subjectId}),flush=True)
            os._exit(8)
        selected=terminal_kind is None or capsule.kind==terminal_kind
        if value.get('captureKind') and capsule.kind=='first_retention_bound':
            selected=selected and capsule.boundPlan.recordRef.recordKind==value['captureKind']
        if value.get('gateCommit') and selected:
            if gate is None:
                raise ValueError('missing_commit_gate')
            Path('/gate/'+gate+'-commit').touch(mode=0o600)
            wait_flag(gate+'-commit-release')
        if value.get('interruptBeforeTerminal') and selected:
            action=(capsule.boundPlan.recordRef.recordId if capsule.kind=='first_retention_bound'
                    else capsule.actionId)
            print(json.dumps({'interruptedBeforeTerminal':True,'actionId':action}),flush=True)
            os._exit(8)
        result=real_commit(client,receipt,capsule)
        if value.get('interruptAfterTerminal') and selected:
            print(json.dumps({'interruptedAfterTerminal':True,
                              'actionId':capsule.actionId}),flush=True)
            os._exit(8)
        return result
    JournalClient.commit_intent=controlled_commit
try:
    if value.get('operation') in {'corruptClaimPublication','corruptOutcomePublication'}:
        # Corrupt source-local progress under the actual runtime role. The
        # independent pending action intent and custody keys remain untouched.
        table=('recovery_action_claims' if value['operation']=='corruptClaimPublication'
               else 'recovery_action_observations')
        with pools.ordinary.begin() as connection:
            connection.execute(text(
                "UPDATE control."+table+" SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE action_id=CAST(:id AS uuid) AND terminal_receipt IS NULL"),
                {'id':value['actionId']})
        print(json.dumps({'corrupted':True}))
        raise SystemExit(0)
    def retain_result(encoded,sources,until):
        identifier=record_id('broker_result',settings.instance_id,
                             [sources,hashlib.sha256(encoded).hexdigest()])
        owner=AuthenticatedIdentity(UUID(int=301),UUID(settings.instance_id),'harness','fresh')
        retained=OriginStore(store).register_derived(owner,identifier,encoded,
            sources=tuple(UUID(ref['artifactId']) for ref in sources),classification='internal',
            delete_by=until,allow_minimal_control=True,content_class='result')
        return {'ownerAgentId':settings.instance_id,'artifactId':str(retained.artifact_id),
                'sha256':retained.origin_ref['sha256']}
    broker=ProtectedBroker(store,OperationRegistry((manifest,)),http,authority=authority,
        context_authority=context,secret_resolver=lambda handle:
            'synthetic-secret' if handle=='ledger' and not value.get('omitActionCredential')
            else None,compatibility_only=True,
        retain_result=retain_result if value.get('retainResult') else None)
    if gate:
        Path('/gate/'+gate+'-ready').touch(mode=0o600)
        wait_flag(gate+'-start',60)
    if value.get('operation')=='configurePolicy':
        from mycelial.policy import definition_reference
        identity=AuthenticatedIdentity(UUID(int=301),UUID(settings.instance_id),'harness','fresh')
        with pools.control.begin() as connection:
            activation,body=broker.policy.current(connection,'policy')
        body['name']='broker-'+uuid4().hex
        body['rules'][0]['effect']=value['policyEffect']
        broker.policy.register(identity,json.dumps({
            'commandId':str(uuid4()),'kind':'policy','body':body}).encode())
        broker.policy.change(identity,json.dumps({
            'commandId':str(uuid4()),'expectedRevision':activation['revision'],'kind':'policy',
            'definitionRef':definition_reference(body),'command':'activate'}).encode())
        print(json.dumps({'configured':True}))
        raise SystemExit(0)
    if value.get('operation')=='grantApproval':
        identity=AuthenticatedIdentity(UUID(value['ownerPrincipalId']),UUID(settings.instance_id),
            'harness','fresh')
        approval=UUID(value['approvalId'])
        result=broker.approvals.change(identity,approval,json.dumps({
            'commandId':str(uuid4()),'approvalId':str(approval),
            'expectedRevision':value['expectedRevision'],'command':'grant'}).encode())
        print(json.dumps({'state':result['state']}))
        raise SystemExit(0)
    if value.get('operation')=='reclaimActions':
        from mycelial.services import recovery_action as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,(reclaim.BrokerObservationRelays(store),
            reclaim.BrokerClaimRelays(store))).reclaim_due()
        print(json.dumps({'reclaimed':True}))
        raise SystemExit(0)
    if value.get('operation') in {'reconcileEffect','actionLedger'}:
        from types import SimpleNamespace
        from mycelial.services.recovery import ExecutionRecovery
        def fence(connection,expected):
            # This installed recovery adapter has its own source fence. The old
            # worker token is intentionally unavailable after an interrupted send.
            broker._lock(connection)
            generation=connection.execute(text(
                'SELECT generation FROM control.coordinator WHERE singleton')).scalar_one()
            if expected is not None and generation!=expected:
                raise ServiceFault('coordinator_fenced')
            return generation
        work=SimpleNamespace(policy=broker.policy,fence=fence)
        workers=SimpleNamespace(store=store,work=work,broker=broker)
        recovery=ExecutionRecovery(workers,compatibility_only=True)
        if value['operation']=='reconcileEffect':
            recovery.reconcile_action(UUID(value['actionId']),value['adapterRef'],
                value['parametersSha256'],value['receipt'])
            print(json.dumps({'reconciled':True}))
        else:
            with pools.ordinary.begin() as connection:
                fence(connection,None)
                _,refs=recovery.ledger(connection,UUID(value['taskId']))
            print(json.dumps({'receiptRefs':refs}))
        raise SystemExit(0)
    if value.get('operation')=='inspect':
        result=broker.inspect(value['session'],UUID(value['actionId']))
    elif value.get('operation')=='resume':
        result=broker.resume_approval(value['session'],UUID(value['actionId']))
    else:
        result=broker.execute(value['session'],value['actionKey'],value['adapterRef'],
            '/effects/add',{'amount':1},parameters_ref=value['parametersRef'])
    response={'actionId':result.intent['actionId'],'state':result.intent['state'],
              'receipt':result.receipt}
    if value.get('operation')=='inspect':
        response['dispatchedAt']=result.intent.get('dispatchedAt')
        response['contentAvailable']=result.content_available
        if 'approvalRef' in result.intent:
            response['approvalRef']=result.intent['approvalRef']
    if value.get('retainResult'):
        response['resultAvailable']=result.result_available
    print(json.dumps(response))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    http.close()
    pools.close()
    network.close()
    session.close()
"""


def inspect_as_producer(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    transport: str,
    request: dict[str, Any],
    action: UUID,
) -> dict[str, Any]:
    """Read one action with the source profile, which its retained record requires."""
    return action_as_producer(
        journal,
        source_volume,
        network_volume,
        transport,
        {**request, "operation": "inspect", "actionId": str(action)},
    )


def remove_expired_content(store: ControlStore) -> None:
    """Remove due content from a process that has no custody profile.

    The local removal is done first. The poll then reports that the removal still
    waits for its publication, which only the source itself can do.
    """
    try:
        RetentionStore(store).poll()
    except ServiceFault as error:
        if error.code != "journal_capture_pending":
            raise


def action_records(records: list[dict[str, Any]], action: str) -> list[dict[str, Any]]:
    """Select the claim and observation records of one action.

    The source also captures retention, accounting and delivery records. Their
    number does not matter to a case that counts the records of one action.
    """
    selected = {
        entry["record"]["transactionId"]
        for entry in records
        if entry["record"]["phase"] == "intent"
        and entry["record"]["scopes"] == ["action"]
        and entry["record"]["entities"] == [{"family": "broker_actions", "id": action}]
    }
    return [entry for entry in records if entry["record"]["transactionId"] in selected]


@contextmanager
def source_action_transport(
    journal: RecoveryJournalFixture, manifest: dict[str, Any], ca_pem: str
) -> Iterator[str]:
    """Mount the installed synthetic adapter and its public destination CA separately."""
    volume = "mycelial-action-transport-" + uuid4().hex
    journal._run("volume", "create", volume)
    try:
        journal._run(
            "run",
            "--rm",
            "--interactive",
            "--pull",
            "never",
            "--network",
            "none",
            "--read-only",
            "--user",
            "0:0",
            "--cap-drop",
            "ALL",
            "--cap-add",
            "CHOWN",
            "--cap-add",
            "FOWNER",
            "--security-opt",
            "no-new-privileges",
            "--volume",
            f"{volume}:/effect",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            content=json.dumps({"manifest.json": json.dumps(manifest), "ca.pem": ca_pem}),
        )
        yield volume
    finally:
        journal._run("volume", "rm", volume, check=False)


def _action_arguments(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    transport_volume: str,
    *,
    gate_directory: Path | None = None,
) -> list[str]:
    """Keep ordinary and concurrent producer sandbox configuration identical."""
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
        f"{network_volume}:/network:ro",
        "--volume",
        f"{transport_volume}:/effect:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _BROKER,
    ]
    if gate_directory is not None:
        arguments[1:1] = ["--volume", f"{gate_directory}:/gate"]
    return arguments


def action_as_producer(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    transport_volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Execute the public broker using real source credentials and bounded resources."""
    result = journal._run(
        *_action_arguments(journal, source_volume, network_volume, transport_volume),
        content=json.dumps(request),
        check=False,
    )
    allowed = (
        {0, 7, 8}
        if (
            request.get("interruptAfterTerminal")
            or request.get("interruptBeforeTerminal")
            or request.get("interruptActionChange")
        )
        else {0, 7}
    )
    if result.returncode not in allowed or len(result.stdout.encode()) > 65536:
        raise RuntimeError("recovery_action_fixture_failed")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("recovery_action_fixture_invalid_response")
    return value


@dataclass
class ActionActor:
    """Own one source process without granting access to custody or other containers."""

    journal: RecoveryJournalFixture
    name: str
    process: subprocess.Popen[str]

    def result(self) -> dict[str, Any]:
        """Return the public SDK result, preserving a failure as a failure."""
        stdout, _ = self.process.communicate(timeout=20)
        if self.process.returncode not in {0, 7} or len(stdout.encode()) > 65536:
            raise RuntimeError("action_actor_failed")
        value = json.loads(stdout)
        if not isinstance(value, dict):
            raise RuntimeError("action_actor_invalid_response")
        return value

    def kill(self) -> None:
        """Stop only this disposable source and observe its exit."""
        self.journal._run("rm", "--force", self.name, check=False)
        try:
            self.process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate(timeout=5)


@contextmanager
def action_actor(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    transport_volume: str,
    request: dict[str, Any],
    *,
    gate_directory: Path,
) -> Iterator[ActionActor]:
    """Run an interruptible public broker call with bounded real external I/O gates."""
    name = "mycelial-action-actor-" + uuid4().hex
    arguments = _action_arguments(
        journal, source_volume, network_volume, transport_volume, gate_directory=gate_directory
    )
    arguments[1:1] = ["--name", name]
    process = subprocess.Popen(
        [journal.engine, *arguments],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    actor = ActionActor(journal, name, process)
    try:
        if process.stdin is None:
            raise RuntimeError("action_actor_missing_pipe")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()


@contextmanager
def action_gate(journal: RecoveryJournalFixture, path: Path) -> Iterator[Path]:
    """Share only disposable event filenames between host and producer processes.

    The fixture user owns the directory. Its producer group can create signals;
    no credentials or permission assertions reside in it. The host observes file
    existence, not source content. Actual membership responses are never replaced.
    """
    path.mkdir(mode=0o700)
    journal._run(
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--read-only",
        "--user",
        "0:0",
        "--cap-drop",
        "ALL",
        "--cap-add",
        "CHOWN",
        "--cap-add",
        "FOWNER",
        "--security-opt",
        "no-new-privileges",
        "--volume",
        f"{path}:/gate",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        "import os; os.chown('/gate',-1,10001); os.chmod('/gate',0o770)",
    )
    try:
        yield path
    finally:
        for flag in path.iterdir():
            flag.unlink()
        path.rmdir()


def wait_action_gate(path: Path, name: str, *actors: ActionActor) -> None:
    """Require an actual producer event before advancing the race's next stage."""
    if name not in {
        "old-ready",
        "new-ready",
        "old-membership",
        "new-membership",
        "old-commit",
        "new-commit",
        "old-observed",
        "old-intent",
        "new-intent",
    }:
        raise ValueError("invalid_action_gate_name")
    deadline = time.monotonic() + 20
    while not (path / name).exists():
        if any(actor.process.poll() is not None for actor in actors):
            raise RuntimeError("action_actor_exited_before_gate")
        if time.monotonic() >= deadline:
            raise RuntimeError("action_gate_not_reached")
        time.sleep(0.01)
