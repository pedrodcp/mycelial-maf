"""Run allocation SDK accounting with genuine online membership and producer custody."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from mycelial.identity import ServiceTokenClient
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SETUP = """
import json,os,sys
for name,value in json.load(sys.stdin).items():
    path='/network/'+name
    with open(path,'x',encoding='utf-8') as target:
        target.write(value)
    os.chmod(path,0o600)
    os.chown(path,10001,10001)
os.chmod('/network',0o700)
os.chown('/network',10001,10001)
"""
_ALLOCATE = """
import json,os,ssl,sys
from pathlib import Path
from uuid import UUID
import rfc8785
from joserfc.jwk import RSAKey,ECKey
from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.allocations import AllocationStore
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.goals import GoalStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.planning import PlanningStore,PlanStepSession
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={'recovery_journal_profile':'/producer/profile.json'})
if value.get('captureAccounting'):
    settings=settings.model_copy(update={
        'recovery_accounting_journal_profile':'/producer/profile.json'})
profile=json.loads(Path('/network/profile.json').read_text())
tls=ssl.create_default_context(cafile='/network/ca.crt')
session=ServiceTokenClient(profile['clientId'],profile['tokenEndpoint'],
    RSAKey.import_key(json.loads(Path('/network/assertion.jwk').read_text())),
    ECKey.import_key(json.loads(Path('/network/proof.jwk').read_text())),tls=tls)
network=NetworkClient(profile['networkOrigin'],UUID(settings.network_id),session,tls=tls)
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
goals=GoalStore(store)
authority=LiveAuthority(AuthorityStore(store),network,issuer=profile['issuer'],
                        principal=UUID(profile['principalId']))
allocations=AllocationStore(goals,authority)
if value.get('interruptBeforeTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    real_commit=JournalClient.commit_intent
    terminal_kind=value.get('terminalKind','allocation_issued')
    if terminal_kind not in {'allocation_issued','allocation_observed',
                             'allocation_claim_closed','allocation_claimed'}:
        raise ValueError('invalid_fixture_terminal_kind')
    def interrupted_commit(client,receipt,capsule):
        if capsule.kind==terminal_kind:
            print(json.dumps({'interruptedBeforeTerminal':True,
                              'allocationId':capsule.allocationId}),flush=True)
            os._exit(8)
        return real_commit(client,receipt,capsule)
    JournalClient.commit_intent=interrupted_commit
if value.get('interruptAfterIntent'):
    from mycelial.services.recovery_journal import JournalClient
    intents={'allocation_claimed':'reserve_allocation_claim',
             'allocation_claim_closed':'reserve_allocation_close'}
    method=intents[value['interruptAfterIntent']]
    real_reserve=getattr(JournalClient,method)
    def interrupted_reserve(client,request):
        real_reserve(client,request)
        print(json.dumps({'interruptedAfterIntent':True}),flush=True)
        os._exit(8)
    setattr(JournalClient,method,interrupted_reserve)
def identity(source):
    return AuthenticatedIdentity(UUID(source['principalId']),UUID(source['receiverId']),
                                 source['tokenId'],source['proofId'])
peer=identity(value['peerIdentity'])
owner=identity(value['ownerIdentity'])
try:
    progress_tables={
        'corruptIssuancePublication':'recovery_accounting_outbox',
        'corruptObservationPublication':'recovery_allocation_observations',
        'corruptClosurePublication':'recovery_allocation_closures',
    }
    if value.get('operation') in progress_tables:
        from sqlalchemy import text
        # Use only the actual runtime role's mutable local progress field.
        # The independently pending transaction and its keys stay untouched.
        table=progress_tables[value['operation']]
        with pools.ordinary.begin() as connection:
            changed=connection.execute(text(
                "UPDATE control."+table+" SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE allocation_id=:id AND terminal_receipt IS NULL"),
                {'id':UUID(value['allocationId'])}).rowcount
        print(json.dumps({'corrupted':changed==1}))
        raise SystemExit(0)
    if value.get('operation')=='reclaim_allocations':
        from mycelial.services import recovery_allocation_reclaim as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,reclaim.allocation_relays(store)).reclaim_due()
        print(json.dumps({'reclaimed':True}))
        raise SystemExit(0)
    if value.get('operation')=='activate_limits':
        from uuid import uuid4
        from mycelial.policy import definition_reference
        from mycelial.services.policy import PolicyStore
        policies=PolicyStore(store)
        policies.register(owner,rfc8785.dumps({'commandId':str(uuid4()),
            'kind':'limits','body':value['limits']}))
        policies.change(owner,rfc8785.dumps({'commandId':str(uuid4()),'kind':'limits',
            'definitionRef':definition_reference(value['limits']),
            'expectedRevision':value['expectedRevision'],'command':'activate'}))
        print(json.dumps({'activated':True}))
        raise SystemExit(0)
    if value.get('gated'):
        # Bound genuine fixture SQL gate waits, without mocking membership or custody.
        for pool in (pools.ordinary,pools.control):
            with pool.connect() as connection:
                connection.exec_driver_sql("SET SESSION lock_timeout='15s'")
                connection.exec_driver_sql("SET SESSION statement_timeout='20s'")
                connection.commit()
    if value.get('operation') == 'claim':
        provider=identity(value['providerIdentity'])
        issued=allocations.claim(provider,rfc8785.dumps({
            'allocationId':value['allocationId'],'binding':value['binding']}))
    elif value.get('operation') == 'observe_acceptance':
        provider=identity(value['providerIdentity'])
        issued=allocations.observe_acceptance(provider,UUID(value['allocationId']),
                                             value['observation'])
    elif value.get('operation') == 'outstanding':
        issued={'outstanding':allocations.outstanding(owner,
            UUID(value['binding']['rootGoalRef']['goalId']))}
    elif value.get('operation') == 'cancel_goal':
        issued=goals.change(owner,UUID(value['binding']['rootGoalRef']['goalId']),
                            rfc8785.dumps(value['command']))
    elif value.get('operation') == 'abandon_step':
        PlanningStore(goals).abandon_step(owner,
            PlanStepSession(UUID(value['attemptId']),value['stepId']))
        issued={'abandoned':True}
    else:
        issued=allocations.allocate(peer,rfc8785.dumps({'binding':value['binding']}))
    goal=UUID(value['binding']['rootGoalRef']['goalId'])
    if value.get('operation') in {'outstanding','abandon_step'}:
        # Preserve this public command's own result. A later bookkeeping read
        # must not mask an earlier successful planner mutation with an error.
        print(json.dumps(issued))
    else:
        print(json.dumps({'allocation':issued,'goal':goals.read(owner,goal),
                          'outstanding':allocations.outstanding(owner,goal)}))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    pools.close()
    network.close()
    session.close()
"""


@contextmanager
def source_network_profile(
    journal: RecoveryJournalFixture,
    session: ServiceTokenClient,
    *,
    network_origin: str,
    issuer: str,
    principal: UUID,
    ca_file: Path,
) -> Iterator[str]:
    """Copy only this source's synthetic service credentials, never administrator/provider keys."""
    volume = "mycelial-accounting-network-" + uuid4().hex
    profile = {
        "clientId": session.client_id,
        "tokenEndpoint": session.endpoint,
        "networkOrigin": network_origin,
        "issuer": issuer,
        "principalId": str(principal),
    }
    values = {
        "profile.json": json.dumps(profile),
        "ca.crt": ca_file.read_text(),
        "assertion.jwk": json.dumps(session.assertion_key.as_dict(private=True)),
        "proof.jwk": json.dumps(session.proof_key.as_dict(private=True)),
    }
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
            f"{volume}:/network",
            "--entrypoint",
            "python",
            journal.image,
            "-I",
            "-c",
            _SETUP,
            content=json.dumps(values),
        )
        yield volume
    finally:
        journal._run("volume", "rm", volume, check=False)


def _allocation_arguments(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    *,
    image: str | None = None,
) -> list[str]:
    """Use an identical producer sandbox for normal and interruptible source calls."""
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
    return [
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
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        image or journal.image,
        "-I",
        "-c",
        _ALLOCATE,
    ]


def allocate_as_producer(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    request: dict[str, Any],
    *,
    image: str | None = None,
) -> dict[str, Any]:
    """Use public LiveAuthority with real HTTPS/token calls outside allocation SQL locks."""
    result = journal._run(
        *_allocation_arguments(journal, source_volume, network_volume, image=image),
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in {0, 7, 8}:
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 1048576:
        raise RuntimeError("accounting_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("accounting_fixture_invalid_response")
    return value


@dataclass
class AllocationActor:
    """Own one exact disposable producer container; never stop authority or custody."""

    journal: RecoveryJournalFixture
    name: str
    process: subprocess.Popen[str]

    def result(self, *, timeout: int = 20) -> dict[str, Any]:
        """Observe the public SDK result after a released gate, never infer commit from exit."""
        stdout, stderr = self.process.communicate(timeout=timeout)
        if self.process.returncode not in {0, 7}:
            raise AssertionError(stderr)
        if len(stdout.encode()) > 1048576:
            raise RuntimeError("accounting_fixture_response_limit")
        value = json.loads(stdout)
        if not isinstance(value, dict):
            raise RuntimeError("accounting_fixture_invalid_response")
        return value

    def kill(self) -> None:
        """Kill before unlocking SQL, so this process cannot issue COMMIT afterwards."""
        self.journal._run("rm", "--force", self.name, check=False)
        try:
            self.process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate(timeout=5)


@contextmanager
def allocation_actor(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    request: dict[str, Any],
) -> Iterator[AllocationActor]:
    """Start a genuine interruptible public allocation call with protected source credentials."""
    name = "mycelial-accounting-actor-" + uuid4().hex
    arguments = _allocation_arguments(journal, source_volume, network_volume)
    arguments[1:1] = ["--name", name]
    process = subprocess.Popen(
        [journal.engine, *arguments],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    actor = AllocationActor(journal, name, process)
    try:
        if process.stdin is None:
            raise RuntimeError("accounting_fixture_missing_pipe")
        process.stdin.write(json.dumps(request))
        process.stdin.close()
        process.stdin = None
        yield actor
    finally:
        actor.kill()
