"""Query a real configured provider from the independently registered source UID.

The source mounts only its own database, network-membership and outgoing peer
credentials in separate protected volumes. Provider/admin secrets and custodian
private storage are never mounted; received requests cannot choose an endpoint.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.settings import ServiceSettings
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SETUP = """
import json,os,sys
for name,value in json.load(sys.stdin).items():
    path='/peer/'+name
    with open(path,'x',encoding='utf-8') as target:
        target.write(value)
    os.chmod(path,0o600)
    os.chown(path,10001,10001)
os.chmod('/peer',0o700)
os.chown('/peer',10001,10001)
"""

_SOURCE = """
import json,os,ssl,sys
from pathlib import Path
from uuid import UUID
from joserfc.jwk import RSAKey,ECKey
from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.allocations import AllocationStore
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.goals import GoalStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.work_client import WorkClient
value=json.loads(sys.stdin.read(1048577))
if value.get('interruptAfterTerminal'):
    commit=JournalClient.commit_intent
    def interrupted_commit(client,receipt,capsule):
        result=commit(client,receipt,capsule)
        if capsule.kind==value.get('interruptTerminalKind','allocation_observed'):
            print(json.dumps({'interruptedAfterTerminal':True,
                              'allocationId':capsule.allocationId}),flush=True)
            os._exit(8)
        return result
    JournalClient.commit_intent=interrupted_commit
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={
    'recovery_journal_profile':'/producer/profile.json',
    'peer_agent_profile':'/peer/profile.json','peer_ca_file':'/peer/ca.crt'})
network_profile=json.loads(Path('/network/profile.json').read_text())
network_tls=ssl.create_default_context(cafile='/network/ca.crt')
network_session=ServiceTokenClient(network_profile['clientId'],network_profile['tokenEndpoint'],
    RSAKey.import_key(json.loads(Path('/network/assertion.jwk').read_text())),
    ECKey.import_key(json.loads(Path('/network/proof.jwk').read_text())),tls=network_tls)
network=NetworkClient(network_profile['networkOrigin'],UUID(settings.network_id),
                      network_session,tls=network_tls)
pools=DatabasePools(settings.database,settings.kind)
peers=None
remote={}
try:
    store=ControlStore(pools,settings)
    goals=GoalStore(store)
    authority=LiveAuthority(AuthorityStore(store),network,issuer=network_profile['issuer'],
                            principal=UUID(network_profile['principalId']))
    peers=PeerAuthorityClients(store)
    peer_tls=ssl.create_default_context(cafile=settings.peer_ca_file)
    # Match production WorkStore.remote. Only protected operator configuration
    # supplies these finite origins and peer identities.
    remote={UUID(agent):WorkClient(origin,UUID(agent),UUID(settings.instance_id),
                peers.session,tls=peer_tls,on_token=peers.check_token)
            for agent,origin in settings.peer_authorities.items()}
    allocations=AllocationStore(goals,authority,parents=remote)
    def identity(source):
        return AuthenticatedIdentity(UUID(source['principalId']),UUID(source['receiverId']),
                                     source['tokenId'],source['proofId'])
    if value['operation']=='reconcile':
        record=allocations.reconcile(identity(value['peerIdentity']),UUID(value['allocationId']))
        # Preserve this SDK call's own acknowledgement. Later bookkeeping must
        # not hide an unsafe earlier success by failing independently.
        result={'allocation':record}
    elif value['operation']=='query':
        # The restored root asks its provider directly and records no observation.
        from mycelial.services.restore_reconciliation import _Allocation,_judge_allocation
        binding=value['binding']
        provider,requester=(UUID(binding[key]) for key in ('recipientAgentId','requesterAgentId'))
        result={'query':_judge_allocation(remote[provider],_Allocation(
            UUID(value['allocationId']),provider,requester,binding,None))}
    elif value['operation']=='inspect':
        owner=identity(value['ownerIdentity'])
        goal=UUID(value['goalId'])
        result={'goal':goals.read(owner,goal),'outstanding':allocations.outstanding(owner,goal)}
    elif value['operation']=='reclaim_allocations':
        from mycelial.services import recovery_allocation_reclaim as reclaim
        from mycelial.services.recovery_relay_reclaim import RelayReclaimer
        reclaim.MIN_RECLAIM_RELAYS=1
        RelayReclaimer(store,reclaim.allocation_relays(store)).reclaim_due()
        result={'reclaimed':True}
    elif value['operation']=='corrupt_task_publication':
        from sqlalchemy import text
        # Exercise only the real runtime role's local progress privilege.
        # No custody segment or signing key is mounted in this source.
        with pools.ordinary.begin() as connection:
            changed=connection.execute(text(
                "UPDATE control.recovery_allocation_tasks SET terminal_receipt="
                "intent_receipt || jsonb_build_object('phase','commit',"
                "'sequence',(intent_receipt->>'sequence')::bigint+1,'signature','') "
                "WHERE allocation_id=:id AND terminal_receipt IS NULL"),
                {'id':UUID(value['allocationId'])}).rowcount
        result={'corrupted':changed==1}
    else:
        raise ValueError('reconciliation_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    for client in remote.values():
        client.close()
    if peers is not None:
        peers.close()
    pools.close()
    network.close()
    network_session.close()
"""


@contextmanager
def source_reconciliation_profile(
    journal: RecoveryJournalFixture, settings: ServiceSettings
) -> Iterator[str]:
    """Copy only the root source's real registered outgoing peer identity and CA."""
    if settings.peer_agent_profile is None or settings.peer_ca_file is None:
        raise RuntimeError("reconciliation_fixture_peer_configuration_missing")
    profile = load_agent_profile(Path(settings.peer_agent_profile))
    if profile.agent_id != UUID(settings.instance_id) or profile.network_id != UUID(
        settings.network_id
    ):
        raise RuntimeError("reconciliation_fixture_peer_identity_mismatch")
    bound = profile.model_dump(mode="json", by_alias=True)
    bound.update(assertionKeyFile="/peer/assertion.jwk", proofKeyFile="/peer/proof.jwk")
    values = {
        "profile.json": json.dumps(bound),
        "assertion.jwk": Path(profile.assertion_key_file).read_text(),
        "proof.jwk": Path(profile.proof_key_file).read_text(),
        "ca.crt": Path(settings.peer_ca_file).read_text(),
    }
    volume = "mycelial-reconciliation-peer-" + uuid4().hex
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
            f"{volume}:/peer",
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


def reconcile_as_producer(
    journal: RecoveryJournalFixture,
    source_volume: str,
    network_volume: str,
    peer_volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Call public reconciliation against genuine peer HTTPS and source SQL."""
    named = dict(
        zip(
            ("custodian", "anchors", "socket", "producer", "reader", "intruder"),
            journal.volumes,
            strict=True,
        )
    )
    result = journal._run(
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
        f"{peer_volume}:/peer:ro",
        "--volume",
        f"{named['socket']}:/socket:ro",
        "--volume",
        f"{named['producer']}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in {0, 7, 8} or len(result.stdout.encode()) > 1048576:
        raise RuntimeError("reconciliation_fixture_sdk_failed")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("reconciliation_fixture_invalid_response")
    return value
