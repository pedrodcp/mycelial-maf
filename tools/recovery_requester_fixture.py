"""Run the requester SDK as its actual service UID with only installed credentials.

The finite goal scope is an explicit installed compatibility seam. Remote network,
original, recipient, work, and accounting requests use actual OAuth/DPoP and TLS.
"""

from __future__ import annotations

import json
from typing import Any

from tools.service_fixture import ServiceFixture

_SOURCE = """
import json,ssl,sys,time
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from sqlalchemy import text
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import OriginStore
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.requester import WorkRequester,WorkSearchScope,WorkPeer
from mycelial.services.settings import load_settings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.work_client import WorkClient
value=json.loads(sys.stdin.read(1048577))
settings=load_settings(Path('/service/service.toml'))
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
peers=None
network_session=None
network=None
work_clients=[]
unit=None
try:
    if value.get('holdApprovalProposal'):
        from mycelial.services.recovery_journal import ActionChangeCapsule,JournalClient
        commit_intent=JournalClient.commit_intent
        def hold_approval_proposal(client,receipt,capsule):
            if (isinstance(capsule,ActionChangeCapsule)
                    and capsule.plan.operation=='approval_proposed'):
                raise ServiceFault('journal_unavailable')
            return commit_intent(client,receipt,capsule)
        JournalClient.commit_intent=hold_approval_proposal
    if value['operation'] in {'goal_submit','goal_cancel'}:
        from mycelial.services.goals import GoalStore
        goals=GoalStore(store)
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                       'harness','fresh')
        if value['operation']=='goal_submit':
            result=goals.submit(identity,rfc8785.dumps(value['body']))
        else:
            goal=UUID(value['goalId'])
            current=goals.read(identity,goal)
            if current['lifecycle'] in {'cancelled','expired','failed','achieved'}:
                result=current
            else:
                result=goals.change(identity,goal,rfc8785.dumps({'commandId':str(uuid4()),
                    'goalId':str(goal),'expectedRevision':current['revision'],'command':'cancel'}))
    elif value['operation']=='register':
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                       'harness','fresh')
        registered=OriginStore(store).register_original(identity,UUID(value['contentId']),
            rfc8785.dumps(value['body']),classification='internal',
            delete_by=datetime.fromisoformat(value['deleteBy']),allow_minimal_control=True)
        result={'registered':True,'contentId':str(registered.artifact_id)}
        if value.get('disclosureMetadata'):
            result.update(originRef=registered.origin_ref,deleteBy=registered.retention['deleteBy'])
    else:
        peers=PeerAuthorityClients(store)
        profile=load_agent_profile(Path(settings.network_agent_profile))
        network_tls=ssl.create_default_context(cafile=settings.network_ca_file)
        network_session=profile.token_client(network_tls)
        network=NetworkClient(settings.network_origin,UUID(settings.network_id),network_session,
                              tls=network_tls)
        authority=LiveAuthority(AuthorityStore(store),network,issuer=settings.network_issuer,
                                principal=profile.principal_id)
        tls=ssl.create_default_context(cafile=settings.peer_ca_file)
        configured={}
        for agent,origin in settings.peer_authorities.items():
            if agent==settings.instance_id:
                continue
            client=WorkClient(origin,UUID(agent),UUID(settings.instance_id),peers.session,
                              tls=tls,on_token=peers.check_token)
            work_clients.append(client)
            configured[UUID(agent)]=WorkPeer(client,peers.clients[UUID(agent)])
        unit=AllocationClient(settings.public_origin,UUID(settings.instance_id),peers.session,
                              tls=tls,on_token=peers.check_token)
        scope=WorkSearchScope(UUID(value['scopeId']),AuthenticatedIdentity(peers.profile.principal_id,
            UUID(settings.instance_id),'harness','fresh'),UUID(value['goalId']),
            UUID(value['operationId']),frozenset({UUID(value['contentId'])}),
            *(datetime.fromisoformat(value[key]) for key in
              ('startedAt','acceptBy','inputDueBy','completeBy')))
        opaque=object()
        def context(connection,supplied):
            if supplied is not opaque:
                raise ServiceFault('context_unavailable',403)
            return scope
        requester=WorkRequester(store,network=network,peers=configured,
            units={UUID(settings.instance_id):unit},originals=peers.clients,
            authority=authority,context_authority=context,compatibility_only=True)
        if value.get('advance'):
            result=requester.advance(opaque)
        else:
            result=requester.start(opaque,UUID(value['contentId']),value.get('capability','echo'))
        deadline=time.monotonic()+45
        while (not value.get('singleStep') and result['state'] not in
               {'accepted','unfulfilled'} and time.monotonic()<deadline):
            time.sleep(.2)
            result=requester.advance(opaque)
        result={'state':result['state'],**({'taskRef':result['taskRef']}
                    if 'taskRef' in result else {})}
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    for client in work_clients:
        client.close()
    if unit is not None:
        unit.close()
    if network is not None:
        network.close()
    if network_session is not None:
        network_session.close()
    if peers is not None:
        peers.close()
    pools.close()
"""


def requester_call(
    fixture: ServiceFixture,
    container: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Use a separate bounded SDK driver with this source's own read-only service mounts."""
    import subprocess

    image = fixture.docker("inspect", "--format", "{{.Image}}", container).strip()
    result = subprocess.run(
        [
            fixture.engine,
            "run",
            "--rm",
            "--interactive",
            "--pull",
            "never",
            "--network",
            "host",
            "--read-only",
            "--user",
            "10001:10001",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--memory",
            "512m",
            "--cpus",
            "1",
            "--pids-limit",
            "128",
            "--volumes-from",
            container + ":ro",
            "--tmpfs",
            "/tmp:size=32m,mode=700,uid=10001,gid=10001",  # noqa: S108 -- private container tmpfs.
            "--entrypoint",
            "python",
            image,
            "-I",
            "-c",
            _SOURCE,
        ],
        input=json.dumps(request),
        text=True,
        capture_output=True,
        timeout=100,
    )
    if result.returncode not in {0, 7} or len(result.stdout.encode()) > 65536:
        raise AssertionError({"exitCode": result.returncode, "stderr": result.stderr})
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise AssertionError("requester_fixture_invalid_response")
    return value
