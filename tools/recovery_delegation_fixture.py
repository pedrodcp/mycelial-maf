"""Run the delegating provider's child requester as its actual service UID.

A provider with a recovery journal profile is enrolled for child capture, so
its child requester SQL must run as the registered producer with the installed
profile. This driver runs the SDK in a separate bounded container that shares
only the provider service's read-only mounts, like
``tools.recovery_requester_fixture``. The finite child scope (parent task,
clocks and content) is the explicit installed compatibility seam; remote work,
network, original and allocation requests keep actual OAuth/DPoP and TLS. The
driver's own work store is fenced (``execution_boundary_unavailable``) so it can
never act as the provider's executor.
"""

from __future__ import annotations

import json
import subprocess
from typing import Any

from tools.service_fixture import ServiceFixture

_SOURCE = """
import json,ssl,sys,time
from datetime import datetime
from pathlib import Path
from uuid import UUID
import rfc8785
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import OriginStore
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.requester import WorkPeer,WorkRequester,WorkSearchScope
from mycelial.services.settings import load_settings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.work import WorkStore
from mycelial.services.work_client import WorkClient
from mycelial.services.work_contracts import WorkContracts
value=json.loads(sys.stdin.read(65537))
settings=load_settings(Path('/service/service.toml'))
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
closing=[]
try:
    if value['operation']=='derive':
        owner=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                    'harness','fresh')
        content=OriginStore(store).register_task_derivation(owner,UUID(value['parentTaskId']),
            UUID(value['contentId']),rfc8785.dumps(value['body']),classification='internal',
            delete_by=datetime.fromisoformat(value['deleteBy']),allow_minimal_control=True)
        result={'contentId':str(content.artifact_id)}
    else:
        peers=PeerAuthorityClients(store)
        closing.append(peers)
        profile=load_agent_profile(Path(settings.network_agent_profile))
        network_tls=ssl.create_default_context(cafile=settings.network_ca_file)
        network_session=profile.token_client(network_tls)
        closing.append(network_session)
        network=NetworkClient(settings.network_origin,UUID(settings.network_id),network_session,
                              tls=network_tls)
        closing.append(network)
        authority=LiveAuthority(AuthorityStore(store),network,issuer=settings.network_issuer,
                                principal=profile.principal_id)
        tls=ssl.create_default_context(cafile=settings.peer_ca_file)
        def unavailable_fence(connection,generation):
            raise ServiceFault('execution_boundary_unavailable',403)
        work=WorkStore(store,WorkContracts(settings.instance_id,settings.work_contract_profile),
            DisclosureInbox(store,peers.clients,authority,outgoing_guard=peers.assert_current),
            peers,authority,fence=unavailable_fence)
        closing.append(work)
        configured={}
        units={}
        originals=dict(peers.clients)
        local=DisclosureClient(settings.public_origin,UUID(settings.instance_id),peers.session,
                               tls=tls,on_token=peers.check_token)
        closing.append(local)
        originals[UUID(settings.instance_id)]=local
        for agent,origin in settings.peer_authorities.items():
            if agent==settings.instance_id:
                continue
            client=WorkClient(origin,UUID(agent),UUID(settings.instance_id),peers.session,
                              tls=tls,on_token=peers.check_token)
            closing.append(client)
            configured[UUID(agent)]=WorkPeer(client,peers.clients[UUID(agent)])
            unit=AllocationClient(origin,UUID(agent),peers.session,tls=tls,
                                  on_token=peers.check_token)
            closing.append(unit)
            units[UUID(agent)]=unit
        scope=WorkSearchScope(UUID(value['scopeId']),AuthenticatedIdentity(
            peers.profile.principal_id,UUID(settings.instance_id),'harness','fresh'),
            UUID(value['goalId']),UUID(value['operationId']),frozenset({UUID(value['contentId'])}),
            *(datetime.fromisoformat(value[key]) for key in
              ('startedAt','acceptBy','inputDueBy','completeBy')),
            parent_task_id=UUID(value['parentTaskId']))
        opaque=object()
        def context(connection,supplied):
            if supplied is not opaque:
                raise ServiceFault('context_unavailable',403)
            return scope
        requester=WorkRequester(store,network=network,peers=configured,units=units,
            originals=originals,authority=authority,context_authority=context,
            compatibility_only=True,parent_work=work)
        if value.get('advance'):
            result=requester.advance(opaque)
        else:
            result=requester.start(opaque,UUID(value['contentId']),value.get('capability','echo'))
        deadline=time.monotonic()+45
        while result['state'] not in {'accepted','unfulfilled'} and time.monotonic()<deadline:
            time.sleep(.2)
            result=requester.advance(opaque)
        result={'state':result['state'],**({'taskRef':result['taskRef']}
                if 'taskRef' in result else {})}
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    for item in reversed(closing):
        item.close()
    pools.close()
"""


def delegation_call(
    fixture: ServiceFixture,
    container: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Derive child content or start a child of an accepted parent as the provider.

    ``request`` holds only identifiers, clocks and the bounded content body:
    ``operation`` (``derive`` or ``run``), ``principalId``/``parentTaskId``/
    ``contentId``/``deleteBy``/``body`` for ``derive``, and ``scopeId``,
    ``goalId``, ``operationId``, ``contentId``, ``parentTaskId``, the four
    clocks and an optional ``advance`` for ``run``. The result is the child
    state (and ``taskRef``) or a safe ``{"error", "status"}`` fault.
    """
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
        check=False,
    )
    if result.returncode not in {0, 7} or len(result.stdout.encode()) > 65536:
        raise AssertionError({"exitCode": result.returncode, "stderr": result.stderr[-4000:]})
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise AssertionError("delegation_fixture_invalid_response")
    return value
