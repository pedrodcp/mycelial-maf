"""Run root planning dispatch as the captured agent's own service UID.

A root agent with a recovery journal profile is enrolled for child and
first-bound capture, so its planning and requester SQL must run as the
registered producer with the installed profile. This driver starts the SDK in
a separate bounded container that shares only the service's read-only mounts,
exactly like ``tools.recovery_requester_fixture``. Remote work, network,
original and allocation requests keep actual OAuth/DPoP and TLS.
"""

from __future__ import annotations

import json
import subprocess
from typing import Any

from tools.service_fixture import ServiceFixture

_SOURCE = """
import json,ssl,sys
from pathlib import Path
from uuid import UUID
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.authority import AuthorityStore,LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.goals import GoalStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.planning import PlanningStore
from mycelial.services.requester import WorkPeer,WorkRequester
from mycelial.services.settings import load_settings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.work_client import WorkClient
value=json.loads(sys.stdin.read(65537))
settings=load_settings(Path('/service/service.toml'))
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
peers=None
network_session=None
network=None
work_clients=[]
unit=None
try:
    owner=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
                                'harness','fresh')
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
    runtime=PlanningStore(GoalStore(store),peer_identity=AuthenticatedIdentity(
        peers.profile.principal_id,UUID(settings.instance_id),'harness','fresh'))
    goal=UUID(value['goalId'])
    if value.get('plan'):
        runtime.plan(owner,goal)
    session=runtime.prepare_step(owner,goal,value['stepId'],UUID(value['artifactId']))
    requester=WorkRequester(store,network=network,peers=configured,
        units={UUID(settings.instance_id):unit},originals=peers.clients,
        authority=authority,context_authority=runtime.scope,compatibility_only=True)
    result=runtime.dispatch(session,requester)
    print(json.dumps({'state':result['state']}))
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


def plan_dispatch(
    fixture: ServiceFixture,
    container: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Plan (optionally), bind one step and dispatch it as the captured root producer.

    ``request`` holds only identifiers: ``principalId`` (the owner), ``goalId``,
    ``stepId``, ``artifactId`` and an optional boolean ``plan``. The result is
    ``{"state": ...}`` or a safe ``{"error", "status"}`` fault; no body or
    credential leaves the driver.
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
        raise AssertionError("goal_work_fixture_invalid_response")
    return value
