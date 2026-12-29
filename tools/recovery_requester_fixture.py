"""Run the requester SDK as its actual service UID with only installed credentials.

The finite goal scope is an explicit installed compatibility seam. Remote network,
original, recipient, work, and accounting requests use actual OAuth/DPoP and TLS.
"""

from __future__ import annotations

import json
from typing import Any

from tools.service_fixture import ServiceFixture

_SOURCE = """
import json,os,ssl,sys,time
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
def install_fault(fault):
    # Select one fixed child custody boundary; callers cannot supply code.
    from mycelial.services.recovery_child_changes import ChildCapture
    from mycelial.services.recovery_journal import JournalClient
    point,operation=fault['point'],fault['operation']
    if point not in {'exit_after_intent','exit_before_publication','block_terminal'}:
        raise SystemExit(9)
    def marker(name,change):
        print('CHILD_BOUNDARY '+json.dumps({'point':name,'operation':operation,
              'changeId':change}),file=sys.stderr,flush=True)
    if point=='exit_after_intent':
        reserve=JournalClient.reserve_child_change
        def observed_reserve(client,intent):
            receipt=reserve(client,intent)
            if intent.plan.operation==operation:
                marker(point,intent.plan.changeId)
                os._exit(8)
            return receipt
        JournalClient.reserve_child_change=observed_reserve
    elif point=='exit_before_publication':
        saved={}
        save=ChildCapture.save
        def observed_save(capture,connection,prepared,after):
            save(capture,connection,prepared,after)
            if prepared is not None:
                saved[prepared.key]=prepared.plan.operation
                if fault.get('hold') and prepared.plan.operation==operation:
                    # Hold inside the owning transaction (relay saved, not yet
                    # committed) until the caller opens this container's gate. The
                    # short reads keep the transaction inside the idle bound.
                    print('CHILD_HOLD '+prepared.plan.changeId,file=sys.stderr,flush=True)
                    deadline=time.monotonic()+20
                    while not Path('/tmp/child-gate').exists():
                        if time.monotonic()>=deadline:
                            os._exit(11)
                        connection.exec_driver_sql('SELECT 1')
                        time.sleep(.02)
                    held.append(prepared.key)
        held=[]
        import mycelial.services.requester as requester_module
        publish_records=requester_module.publish_records
        def observed_publish_records(store,records):
            # The first publication after a held commit ends the source, so no
            # earlier record publication can fail first and hide the boundary.
            if held:
                marker(point,str(held[0]))
                os._exit(8)
            return publish_records(store,records)
        requester_module.publish_records=observed_publish_records
        publish=ChildCapture.publish
        def observed_publish(capture,key,*,deadline=None):
            if saved.get(key)==operation:
                marker(point,str(key))
                os._exit(8)
            return publish(capture,key,deadline=deadline)
        ChildCapture.save=observed_save
        ChildCapture.publish=observed_publish
    else:
        commit=JournalClient.commit_intent
        def blocked_commit(client,receipt,capsule):
            if capsule.kind=='child_changed' and capsule.plan.operation==operation:
                marker(point,capsule.plan.changeId)
                raise ServiceFault('journal_unavailable')
            return commit(client,receipt,capsule)
        JournalClient.commit_intent=blocked_commit
def requester_run(value):
    # Run one requester SDK instance with its own pools, credentials and clients.
    pools=DatabasePools(settings.database,settings.kind)
    store=ControlStore(pools,settings)
    peers=None
    network_session=None
    network=None
    work_clients=[]
    unit=None
    released=None
    try:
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
        scope=WorkSearchScope(UUID(value['scopeId']),AuthenticatedIdentity(
            peers.profile.principal_id,UUID(settings.instance_id),'harness','fresh'),
            UUID(value['goalId']),UUID(value['operationId']),frozenset({UUID(value['contentId'])}),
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
        if 'releaseAt' in value:
            # A wall-clock release shared by separately started driver processes:
            # every SDK instance is fully built before it races the same operation.
            pause=value['releaseAt']-time.time()
            if not 0<pause<=30:
                raise SystemExit(10)
            time.sleep(pause)
            released=round(time.time()-value['releaseAt'],3)
        if value.get('retry'):
            result=requester.retry(opaque,UUID(value['retry']),
                provider=UUID(value['retryProvider']) if 'retryProvider' in value else None)
        elif value.get('advance'):
            result=requester.advance(opaque)
        else:
            result=requester.start(opaque,UUID(value['contentId']),value.get('capability','echo'))
        deadline=time.monotonic()+45
        while (not value.get('once') and not value.get('singleStep')
               and result['state'] not in {'accepted','unfulfilled'}
               and time.monotonic()<deadline):
            time.sleep(.2)
            result=requester.advance(opaque)
        return {'state':result['state'],**({'taskRef':result['taskRef']}
                if 'taskRef' in result else {}),
                **({} if released is None else {'releasedLate':released})}
    except ServiceFault as error:
        if released is None:
            raise
        return {'error':error.code,'status':error.status,'releasedLate':released}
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
if value.get('fault'):
    install_fault(value['fault'])
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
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
        result=requester_run(value)
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    pools.close()
"""


def requester_call(
    fixture: ServiceFixture,
    container: str,
    request: dict[str, Any],
    *,
    name: str | None = None,
) -> dict[str, Any]:
    """Use a separate bounded SDK driver with this source's own read-only service mounts.

    ``request`` may add ``releaseAt`` (a wall-clock instant: the fully built SDK
    waits for it, so separately started drivers race the same operation; a
    refused racer returns its fault with ``releasedLate``), ``retry`` (the expected
    request ID, with an optional ``retryProvider``), ``once`` (no advance loop)
    and ``fault``. A fault selects one
    fixed child custody boundary of one operation: ``exit_after_intent`` ends
    the process after the independent intent, ``exit_before_publication`` ends
    it after the owning SQL committed and before the terminal, and
    ``block_terminal`` refuses that terminal as ``journal_unavailable``. An
    exited driver returns ``{"exitCode": 8, "boundary": ...}``. With ``hold``,
    ``exit_before_publication`` first waits inside the owning transaction for
    ``release_hold`` (see ``wait_hold``); ``name`` names the driver container.
    """
    import subprocess

    image = fixture.docker("inspect", "--format", "{{.Image}}", container).strip()
    result = subprocess.run(
        [
            fixture.engine,
            "run",
            "--rm",
            *(["--name", name] if name is not None else []),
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
    boundaries = [
        line.split(" ", 1)[1]
        for line in result.stderr.splitlines()
        if line.startswith("CHILD_BOUNDARY ") and len(line.encode()) <= 4096
    ]
    if len(boundaries) > 1:
        raise AssertionError("requester_fixture_boundary_invalid")
    boundary = json.loads(boundaries[0]) if boundaries else None
    if result.returncode == 8 and boundary is not None:
        # The selected fault deliberately ended this source process at a fixed
        # custody boundary; its durable state is checked by the caller.
        return {"exitCode": 8, "boundary": boundary}
    if result.returncode not in {0, 7} or len(result.stdout.encode()) > 65536:
        raise AssertionError({"exitCode": result.returncode, "stderr": result.stderr})
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise AssertionError("requester_fixture_invalid_response")
    if boundary is not None:
        value["boundary"] = boundary
    return value


def wait_hold(fixture: ServiceFixture, name: str) -> str:
    """Wait for a named driver to hold inside its owning transaction; return the change ID."""
    import subprocess
    import time

    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        # The driver writes its markers to stderr; a missing container yields none.
        output = subprocess.run(
            [fixture.engine, "logs", name], capture_output=True, text=True, timeout=10, check=False
        ).stderr
        held = [line for line in output.splitlines() if line.startswith("CHILD_HOLD ")]
        if held:
            if len(held) != 1 or len(held[0]) > 128:
                raise AssertionError("requester_fixture_hold_invalid")
            return held[0].split(" ", 1)[1]
        time.sleep(0.05)
    raise AssertionError("requester_fixture_hold_not_observed")


def release_hold(fixture: ServiceFixture, name: str) -> None:
    """Open only the named driver's own fixed tmpfs gate, as its service UID.

    The driver may end as soon as the gate is open. Docker then kills this
    command with its container and reports 137. That is not a failure: the
    caller reads the driver's own exit code, which is 11 if the gate stayed shut.
    """
    import subprocess

    code = subprocess.run(
        [
            fixture.engine,
            "exec",
            "--user",
            "10001:10001",
            name,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; Path('/tmp/child-gate').touch(mode=0o600)",
        ],
        capture_output=True,
        timeout=60,
        check=False,
    ).returncode
    if code not in {0, 137}:
        raise AssertionError({"requester_fixture_gate_not_opened": code})
