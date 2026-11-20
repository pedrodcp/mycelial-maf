"""Call the actual network copy SDK with real source authority and separate journal custody."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from mycelial.services.membership_publisher import load_publisher_profile
from mycelial.services.settings import ServiceSettings
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture

_SOURCE = """
import hashlib,json,os,sys
from pathlib import Path
from uuid import UUID
import rfc8785
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import DatabasePools
from mycelial.services.membership_publisher import load_publisher_profile
from mycelial.services.network import NetworkStore
from mycelial.services.network_configuration import NetworkConfigurationSourceFactory
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
value=json.loads(sys.stdin.read(1048577))
settings=ServiceSettings.model_validate_json(Path('/source/settings.json').read_bytes())
settings=settings.model_copy(update={'recovery_journal_profile':
    None if value.get('omitProfile') else '/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
store=ControlStore(pools,settings)
identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),'harness','fresh')
if value.get('interruptBeforeTerminal'):
    from mycelial.services.recovery_journal import JournalClient
    def interrupted_commit(client,receipt,capsule):
        print(json.dumps({'interruptedBeforeTerminal':True}),flush=True)
        os._exit(8)
    JournalClient.commit_intent=interrupted_commit
factory=None
try:
    operation=value.get('operation','publish')
    if operation=='poll':
        result=RetentionStore(store).poll()
    elif operation=='publish_recovery':
        result=RetentionStore(store).publish_recovery()
    else:
        factory=NetworkConfigurationSourceFactory(store,
            load_publisher_profile(Path(settings.membership_publisher_profile)))
        network=NetworkStore(store,source_factory=factory)
        if operation=='publish':
            publication=network.publish_capability(identity,rfc8785.dumps(value['request']))
            result={'published':True,'sha256':publication['contractRef']['sha256']}
        elif operation=='read':
            reference=value['reference']
            publication=network.capability(identity,UUID(reference['providerAgentId']),
                reference['name'],reference['version'],reference['sha256'])
            result={'readable':hashlib.sha256(rfc8785.dumps(publication['body'])).hexdigest()
                                ==reference['sha256'],'sha256':reference['sha256']}
        else:
            raise ValueError('network_configuration_fixture_operation_invalid')
    print(json.dumps(result))
except ServiceFault as error:
    print(json.dumps({'error':error.code,'status':error.status}))
    raise SystemExit(7)
finally:
    if factory is not None:
        factory.close()
    pools.close()
"""


@contextmanager
def network_configuration_profile(
    journal: RecoveryJournalFixture,
    settings: ServiceSettings,
) -> Iterator[str]:
    """Copy only this runtime's TLS SQL and source-claim credentials into its private volume."""
    if settings.membership_publisher_profile is None:
        raise ValueError("network_configuration_fixture_profile_required")
    profile = load_publisher_profile(Path(settings.membership_publisher_profile))
    bound = profile.model_dump(mode="json", by_alias=True)
    bound["assertionKeyFile"] = "/source/publisher-assertion.json"
    bound["proofKeyFile"] = "/source/publisher-proof.json"
    files = {
        "publisher-assertion.json": Path(profile.assertion_key_file).read_text(),
        "publisher-proof.json": Path(profile.proof_key_file).read_text(),
    }
    if profile.ca_file is not None:
        bound["caFile"] = "/source/publisher.crt"
        files["publisher.crt"] = Path(profile.ca_file).read_text()
    files["publisher.json"] = json.dumps(bound)
    runtime = settings.model_copy(update={"membership_publisher_profile": "/source/publisher.json"})
    with source_profile(journal, runtime, additional_files=files) as volume:
        yield volume


def network_configuration_call(
    journal: RecoveryJournalFixture,
    volume: str,
    request: dict[str, Any],
) -> dict[str, Any]:
    """Use the installed receiver SDK and actual original-owner HTTP/token authority."""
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
        f"{volume}:/source:ro",
        "--volume",
        f"{journal.volumes[2]}:/socket:ro",
        "--volume",
        f"{journal.volumes[3]}:/producer:ro",
        "--entrypoint",
        "python",
        journal.image,
        "-I",
        "-c",
        _SOURCE,
        content=json.dumps(request),
        check=False,
    )
    if result.returncode not in ({0, 7, 8} if request.get("interruptBeforeTerminal") else {0, 7}):
        raise AssertionError(result.stderr)
    if len(result.stdout.encode()) > 65536:
        raise RuntimeError("network_configuration_fixture_response_limit")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError("network_configuration_fixture_invalid_response")
    return value
