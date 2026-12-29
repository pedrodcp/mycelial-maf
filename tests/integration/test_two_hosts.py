"""Let two owners on two computers do one task with each other over verified TLS.

This host runs the network, its issuer, the requester and the CSV provider. The second
host runs the checksum owner: its issuer, database, certificate authority, artifact
volume, agent and worker. ``docs/toolchain/two-hosts.md`` gives the operator's steps.
"""

from __future__ import annotations

import ipaddress
import json
import os
import platform
import shlex
import socket
import ssl
import subprocess
import threading
import time
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from sqlalchemy import Connection

from examples.reference_apps.contracts import load_reference_contracts
from examples.reference_apps.workflow import goal_definitions
from mycelial.capabilities import CapabilityDefinition
from mycelial.services.planning import PlanningStore
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.checksum_owner import (
    CHECKSUM_AGENT,
    ReferenceFixture,
    activate,
    host_facts,
)
from tests.integration.reference_environment import ReferencePeers, connect_checksum_owner
from tests.integration.reference_flow import (
    allow_reference_requests,
    request_artifact,
    stream_input,
)
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.identity_fixture import ROOT

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

COMMAND = "MYCELIAL_SECOND_HOST_COMMAND"
SIMULATED = "MYCELIAL_SECOND_HOST_SIMULATED"

pytestmark = [
    pytest.mark.skipif(
        not os.environ.get(COMMAND) or platform.system() != "Linux",
        reason="requires a prepared second host; see docs/toolchain/two-hosts.md",
    ),
    pytest.mark.parametrize("authority_environment", [ReferenceFixture], indirect=True),
    pytest.mark.parametrize(
        "work_environment",
        [
            {
                "reference_contract": "profile.csv",
                "acceptance": 120,
                "completion": 480,
                "candidates": 3,
                "planner": 10,
            }
        ],
        indirect=True,
    ),
]


class RemoteOwner:
    """Drive the checksum owner through the operator's authenticated command, such as SSH."""

    def __init__(self) -> None:
        self.process = subprocess.Popen(
            shlex.split(os.environ[COMMAND]), stdin=subprocess.PIPE, stdout=subprocess.PIPE
        )

    def call(self, name: str, *arguments: Any, seconds: float = 300) -> Any:
        """Send one request and wait for its answer; stop a second host that hangs."""
        assert self.process.stdin is not None and self.process.stdout is not None
        timer = threading.Timer(seconds, self.process.kill)
        timer.start()
        try:
            self.process.stdin.write(
                json.dumps({"name": name, "arguments": arguments}).encode() + b"\n"
            )
            self.process.stdin.flush()
            line = self.process.stdout.readline()
        finally:
            timer.cancel()
        if not line:
            raise RuntimeError(f"second_host_gave_no_answer_to_{name}")
        answer = json.loads(line)
        if "error" in answer:
            raise RuntimeError(f"second_host_{name}_failed: {answer['error']}")
        return answer["value"]

    def authority(self) -> str:
        return str(self.call("authority"))

    def provision(self, bundle: dict[str, Any]) -> dict[str, str]:
        return dict(self.call("provision", bundle))

    def serve(self) -> None:
        self.call("serve")

    def close(self) -> None:
        """Close the input. The second host then removes its containers and files."""
        assert self.process.stdin is not None
        self.process.stdin.close()
        try:
            status = self.process.wait(timeout=120)
        except subprocess.TimeoutExpired:
            self.process.kill()
            raise RuntimeError("second_host_cleanup_did_not_end") from None
        if status:
            raise RuntimeError(f"second_host_ended_with_{status}")


@pytest.fixture
def second_host() -> Iterator[RemoteOwner]:
    owner = RemoteOwner()
    try:
        # The first start on a new host also downloads the pinned images.
        owner.call("start", seconds=900)
        yield owner
    finally:
        owner.close()


@pytest.fixture
def two_hosts(
    work_environment: WorkEnvironment, second_host: RemoteOwner
) -> Iterator[ReferencePeers]:
    with connect_checksum_owner(work_environment, second_host) as peers:
        yield peers


def assert_two_hosts(demo: ReferencePeers, second: RemoteOwner) -> None:
    """Show two running kernels, two database clusters and addresses that are not local."""
    base = demo.work.disclosure.case[0]
    before = datetime.now(UTC)
    there = second.call("facts")
    after, here = datetime.now(UTC), host_facts()
    assert here["source"] == there["source"], "the two hosts run different commits"
    # MAF accepts a permission check for five seconds. Synchronize both clocks first.
    middle = before + (after - before) / 2
    offset = abs((datetime.fromisoformat(there["clock"]) - middle).total_seconds())
    assert offset < 1 + (after - before).total_seconds() / 2, "the two clocks differ"
    with base.fixture.connect() as connection:
        row = connection.execute(
            "SELECT system_identifier::text FROM pg_control_system()"
        ).fetchone()
    assert row is not None and row[0] != there["cluster"]
    if os.environ.get(SIMULATED) == "1":
        print("two hosts: SIMULATED, one kernel; this run does not qualify two hosts", flush=True)
    else:
        one_kernel = here["boot"] == there["boot"]
        assert not one_kernel, "both sides run on one kernel"
        print(
            f"two hosts: {here['machine']} {here['kernel']} and "
            f"{there['machine']} {there['kernel']}",
            flush=True,
        )
    names = {
        urlsplit(origin).hostname
        for origin in (
            demo.checksum_settings.public_origin,
            demo.checksum_settings.control_origin,
        )
    }
    assert len(names) == 1 and names != {urlsplit(base.fixture.issuer).hostname}
    addresses = {
        ipaddress.ip_address(record[4][0])
        for name in names
        for record in socket.getaddrinfo(name, 443, type=socket.SOCK_STREAM)
    }
    assert addresses and not any(address.is_loopback for address in addresses)


def assert_separate_trust(demo: ReferencePeers) -> None:
    """Show that the second host needs its own authority and its own owner's sign-in."""
    e = demo.work
    fixture = e.disclosure.case[0].fixture
    origin = demo.checksum_settings.public_origin
    trust = ssl.create_default_context(cafile=fixture.directory / "tls.crt")
    with (
        httpx2.Client(verify=trust, trust_env=False, timeout=5) as anonymous,
        pytest.raises(httpx2.ConnectError, match="CERTIFICATE_VERIFY_FAILED"),
    ):
        anonymous.get(origin)
    # The health probes of the second host answer only on that host.
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as remote:
        for probe in ("live", "ready"):
            answer = remote.get(f"{demo.checksum_settings.control_origin}health/{probe}")
            assert answer.status_code == 404
    with fixture.admin_login() as administrator:
        for foreign in (e.disclosure.policies.session, e.policies.session, administrator):
            client = PolicyClient(
                demo.checksum_settings.control_origin,
                UUID(CHECKSUM_AGENT),
                foreign,
                tls=fixture.tls,
            )
            try:
                with pytest.raises(ServiceFault, match="unauthenticated"):
                    client.activations()
            finally:
                client.close()


def test_two_owners_on_two_hosts_finish_one_task_over_tls(
    two_hosts: ReferencePeers, second_host: RemoteOwner
) -> None:
    demo = two_hosts
    e = demo.work
    base, goals, owner, peer, provider_identity, _ = e.disclosure.case
    assert_two_hosts(demo, second_host)
    assert_separate_trust(demo)
    allow_reference_requests(demo)

    catalog = WorkerCatalog(str(demo.requester_catalog))
    check = next(
        item.registration["handlerRef"]
        for item in catalog.decisions.values()
        if item.registration["role"] == "goal_check"
    )
    definition, method = goal_definitions(check, allow_profile_fallback=True)
    activate(e.disclosure.policies, "goal_type", definition)
    activate(e.disclosure.policies, "planning_method", method)
    delete_by = datetime.now(UTC) + timedelta(minutes=10)
    content = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        b"abc",
        classification="internal",
        delete_by=delete_by,
        allow_minimal_control=True,
    )
    reference = {
        "ownerAgentId": base.fixture.agent_id,
        "artifactId": str(content.artifact_id),
        "sha256": content.origin_ref["sha256"],
    }
    value = {"artifactRef": {**reference, "mediaType": "application/octet-stream"}}
    goal_input = e.disclosure.origins.register_derived(
        owner,
        uuid4(),
        rfc8785.dumps({"profile": value, "checksum": value}),
        sources=(content.artifact_id,),
        classification="internal",
        delete_by=delete_by,
        allow_minimal_control=True,
    )
    identifier = uuid4()
    goal = goals.submit(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "goalTypeRef": definition["definitionRef"],
                "inputRef": {
                    "ownerAgentId": base.fixture.agent_id,
                    "artifactId": str(goal_input.artifact_id),
                    "sha256": goal_input.origin_ref["sha256"],
                },
                "requestLimit": 5,
            }
        ),
    )
    e.disclosure.case = (base, goals, owner, peer, provider_identity, goal)

    def no_evidence(connection: Connection, selected: UUID, step: str) -> None:
        return None

    planner = PlanningStore(goals, catalog=catalog, peer_identity=peer, evidence=no_evidence)
    planner.plan(owner, identifier)
    publication = load_reference_contracts()["checksum.bytes"]
    # The second host owns its database and its management keys. This host uses only
    # the peer clients of that provider.
    provider = replace(
        e,
        settings=demo.checksum_settings,
        contract=CapabilityDefinition.from_publication(json.dumps(publication).encode()),
        client=demo.checksum_work,
        preflight=demo.checksum_disclosure,
    )
    started = time.monotonic()
    task, search, _ = request_artifact(demo, provider, planner, identifier, "checksum", content)
    assert task["taskRef"]["agentId"] == CHECKSUM_AGENT
    assert task["acceptedTerms"]["capabilityRef"] == publication["contractRef"]
    assert search["candidateCount"] == 1
    assert stream_input(provider, task, content)["state"] == "available"
    print("two hosts: task accepted and input sent", flush=True)

    returned = second_host.call("finish", task["taskRef"]["taskId"])
    assert returned["task"]["lifecycle"] == "completed"
    assert returned["task"]["schemaValidation"]["state"] == "passed"
    local = UUID(returned["manifest"]["artifactRef"]["artifactId"])
    retained = e.disclosure.origins.read(owner, local)
    assert json.loads(retained.data) == returned["result"]
    fixtures = json.loads((ROOT / "docs/contracts/v1/reference-applications.json").read_text())
    assert returned["result"] == fixtures["checksumFixtures"][1]["expected"]
    assert demo.checksum_work.task(UUID(task["taskRef"]["taskId"]))["lifecycle"] == "completed"
    print(f"two hosts: result returned after {time.monotonic() - started:.0f} s", flush=True)
