"""Lose a working agent, rebuild it, and let it do new work one class at a time."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import secrets
import ssl
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, get_args
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import Connection, create_engine, text

from mycelial.broker import OperationManifest
from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.goal_client import GoalClient
from mycelial.services.goals import timestamp
from mycelial.services.policy_client import PolicyClient
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, ClientProfile, Scope
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_recovery_history_work_postgres import _setup
from tests.integration.test_restore_epoch_postgres import _checkpoint, _command
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    input_with_disclosure,
    request_with_disclosure,
    session,
)
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tests.integration.test_workers_postgres import install_worker
from tools.broker_fixture import EffectLedger
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import write_private
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import action_as_producer, source_action_transport
from tools.recovery_baseline_fixture import (
    grant_reader_scopes,
    install_captured_baseline,
    link_client_profiles,
    read_client_profile,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture
from tools.recovery_requester_fixture import requester_call
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import create_snapshot_archive, restore_snapshot_target
from tools.restore_successor_fixture import (
    new_producer_key,
    successor_database,
    write_producer_files,
    write_settings,
)
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_NEW_WORK_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires full real services, an age archive and independent custody",
    ),
]

_ACTION_RULE = {
    "ruleId": "act",
    "operations": ["action.execute"],
    "when": {
        "fact": "/data/classification",
        "op": "eq",
        "valueType": "string",
        "value": "internal",
    },
    "effect": "allow",
    "reasonCode": "owner_policy",
}
_COMMAND = """
import io,json,sys
from contextlib import redirect_stderr,redirect_stdout
from mycelial.cli import main
sys.argv=['mycelial','restore',*sys.argv[1:]]
out,failed=io.StringIO(),io.StringIO()
with redirect_stdout(out),redirect_stderr(failed):
    code=main()
print(json.dumps({'code':code,'error':failed.getvalue()} if code else json.loads(out.getvalue())))
"""


def _public(key: Ed25519PrivateKey) -> str:
    return base64.b64encode(key.public_key().public_bytes_raw()).decode()


def _register_operators(journal: RecoveryJournalFixture) -> dict[str, ClientProfile]:
    """Register the scopes of the service and the producers of the two operators."""
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    (authority,) = registry["authorities"]
    for registration in authority["sources"]:
        if registration["role"] == "producer":
            registration["scopes"] = sorted(get_args(Scope))
            registration["revocationFamilies"] = ["membership_observations", "policy_activations"]
    service = read_client_profile(journal, "producer")
    people = {}
    for number, (name, scope) in enumerate(
        (("retention_operator", "deletion"), ("revocation_operator", "revocation"))
    ):
        key = Ed25519PrivateKey.generate()
        profile = service.model_copy(
            update={
                "serviceId": str(uuid4()),
                "keyId": f"{name.replace('_', '-')}-1",
                "signingKeyFile": f"/operator/{name}.key",
            }
        )
        authority["sources"].append(
            {
                "serviceId": profile.serviceId,
                "uid": 10011 + number,
                "keyId": profile.keyId,
                "publicKey": _public(key),
                "role": "producer",
                "scopes": [scope],
                "state": "active",
            }
        )
        people[name] = profile
    journal.replace_registry(registry)
    return people


class Rebuilt:
    """Hold the rebuilt agent, and run each command where the service runs."""

    def __init__(
        self,
        e: WorkEnvironment,
        journal: RecoveryJournalFixture,
        settings: ServiceSettings,
        operator: DatabaseSettings,
        directory: Path,
    ) -> None:
        self.e, self.journal, self.settings, self.operator = e, journal, settings, operator
        self.directory, self.container = directory, ""
        self.held: dict[str, int] = {}
        self.people: dict[str, ClientProfile] = {}
        self.target: RestoreDrillDatabase
        self.exporter: DatabaseSettings
        self.fixture = e.disclosure.case[0].fixture

    def start(self, settings: ServiceSettings) -> None:
        self.settings = settings
        self.container = start_service(
            self.fixture,
            settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            recovery_journal=self.journal,
            authority_journal=self.journal,
            accounting_journal=self.journal,
            action_journal=self.journal,
        )

    def stop(self) -> None:
        self.fixture.docker("stop", "--time", "1", self.container)

    def allow(self, principals: Sequence[UUID]) -> None:
        """Let each person and service sign in. The agent does not start before that."""
        for principal in principals:
            shown = _command(
                self.journal,
                *("principal", "--operator", self.directory / "operator.toml"),
                *("--database", self.settings.database.name, "--principal-id", principal),
                "--credentials-replaced",
            )
            assert shown.get("enabled") is True, shown

    @contextmanager
    def _database(self) -> Iterator[Connection]:
        """Read or prepare the new database as its operator."""
        engine = create_engine(
            self.operator.model_copy(update={"name": self.settings.database.name}).url(),
            hide_parameters=True,
        )
        try:
            with engine.begin() as connection:
                yield connection
        finally:
            engine.dispose()

    def is_held(self, identity: UUID) -> bool:
        """Tell if the new database refuses this old identity for ever."""
        with self._database() as connection:
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS(SELECT FROM control.restored_holds WHERE kind='identity' "
                        "AND identity_sha256=control.restored_identity(CAST(:id AS text)))"
                    ),
                    {"id": str(identity)},
                ).scalar_one()
            )

    def removals(self) -> int:
        """Count the bodies that the clean-up can examine."""
        with self._database() as connection:
            return int(
                connection.execute(
                    text("SELECT count(*) FROM control.retention_candidates()")
                ).scalar_one()
            )

    def proof_bytes(self) -> tuple[int, int]:
        """Give the size of the sign-in proofs, and the size that the storage counter has."""
        with self._database() as connection:
            copied, counted = connection.execute(
                text(
                    "SELECT (SELECT coalesce(sum(logical_bytes),0) FROM control.proof_replay),"
                    "proof_replay_bytes FROM control.storage_usage"
                )
            ).one()
        return int(copied), int(counted)

    def install_job(self, worker: str, adapter: dict[str, str], parameters: dict[str, str]) -> None:
        """Give the action driver one running job; the runtime role can only read it."""
        now = datetime.now(UTC)
        agent, until = self.settings.instance_id, timestamp(now + timedelta(minutes=10))
        job = {
            "jobId": str(uuid4()),
            "agentId": agent,
            "attemptId": str(uuid4()),
            "generation": 1,
            "role": "capability",
            "state": "running",
            "context": {
                "kind": "task",
                "taskRef": {"agentId": agent, "taskId": str(uuid4())},
                "rootGoalRef": {"agentId": agent, "goalId": str(uuid4())},
                "requestId": str(uuid4()),
                "operationId": str(uuid4()),
                "completeBy": until,
            },
            "handlerRef": {"name": "installed", "version": "1", "sha256": "a" * 64},
            "launchProfileRef": {"name": "trusted", "version": "1", "sha256": "b" * 64},
            "contractRef": {
                "providerAgentId": agent,
                "name": "ledger",
                "version": "1",
                "sha256": "c" * 64,
            },
            "inputRefs": [],
            "createdAt": timestamp(now),
            "updatedAt": timestamp(now),
            "completeBy": until,
        }
        record = {
            "job": job,
            "allowedAdapters": [adapter],
            "allowedContentRefs": [parameters],
            "startedAt": timestamp(now),
        }
        with self._database() as connection:
            role = connection.dialect.identifier_preparer.quote(self.settings.database.role)
            connection.exec_driver_sql(
                "CREATE TABLE payload.compatibility_broker_jobs("
                "session_sha256 text PRIMARY KEY,record jsonb NOT NULL)"
            )
            connection.exec_driver_sql(
                f"GRANT SELECT ON payload.compatibility_broker_jobs TO {role}"
            )
            connection.execute(
                text(
                    "INSERT INTO payload.compatibility_broker_jobs "
                    "VALUES (:sha,CAST(:record AS jsonb))"
                ),
                {
                    "sha": hashlib.sha256(worker.encode()).hexdigest(),
                    "record": json.dumps(record),
                },
            )

    def activate(self, policies: PolicyClient, kind: str, reference: dict[str, str]) -> None:
        """Activate over the present revision, which the copy keeps."""
        if kind in {"policy", "limits"}:
            revision = self.status()["activationRevisions"][kind]
        else:
            with self._database() as connection:
                revision = connection.execute(
                    text(
                        "SELECT coalesce(max((record->>'revision')::bigint),0) "
                        "FROM control.definition_activations WHERE record->>'kind'=:kind "
                        "AND record->'definitionRef'->>'name'=:name"
                    ),
                    {"kind": kind, "name": reference["name"]},
                ).scalar_one()
        policies.change(kind, reference, revision, command_id=uuid4())

    def command(self, *arguments: object) -> dict[str, Any]:
        """Run one real command beside the service, with its files and its Unix user."""
        operator = self.operator.model_copy(
            update={
                "password_file": "/source/operator.password",  # noqa: S105 -- path only.
                "ca_file": "/source/operator.crt",
            }
        )
        path = self.fixture.directory / f"operator-{uuid4().hex}.toml"
        files = {
            "operator.toml": write_settings(path, operator).read_text(),
            "operator.password": Path(self.operator.password_file).read_text(),
            "operator.crt": Path(self.operator.ca_file).read_text(),
        }
        with source_profile(self.journal, self.settings, additional_files=files) as volume:
            result = self.journal._run(
                *("run", "--rm", "--pull", "never", "--network", "host", "--read-only"),
                *("--user", f"{PRODUCER_UID}:{PRODUCER_UID}", "--cap-drop", "ALL"),
                *("--volumes-from", f"{self.container}:ro", "--volume", f"{volume}:/source:ro"),
                *("--entrypoint", "python", self.journal.image, "-I", "-c", _COMMAND),
                *map(str, arguments),
                *("--operator", "/source/operator.toml"),
            )
        value = json.loads(result.stdout)
        assert isinstance(value, dict)
        return value

    def enable(self, name: str) -> dict[str, Any]:
        shown = self.status()["classes"][name]
        return self.command(
            *("enable", "--service", "/service/service.toml", "--class", name),
            *("--revision", shown["revision"], "--hours", 1),
        )

    def status(self) -> dict[str, Any]:
        return self.command("status", "--database", self.settings.database.name)

    def opened(self) -> set[str]:
        return {name for name, value in self.status()["classes"].items() if value["open"]}


@dataclass(frozen=True)
class Finished:
    """Name one finished request by each of its identities."""

    message: dict[str, Any]
    permission: UUID
    request: UUID
    task: UUID


def _ask[Answer](question: Callable[[], Answer], seconds: float = 40) -> Answer:
    """Repeat one exact question or message while the busy service refuses it for now."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return question()
        except ServiceFault as error:
            # One container runs the service, its worker and the write of every record.
            if error.code != "temporarily_unavailable" or time.monotonic() >= deadline:
                raise
        time.sleep(0.3)


def _next_goal(e: WorkEnvironment) -> None:
    """Let the other agent, which was never lost, ask for its next work with a new goal."""
    base, goals, owner, peer, provider, goal = e.disclosure.case
    body = {
        "commandId": str(uuid4()),
        "goalId": str(uuid4()),
        "goalTypeRef": goal["goalTypeRef"],
        "requestLimit": 5,
    }
    opened = goals.submit(owner, rfc8785.dumps(body))
    e.disclosure.case = (base, goals, owner, peer, provider, opened)


def _until(question: Callable[[], bool], what: str, seconds: float = 40) -> None:
    deadline = time.monotonic() + seconds
    while not _ask(question):
        assert time.monotonic() < deadline, what
        time.sleep(0.3)


def _task(e: WorkEnvironment, client: WorkerClient) -> Finished:
    """Send one request with its input, as another agent, and wait for its end."""
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    _ask(lambda: e.client.deliver(message, disclosure_receipt=permission))
    request = UUID(message["payload"]["requestId"])
    _until(lambda: e.client.request(request)["decision"] != "pending", "no decision")
    decision = _ask(lambda: e.client.request(request))
    assert decision["decision"] == "accepted", decision
    task = UUID(decision["taskRef"]["taskId"])
    value, receipt = input_with_disclosure(e, _ask(lambda: client.task(task)))
    _ask(lambda: e.client.deliver(value, disclosure_receipt=receipt))
    _until(lambda: client.task(task)["lifecycle"] != "open", "the task did not end")
    ended = _ask(lambda: client.task(task))
    assert ended["lifecycle"] == "completed", ended
    return Finished(message, permission, request, task)


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_accounting": True,
            "capture_provider_approval": True,
            "capture_provider_backup": True,
            # Each open intent of the two lost agents keeps the space for its end.
            "custody_bytes": 256 * 1024**2,
        }
    ],
    indirect=True,
)
def test_a_rebuilt_provider_does_new_work_for_another_agent(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None and e.provider_archive is not None
    _, exporter = e.provider_archive
    settings, registration = install_worker(e, "echo")
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    owner = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        old = _task(e, owner)
        e.operator.dispose()
        with _lost_and_rebuilt(e, journal, settings, exporter, e.container, tmp_path) as (
            rebuilt,
            principals,
        ):
            # All work of one goal stays together, so the new work has a goal of its own.
            _next_goal(e)
            new = _prove_new_work(rebuilt, owner, principals, old, registration)
            _next_goal(e)
            # The new computer is lost too. Its baseline is the one that opened its epoch.
            second = tmp_path / "second"
            second.mkdir(mode=0o700)
            with _lost_and_rebuilt(
                e, journal, rebuilt.settings, rebuilt.exporter, rebuilt.container, second, rebuilt
            ) as (again, principals):
                # No proof of each row exists for work that ended after the last baseline.
                # The number of open intents depends on the moment of the loss.
                assert again.held.pop("intent:unknown", 0) <= 3
                assert again.held == {
                    "change:not_restored": 3,
                    "inbox:incomplete": 2,
                    "work_requests:incomplete": 1,
                    "worker_jobs:incomplete": 1,
                }
                again.allow(principals)
                again.start(again.settings)
                _prove_history(e, owner, old)
                assert again.removals() == 0
                _open_provider(again, registration, "3")
                # That work is not repeated, and its identities are never used again.
                with pytest.raises(ServiceFault, match="^not_found$"):
                    _ask(lambda: owner.task(new.task))
                assert all(again.is_held(identity) for identity in (new.task, new.request))
                assert not again.is_held(old.task)
                with pytest.raises(ServiceFault, match="^not_found$"):
                    _ask(lambda: e.client.deliver(new.message, disclosure_receipt=new.permission))
                last = _task(e, owner)
                assert owner.result(last.task) == b'{"message":"hello"}'
    finally:
        owner.close()


@pytest.mark.parametrize("authority_environment", ["restored_root"], indirect=True)
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_root": True,
            "capture_root_action": True,
            "custody_bytes": 64 * 1024**2,
        }
    ],
    indirect=True,
)
def test_a_rebuilt_root_starts_a_new_goal_and_gives_work_to_another_agent(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture, journal, settings = base.fixture, e.recovery_journal, e.root_settings
    assert journal is not None
    goals = _goal_owner(e)
    # One goal is closed. The other one has a request that another agent accepted.
    request = _setup(e)
    accepted = requester_call(fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    done = _submit(goals, e.disclosure.case[5]["goalTypeRef"])
    cancelled = _ask(lambda: goals.change(done, 1, command="cancel", command_id=uuid4()))
    assert cancelled["lifecycle"] == "cancelled", cancelled
    with base.operator.begin() as connection:
        active = connection.execute(
            text(
                "SELECT a.record->'definitionRef' FROM control.activation_slots s "
                "JOIN control.definition_activations a USING(activation_id) WHERE s.slot='policy'"
            )
        ).scalar_one()
    policy = e.disclosure.policies.read(active)["body"]

    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = settings.database.model_copy(
        update={"role": "root_exporter_" + uuid4().hex[:8], "password_file": str(password)}
    )
    provision_backup_exporter(
        fixture.operator_settings().model_copy(update={"name": settings.database.name}), exporter
    )
    base.operator.dispose()
    # The other fixtures must not clean up in the database that is lost here.
    fixture._database_volume_destroyed = True  # type: ignore[attr-defined]
    try:
        with _lost_and_rebuilt(
            e, journal, settings, exporter, base.service_container, tmp_path
        ) as (rebuilt, principals):
            # The goal with accepted work, and an older open goal, stay out of the new database.
            assert rebuilt.held == {
                "goals:open": 2,
                "goal_work:open": 1,
                "request_allocations:open": 1,
                "work_attempts:open": 1,
            }
            rebuilt.allow(principals)
            rebuilt.start(rebuilt.settings)
            base.service_container = rebuilt.container
            _prove_new_goal(rebuilt, goals, policy, request, done)
    finally:
        goals.close()


def _goal_owner(e: WorkEnvironment) -> GoalClient:
    """Give the owner of the root one more signed-in client that manages goals."""
    base = e.disclosure.case[0]
    scopes = ("owner:records:read", "owner:goal:manage", "owner:task:manage")
    credentials, subject = session(e.disclosure, HUMAN_AUDIENCE, scopes)
    with base.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals VALUES (:id,:issuer,:subject,:client,"
                "'owner_service',:scopes,true,:owner,:agent,:network)"
            ),
            {
                "id": uuid4(),
                "issuer": base.fixture.issuer,
                "subject": subject,
                "client": credentials.client_id,
                "scopes": list(scopes),
                "owner": UUID(base.agent_settings.owner_id),
                "agent": UUID(base.agent_settings.instance_id),
                "network": UUID(base.agent_settings.network_id),
            },
        )
    return GoalClient(
        base.agent_settings.control_origin,
        UUID(base.agent_settings.instance_id),
        credentials,
        tls=base.fixture.tls,
    )


def _submit(goals: GoalClient, kind: dict[str, str], goal: UUID | None = None) -> UUID:
    goal = goal or uuid4()
    body = {
        "commandId": str(uuid4()),
        "goalId": str(goal),
        "goalTypeRef": kind,
        "requestLimit": 5,
    }
    _ask(lambda: goals.submit(body))
    return goal


def _prove_new_goal(
    rebuilt: Rebuilt,
    goals: GoalClient,
    policy: dict[str, Any],
    old: dict[str, Any],
    done: UUID,
) -> None:
    e = rebuilt.e
    base, _, owner, _, _, old_goal = e.disclosure.case
    assert _ask(lambda: goals.read(done))["lifecycle"] == "cancelled"
    held = UUID(old_goal["goalRef"]["goalId"])
    with pytest.raises(ServiceFault, match="^not_found$"):
        _ask(lambda: goals.read(held))

    # The owner gives a new policy, new limits and a new type of goal.
    assert "error" not in rebuilt.enable("configure")
    policies = e.disclosure.policies
    limits = reference_limits() | {
        "name": "after-" + uuid4().hex,
        "acceptanceSeconds": 60,
        "inputDeliverySeconds": 90,
        "completionSeconds": 180,
        "plannerSeconds": 2,
    }
    kind: dict[str, Any] = {
        "definitionRef": {"name": "after-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "kind": "finite",
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [{"name": "check", "version": "1", "sha256": "a" * 64}],
    }
    kind["definitionRef"] = definition_reference(kind)
    for name, body in (
        (
            "policy",
            policy | {"name": "after-" + uuid4().hex, "rules": [*policy["rules"], _ACTION_RULE]},
        ),
        ("limits", limits),
        ("goal_type", kind),
    ):
        policies.register(name, body, command_id=uuid4())
        rebuilt.activate(policies, name, definition_reference(body))
    with pytest.raises(ServiceFault, match="^conflict$"):
        _submit(goals, kind["definitionRef"])

    opened = rebuilt.enable("goals")
    assert "error" not in opened, opened
    # The identity of the held goal is never used again.
    with pytest.raises(ServiceFault, match="^conflict$"):
        _submit(goals, kind["definitionRef"], held)
    goal = _submit(goals, kind["definitionRef"])
    assert _ask(lambda: goals.read(goal))["lifecycle"] not in {"cancelled", "failed"}

    # Work for another agent needs the four other classes.
    def give() -> dict[str, Any]:
        now, content = datetime.now(UTC), str(uuid4())
        registered = requester_call(
            rebuilt.fixture,
            rebuilt.container,
            {
                "operation": "register",
                "principalId": str(owner.principal_id),
                "contentId": content,
                "deleteBy": (now + timedelta(minutes=5)).isoformat(),
                "body": {
                    "decisionMetadata": {"format": "json", "size": 10},
                    "inputDelivery": {"mode": "deferred", "inputRequired": True},
                    "constraints": {},
                },
            },
        )
        assert registered == {"registered": True, "contentId": content}, registered
        return requester_call(
            rebuilt.fixture,
            rebuilt.container,
            old
            | {
                "contentId": content,
                "scopeId": str(uuid4()),
                "operationId": str(uuid4()),
                "goalId": str(goal),
                "startedAt": now.isoformat(),
                "acceptBy": (now + timedelta(seconds=60)).isoformat(),
                "inputDueBy": (now + timedelta(seconds=90)).isoformat(),
                "completeBy": (now + timedelta(seconds=180)).isoformat(),
            },
        )

    early = give()
    assert early == {"error": "conflict", "status": 409}, early
    for name in ("exchange", "execute", "disclose", "delegate"):
        opened = rebuilt.enable(name)
        assert "error" not in opened, (name, opened)
    accepted = give()
    assert accepted.get("state") == "accepted", accepted
    # The goal shows the work, and the history of the lost agent stays.
    assert _ask(lambda: goals.read(goal))["workBudget"]["requestsUsed"] == 1
    assert _ask(lambda: goals.read(done))["lifecycle"] == "cancelled"
    _prove_outside_action(rebuilt)
    # A class ends when the owner replaces the policy for which the operator opened it.
    replaced = policy | {"name": "after-" + uuid4().hex}
    policies.register("policy", replaced, command_id=uuid4())
    rebuilt.activate(policies, "policy", definition_reference(replaced))
    _until(lambda: rebuilt.opened() == {"configure"}, "a class outlived its policy", 60)
    with pytest.raises(ServiceFault, match="^conflict$"):
        _submit(goals, kind["definitionRef"])
    opened = rebuilt.enable("goals")
    assert "error" not in opened, opened
    # Without the record-keeper no class opens, and each open class ends.
    rebuilt.journal.stop_custodian()
    assert "error" in rebuilt.enable("exchange")
    _until(lambda: rebuilt.opened() == set(), "a class outlived the record-keeper", 120)
    # Its return opens nothing: the operator must examine and open each class again.
    rebuilt.journal.start_custodian()
    time.sleep(20)
    assert rebuilt.opened() == set()
    opened = rebuilt.enable("configure")
    assert "error" not in opened, opened


def _prove_outside_action(rebuilt: Rebuilt) -> None:
    """Send one real action to another server, only while the class for it is open."""
    base, _, owner, _, _, _ = rebuilt.e.disclosure.case
    settings, journal = rebuilt.settings, rebuilt.journal
    directory = rebuilt.directory / "ledger"
    directory.mkdir(mode=0o700)
    profile = "/producer/profile.json"
    captured = settings.model_copy(
        update={
            "recovery_authority_journal_profile": profile,
            "recovery_accounting_journal_profile": profile,
            "recovery_action_journal_profile": profile,
        }
    )
    with EffectLedger(directory) as ledger:
        manifest = OperationManifest(
            name="effect-ledger",
            version="1",
            origin=ledger.origin,
            method="POST",
            path_families=("/effects/",),
            input_schema={"type": "object"},
            output_schema={"type": "object"},
            secret_handle="ledger",  # noqa: S106 -- public handle, not a credential value.
            retry_safety="no_automatic_repeat",
            private_addresses=("127.0.0.1", "::1"),
        ).model_dump(mode="json")
        content = requester_call(
            rebuilt.fixture,
            rebuilt.container,
            {
                "operation": "register",
                "principalId": str(owner.principal_id),
                "contentId": str(uuid4()),
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
                "body": {"amount": 1},
                "disclosureMetadata": True,
            },
        )
        parameters = {
            "ownerAgentId": settings.instance_id,
            "artifactId": content["contentId"],
            "sha256": content["originRef"]["sha256"],
        }
        worker = uuid4().hex
        rebuilt.install_job(worker, definition_reference(manifest), parameters)
        request = {
            "session": worker,
            "actionKey": uuid4().hex,
            "adapterRef": definition_reference(manifest),
            "parametersRef": parameters,
            "peerAgentId": base.fixture.second_agent_id,
            "captureActionChanges": True,
            "captureAccounting": True,
        }
        authority = "".join(
            ssl.DER_cert_to_PEM_cert(each) for each in ledger.tls.get_ca_certs(binary_form=True)
        )
        with (
            source_profile(journal, captured) as source,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=rebuilt.fixture.directory / "tls.crt",
            ) as network,
            source_action_transport(journal, manifest, authority) as transport,
        ):

            def act(**changes: Any) -> dict[str, Any]:
                return action_as_producer(journal, source, network, transport, request | changes)

            refused = {"error": "restored_operation_not_enabled", "status": 409}
            assert act() == refused
            opened = rebuilt.enable("external")
            assert "error" not in opened, opened
            sent = act()
            # An answer of the other server is no proof of the effect, so it stays uncertain.
            assert sent.get("state") == "uncertain", sent
            assert sent["receipt"]["outcome"] == "succeeded"
            # A repeat gives the first answer and sends nothing.
            assert act() == sent
            closed = rebuilt.command(
                *("disable", "--database", settings.database.name, "--class", "external")
            )
            assert "error" not in closed, closed
            assert act(actionKey=uuid4().hex) == refused
            assert ledger.effects == [{"amount": 1}]


@contextmanager
def _lost_and_rebuilt(
    e: WorkEnvironment,
    journal: RecoveryJournalFixture,
    settings: ServiceSettings,
    exporter: DatabaseSettings,
    container: str,
    directory: Path,
    earlier: Rebuilt | None = None,
) -> Iterator[tuple[Rebuilt, list[UUID]]]:
    """Archive one agent, destroy its database, and build it again on a new computer."""
    fixture = e.disclosure.case[0].fixture
    operator = fixture.operator_settings() if earlier is None else earlier.operator
    source = create_engine(
        operator.model_copy(update={"name": settings.database.name}).url(), hide_parameters=True
    )
    with source.begin() as connection:
        principals = list(
            connection.execute(
                text("SELECT principal_id FROM control.principals WHERE enabled")
            ).scalars()
        )
    source.dispose()
    public = directory / "producer.json"
    write_private(public, read_client_profile(journal, "producer").model_dump_json())
    archive = create_snapshot_archive(
        settings, exporter, directory / "archive", journal_profile=public
    )
    fixture.docker("stop", "--time", "1", container)

    if earlier is None:
        people = _planned_baseline(journal, operator, exporter, directory)
        fixture.forget_database(settings.database.name)
    else:
        people = earlier.people
        earlier.target.forget_database(settings.database.name)

    # Lose the database of this agent only: the other agent and the network stay.
    admin = create_engine(operator.url(), isolation_level="AUTOCOMMIT", hide_parameters=True)
    with admin.connect() as connection:
        name = connection.dialect.identifier_preparer.quote(settings.database.name)
        connection.exec_driver_sql(f"DROP DATABASE {name} WITH (FORCE)")
    admin.dispose()

    target = RestoreDrillDatabase.start()
    assert isinstance(target, RestoreDrillDatabase)
    try:
        fresh = directory / "fresh"
        restore = restore_snapshot_target(target, archive, fresh)
        with overlay_client(journal, restore, fresh) as client:
            projected = client.snapshot()
            assert "error" not in projected, projected
        with successor_database(target.operator_settings(), fresh, settings) as (new, _):
            rebuilt = _rebuild(e, journal, target, restore, new, people, fresh)
            try:
                yield rebuilt, principals
            finally:
                if rebuilt.container:
                    rebuilt.stop()
    finally:
        target.close()


def _planned_baseline(
    journal: RecoveryJournalFixture,
    operator: DatabaseSettings,
    exporter: DatabaseSettings,
    directory: Path,
) -> dict[str, ClientProfile]:
    """Take the planned baseline of the lost agent, and register the two operators."""
    captures = directory / "baseline"
    captures.mkdir(mode=0o700)
    captured = capture_fenced_baseline(
        operator=operator,
        exporter=exporter,
        authority=AuthorityRef(kind="agent", id=journal.authority_id),
        checkpoint=_checkpoint(journal),
        directory=captures,
        enrollment_id=uuid4(),
    )
    journal.stop_custodian()
    install_captured_baseline(journal, captured)
    people = _register_operators(journal)
    grant_reader_scopes(journal)
    journal.start_custodian()
    return people


def _rebuild(
    e: WorkEnvironment,
    journal: RecoveryJournalFixture,
    target: RestoreDrillDatabase,
    restore: Any,
    settings: ServiceSettings,
    people: dict[str, ClientProfile],
    directory: Path,
) -> Rebuilt:
    """Run prepare, link and activate as an operator, with new keys for every producer."""
    operator = target.operator_settings()
    options = [
        *("--config", write_settings(directory / "restore.toml", restore)),
        *("--service", write_settings(directory / "service.toml", settings)),
        *("--operator", write_settings(directory / "operator.toml", operator)),
        *("--reader", directory / "reader.json"),
    ]
    report = _command(journal, "prepare", *options)
    assert "error" not in report, report

    password = directory / "successor-exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = settings.database.model_copy(
        update={"role": "successor_exporter", "password_file": str(password)}
    )
    name = settings.database.name
    provision_backup_exporter(operator.model_copy(update={"name": name}), exporter)
    captures = directory / "successor-baseline"
    captures.mkdir(mode=0o700)
    captured = capture_fenced_baseline(
        operator=operator,
        exporter=exporter,
        authority=AuthorityRef(kind="agent", id=journal.authority_id),
        checkpoint=_checkpoint(journal),
        directory=captures,
        enrollment_id=uuid4(),
    )
    journal.stop_custodian()
    install_captured_baseline(journal, captured, register=False)
    journal.start_custodian()
    protected = directory / "commands"
    protected.mkdir(mode=0o700)
    present = read_client_profile(journal, "producer")
    profile, replaced = new_producer_key(journal, present, f"journal-producer-{present.epoch + 1}")
    profiles = {"journal": profile}
    keys = [
        {
            "oldKeyId": replaced.old_key_id,
            "keyId": replaced.key_id,
            "publicKey": replaced.public_key,
            "uid": replaced.uid,
        }
    ]
    for number, (role, person) in enumerate(people.items()):
        key = Ed25519PrivateKey.generate()
        profiles[role] = person.model_copy(
            update={"keyId": f"{person.keyId[:-1]}{present.epoch + 1}"}
        )
        keys.append(
            {
                "oldKeyId": person.keyId,
                "keyId": profiles[role].keyId,
                "publicKey": _public(key),
                "uid": 10011 + number,
            }
        )
    files: dict[str, Any] = {
        "registry": journal.read_registry(),
        "reader": read_client_profile(journal, "reader").model_dump(mode="json"),
        "keys": {"version": 1, "keys": keys},
    }
    common = [
        *("--operator", directory / "operator.toml", "--database", name),
        *("--baseline", captured.path, "--reader", protected / "reader.json"),
    ]
    for role, value in profiles.items():
        files[role] = value.model_dump(mode="json")
        common += [f"--{role.replace('_', '-')}-profile", protected / f"{role}.json"]
    for file, content in files.items():
        write_private(protected / f"{file}.json", json.dumps(content))
    linked = _command(
        journal,
        *("link", *common, "--registry", protected / "registry.json"),
        *("--keys", protected / "keys.json", "--output", protected / "next"),
        *("--confirm-restore-id", report["restoreId"]),
    )
    assert linked.get("coveredScopes") == sorted(get_args(Scope)), linked
    journal.replace_registry(json.loads((protected / "next" / "registry.json").read_text()))
    link_client_profiles(journal, captured)
    done = _command(
        journal,
        *("activate", *common, "--registry", protected / "next" / "registry.json"),
        *("--runtime-role", settings.database.role, "--output", protected / "profiles"),
    )
    assert "error" not in done, done
    write_producer_files(
        journal, {"profile.json": (protected / "profiles" / "journal.json").read_text()}
    )
    target._start_disk_monitor(operator.model_copy(update={"name": name}))
    rebuilt = Rebuilt(e, journal, settings, operator, directory)
    rebuilt.held = report["heldReasons"]
    rebuilt.target, rebuilt.exporter = target, exporter
    rebuilt.people = {role: value for role, value in profiles.items() if role != "journal"}
    return rebuilt


def _prove_new_work(
    rebuilt: Rebuilt,
    owner: WorkerClient,
    principals: list[UUID],
    old: Finished,
    old_worker: dict[str, Any],
) -> Finished:
    e = rebuilt.e
    assert rebuilt.held == {}
    # The size of the copied proofs is known, or their clean-up would stop each sign-in.
    copied, counted = rebuilt.proof_bytes()
    assert copied == counted > 0
    rebuilt.allow(principals)
    rebuilt.start(rebuilt.settings)
    # Both agents read the finished work with no class open. Its bodies are not in a backup.
    # So the clean-up has nothing to remove for the copied records.
    assert rebuilt.removals() == 0
    _prove_history(e, owner, old)
    _open_provider(rebuilt, old_worker, "2")
    new = _task(e, owner)
    assert owner.result(new.task) == b'{"message":"hello"}'

    # A restart keeps the open classes and both histories.
    rebuilt.stop()
    rebuilt.start(rebuilt.settings)
    assert rebuilt.opened() == {"configure", "goals", "exchange", "execute"}
    assert _ask(lambda: owner.task(new.task))["lifecycle"] == "completed"
    _prove_history(e, owner, old)

    # The operator closes one class: each class that needs it closes too, and new work stops.
    closed = rebuilt.command(
        "disable", "--database", rebuilt.settings.database.name, "--class", "goals"
    )
    assert "error" not in closed, closed
    assert rebuilt.opened() == {"configure"}
    with pytest.raises(ServiceFault, match="^conflict$"):
        request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    assert _ask(lambda: owner.task(new.task))["lifecycle"] == "completed"
    return new


def _open_provider(rebuilt: Rebuilt, old_worker: dict[str, Any], version: str) -> dict[str, Any]:
    """Give new definitions as the owner, and open each class that a provider needs."""
    e = rebuilt.e
    assert rebuilt.opened() == set()
    refused = rebuilt.enable("goals")
    assert refused["code"] == 5, refused
    opened = rebuilt.enable("configure")
    assert "error" not in opened, opened

    # The owner gives new rules and a new worker version. A copied activation is history.
    with pytest.raises(ServiceFault, match="^not_found$"):
        e.policies.register("custom_handler", old_worker, command_id=uuid4())
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy.update(
        ownerId=e.settings.owner_id, agentId=e.settings.instance_id, name="after-" + uuid4().hex
    )
    policy["rules"] = [
        {
            "ruleId": "accept-echo",
            "operations": ["work.accept"],
            "when": {
                "fact": "/contract/name",
                "op": "eq",
                "valueType": "string",
                "value": e.contract.publication()["contractRef"]["name"],
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    e.policies.register("policy", policy, command_id=uuid4())
    rebuilt.activate(e.policies, "policy", definition_reference(policy))
    # The lost agent had its own limits. No work starts before the owner gives new ones.
    assert "restored_limits_not_active" in rebuilt.enable("goals")["error"]
    limits = reference_limits()
    limits.update(
        name="after-" + uuid4().hex,
        acceptanceSeconds=60,
        inputDeliverySeconds=90,
        completionSeconds=180,
    )
    e.policies.register("limits", limits, command_id=uuid4())
    rebuilt.activate(e.policies, "limits", definition_reference(limits))
    settings, worker = install_worker(e, "echo", version=version)
    rebuilt.activate(e.policies, "custom_handler", worker["handlerRef"])
    rebuilt.stop()
    rebuilt.start(rebuilt.settings.model_copy(update={"worker_catalog": settings.worker_catalog}))
    assert rebuilt.opened() == {"configure"}

    # Each class opens only after the class that it needs.
    for name in ("exchange", "execute"):
        assert rebuilt.enable(name)["code"] == 5
    with pytest.raises(ServiceFault, match="conflict"):
        request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    for name in ("goals", "exchange", "execute"):
        opened = rebuilt.enable(name)
        assert "error" not in opened, (name, opened)
    return worker


def _prove_history(e: WorkEnvironment, owner: WorkerClient, old: Finished) -> None:
    """Read each record of the finished work, and repeat its message without a new effect."""
    for view in (_ask(lambda: owner.task(old.task)), _ask(lambda: e.client.task(old.task))):
        assert view["lifecycle"] == "completed"
        assert view["resultValidation"] == {"state": "unverified", "reason": "restored"}
    assert _ask(lambda: e.client.request(old.request))["decision"] == "accepted"
    first = _ask(lambda: e.client.receipt(UUID(old.message["messageId"])))
    assert first == _ask(lambda: e.client.deliver(old.message, disclosure_receipt=old.permission))
    assert _ask(lambda: owner.scheduling(old.task))["ready"] is False
    assert _ask(lambda: owner.children(old.task))["children"] == []
    with pytest.raises(ServiceFault, match="^content_expired$"):
        _ask(lambda: owner.result(old.task))
