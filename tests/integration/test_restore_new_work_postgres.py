"""Lose a working agent, rebuild it, and let it do new work one class at a time."""

from __future__ import annotations

import base64
import json
import os
import platform
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, get_args
from uuid import UUID, uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import create_engine, text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, ClientProfile, Scope
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_restore_epoch_postgres import _checkpoint, _command
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tests.integration.test_workers_postgres import install_worker
from tools.identity_fixture import write_private
from tools.recovery_baseline_fixture import (
    grant_reader_scopes,
    install_captured_baseline,
    link_client_profiles,
    read_client_profile,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import PRODUCER_UID, RecoveryJournalFixture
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
        self.directory = directory
        self.fixture = e.disclosure.case[0].fixture

    def start(self, settings: ServiceSettings) -> None:
        self.settings = settings
        self.e.container = start_service(
            self.fixture,
            settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            recovery_journal=self.journal,
            authority_journal=self.journal,
            accounting_journal=self.journal,
            action_journal=self.journal,
        )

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
                *("--volumes-from", f"{self.e.container}:ro", "--volume", f"{volume}:/source:ro"),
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
    target = None
    try:
        old = _task(e, owner)
        with e.operator.begin() as connection:
            principals = (
                connection.execute(
                    text("SELECT principal_id FROM control.principals WHERE enabled")
                )
                .scalars()
                .all()
            )
        public = tmp_path / "producer.json"
        write_private(public, read_client_profile(journal, "producer").model_dump_json())
        archive = create_snapshot_archive(
            settings, exporter, tmp_path / "archive", journal_profile=public
        )
        fixture.docker("stop", "--time", "1", e.container)

        # The planned baseline of the lost agent, and the operators of the new one.
        directory = tmp_path / "baseline"
        directory.mkdir(mode=0o700)
        captured = capture_fenced_baseline(
            operator=fixture.operator_settings(),
            exporter=exporter,
            authority=AuthorityRef(kind="agent", id=journal.authority_id),
            checkpoint=_checkpoint(journal),
            directory=directory,
            enrollment_id=uuid4(),
        )
        journal.stop_custodian()
        install_captured_baseline(journal, captured)
        people = _register_operators(journal)
        grant_reader_scopes(journal)
        journal.start_custodian()

        # Lose the database of this agent only: the other agent and the network stay.
        e.operator.dispose()
        admin = create_engine(
            fixture.operator_settings().url(), isolation_level="AUTOCOMMIT", hide_parameters=True
        )
        with admin.connect() as connection:
            name = connection.dialect.identifier_preparer.quote(settings.database.name)
            connection.exec_driver_sql(f"DROP DATABASE {name} WITH (FORCE)")
        admin.dispose()

        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        fresh = tmp_path / "fresh"
        restore = restore_snapshot_target(target, archive, fresh)
        with overlay_client(journal, restore, fresh) as client:
            projected = client.snapshot()
            assert "error" not in projected, projected
        with successor_database(target.operator_settings(), fresh, settings) as (new, _):
            rebuilt = _rebuild(e, journal, target, restore, new, people, fresh)
            _prove_new_work(rebuilt, owner, principals, old, registration)
    finally:
        owner.close()
        fixture.docker("stop", "--time", "1", e.container)
        if target is not None:
            target.close()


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
    assert report["heldRecords"] == 0, report["heldReasons"]

    from mycelial.services.backup_exporter_operator import provision_backup_exporter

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
    profile, replaced = new_producer_key(
        journal, read_client_profile(journal, "producer"), "journal-producer-2"
    )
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
        profiles[role] = person.model_copy(update={"keyId": person.keyId[:-1] + "2"})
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
    return Rebuilt(e, journal, settings, operator, directory)


def _prove_new_work(
    rebuilt: Rebuilt,
    owner: WorkerClient,
    principals: Any,
    old: Finished,
    old_worker: dict[str, Any],
) -> None:
    e = rebuilt.e
    # The agent does not start while no person can sign in.
    for principal in principals:
        shown = _command(
            rebuilt.journal,
            *("principal", "--operator", rebuilt.directory / "operator.toml"),
            *("--database", rebuilt.settings.database.name, "--principal-id", principal),
        )
        assert shown.get("enabled") is True, shown
    rebuilt.start(rebuilt.settings)
    # Both agents read the finished work with no class open. Its bodies are not in a backup.
    _prove_history(e, owner, old)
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
    _activate(e, "policy", definition_reference(policy))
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
    _activate(e, "limits", definition_reference(limits))
    settings, worker = install_worker(e, "echo", version="2")
    _activate(e, "custom_handler", worker["handlerRef"])
    fixture = rebuilt.fixture
    fixture.docker("stop", "--time", "1", e.container)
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
    new = _task(e, owner)
    assert owner.result(new.task) == b'{"message":"hello"}'

    # A restart keeps the open classes and both histories.
    fixture.docker("stop", "--time", "1", e.container)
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


def _activate(e: WorkEnvironment, kind: str, reference: dict[str, str]) -> None:
    """Activate over the present revision, which the copy keeps."""
    revision = max(
        (
            item["revision"]
            for item in e.policies.activations()["items"]
            if item["kind"] == kind
            and (kind in {"policy", "limits"} or item["definitionRef"]["name"] == reference["name"])
        ),
        default=0,
    )
    e.policies.change(kind, reference, revision, command_id=uuid4())
