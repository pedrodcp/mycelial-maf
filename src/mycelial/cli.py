"""Expose build identity and human authentication without deferred management routes."""

from __future__ import annotations

import argparse
import json
import os
import ssl
import sys
from importlib.metadata import version
from pathlib import Path
from uuid import UUID

from mycelial.identity import IdentityDenied, TrustedIssuerKeys
from mycelial.identity.browser import browser_login
from mycelial.identity.configuration import load_management_profile
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityUnavailable
from mycelial.identity.storage import EphemeralCredentials, NativeCredentials
from mycelial.services import (
    approval_cli,
    artifact_cli,
    backup_cli,
    epoch_cli,
    goal_cli,
    knowledge_cli,
    network_cli,
    performance_cli,
    policy_cli,
    restore_cli,
    retention_cli,
    upgrade_cli,
    validation_cli,
    worker_cli,
)
from mycelial.services.approval_client import ApprovalClient
from mycelial.services.artifact_client import ArtifactClient
from mycelial.services.client import DiagnosticsClient
from mycelial.services.database import migrate
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.goal_client import GoalClient
from mycelial.services.knowledge_client import KnowledgeClient
from mycelial.services.performance_client import PerformanceClient
from mycelial.services.policy_client import PolicyClient
from mycelial.services.retention_client import RetentionClient
from mycelial.services.server import serve
from mycelial.services.settings import (
    ServiceFault,
    _read_file,
    load_database_settings,
    load_settings,
)
from mycelial.services.validation_client import ValidationClient
from mycelial.services.wire import PageRequest
from mycelial.services.worker_client import WorkerClient


def main() -> int:
    """Run browser login, session refresh validation or logout without printing secrets."""
    parser = argparse.ArgumentParser(prog="mycelial", description="Mycelial management CLI")
    parser.add_argument(
        "--version", action="version", version=f"mycelial {version('mycelial-maf')}"
    )
    commands = parser.add_subparsers(dest="command")
    auth = commands.add_parser("auth", help="Sign in through the configured identity provider")
    operations = auth.add_subparsers(dest="operation", required=True)
    for name in ("login", "refresh", "logout"):
        operation = operations.add_parser(name)
        operation.add_argument(
            "--profile",
            type=Path,
            required=True,
            help="Operator-provisioned public identity profile",
        )
        operation.add_argument(
            "--ca-file", type=Path, help="Explicit private issuer CA certificate"
        )
        if name == "login":
            operation.add_argument(
                "--ephemeral",
                action="store_true",
                help="Verify a memory-only session, discarded when this command exits",
            )
    server = commands.add_parser(
        "serve", help="Start one configured TLS service; never auto-migrate"
    )
    server.add_argument("--config", type=Path, required=True)
    database = commands.add_parser("database", help="Explicit operator-only database tasks")
    database_commands = database.add_subparsers(dest="operation", required=True)
    migration = database_commands.add_parser("migrate")
    migration.add_argument("--migrator", type=Path, required=True)
    diagnostics = commands.add_parser(
        "diagnostics", help="Inspect an authorised agent's safe state"
    )
    diagnostics.add_argument("--profile", type=Path, required=True)
    diagnostics.add_argument("--url", required=True)
    diagnostics.add_argument("--agent-id", type=UUID, required=True)
    diagnostics.add_argument("--ca-file", type=Path)
    diagnostics.add_argument("--json", action="store_true")
    diagnostics.add_argument("--ephemeral", action="store_true")
    for name in ("event", "receipt"):
        delivery = commands.add_parser(
            name,
            help="Publish an owner event" if name == "event" else "Read a durable peer receipt",
        )
        delivery.add_argument("--profile", type=Path, required=True)
        delivery.add_argument("--url", required=True)
        delivery.add_argument("--agent-id", type=UUID, required=True)
        delivery.add_argument("--ca-file", type=Path)
        delivery.add_argument("--json", action="store_true")
        delivery.add_argument("--ephemeral", action="store_true")
        if name == "event":
            delivery.add_argument("--submission", type=Path, required=True)
        else:
            delivery.add_argument("--command-id", type=UUID, required=True)
    network_cli.register(commands)
    policy_cli.register(commands)
    approval_cli.register(commands)
    goal_cli.register(commands)
    knowledge_cli.register(commands)
    performance_cli.register(commands)
    validation_cli.register(commands)
    retention_cli.register(commands)
    worker_cli.register(commands)
    artifact_cli.register(commands)
    backup_cli.register(commands)
    upgrade_cli.register(commands)
    epoch_cli.register(commands)
    restore_cli.register(commands)
    args = parser.parse_args()
    if args.command is None:
        parser.print_help()
        return 0
    if args.command in {"network", "membership", "capability"}:
        return network_cli.execute(args)
    if args.command == "backup":
        return backup_cli.execute(args)
    if args.command == "epoch":
        return epoch_cli.execute(args)
    if args.command == "restore":
        return restore_cli.execute(args)
    if args.command == "upgrade":
        return upgrade_cli.execute(args)
    if args.command in {"serve", "database"}:
        try:
            if args.command == "serve":
                serve(load_settings(args.config))
            else:
                migrate(load_database_settings(args.migrator))
                print("Schema migration complete.")
            return 0
        except ServiceFault as error:
            print(f"Service operation failed: {error.code}.", file=sys.stderr)
            return 7
        except KeyboardInterrupt:
            return 130
    keys = None
    login = None
    credentials = None
    try:
        profile = load_management_profile(args.profile)
        tls = ssl.create_default_context(cafile=args.ca_file)
        credentials = (
            EphemeralCredentials()
            if getattr(args, "ephemeral", False)
            else NativeCredentials(profile.binding)
        )
        keys = TrustedIssuerKeys(profile.issuer, tls=tls)
        login = HumanLogin(profile, keys, credentials, tls=tls)
        if args.command == "task":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            worker_client = WorkerClient(args.url, args.agent_id, login, tls=tls)
            try:
                if args.operation in {
                    "list",
                    "show",
                    "scheduling",
                    "capacity",
                    "cancel",
                    "recovery",
                    "children",
                }:
                    if args.operation == "show":
                        view = worker_client.task(args.task_id)
                    elif args.operation == "list":
                        view = worker_client.tasks(PageRequest(args.limit, args.cursor))
                    elif args.operation == "scheduling":
                        view = worker_client.scheduling(args.task_id)
                    elif args.operation == "children":
                        view = worker_client.children(
                            args.task_id, cursor=args.cursor, limit=args.limit
                        )
                    elif args.operation == "recovery":
                        view = worker_client.recovery(args.task_id)
                    elif args.operation == "cancel":
                        view = worker_client.cancel(
                            args.task_id,
                            args.expected_revision,
                            command_id=args.command_id,
                            reason=args.reason,
                        )
                    else:
                        view = worker_client.capacity()
                    print(
                        json.dumps(
                            view,
                            sort_keys=True,
                            indent=None if args.json else 2,
                        )
                    )
                else:
                    content = worker_client.result(args.task_id)
                    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    with os.fdopen(descriptor, "wb") as output:
                        output.write(content)
                    print("Result saved.")
            finally:
                worker_client.close()
        elif args.command == "definition":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            policy_client = PolicyClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = policy_cli.execute(args, policy_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                policy_client.close()
        elif args.command == "artifact":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            artifact_client = ArtifactClient(args.url, args.agent_id, login, tls=tls)
            policy_client = PolicyClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = artifact_cli.execute_remote(args, artifact_client, policy_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                policy_client.close()
                artifact_client.close()
        elif args.command == "performance":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            performance_client = PerformanceClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = performance_cli.execute(args, performance_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                performance_client.close()
        elif args.command == "knowledge":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            knowledge_client = KnowledgeClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = knowledge_cli.execute(args, knowledge_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                knowledge_client.close()
        elif args.command == "retention":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            retention_client = RetentionClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = retention_cli.execute(args, retention_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                retention_client.close()
        elif args.command == "validation":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            validation_client = ValidationClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = validation_cli.execute(args, validation_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                validation_client.close()
        elif args.command == "goal":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            goal_client = GoalClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = goal_cli.execute(args, goal_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                goal_client.close()
        elif args.command == "approval":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            approval_client = ApprovalClient(args.url, args.agent_id, login, tls=tls)
            try:
                value = approval_cli.execute(args, approval_client)
                print(json.dumps(value, sort_keys=True, indent=None if args.json else 2))
            finally:
                approval_client.close()
        elif args.command in {"event", "receipt"}:
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            delivery_client = DeliveryClient(args.url, args.agent_id, login, tls=tls)
            try:
                delivery_record = (
                    delivery_client.publish_event(
                        _read_file(args.submission, 1048576, private=False)
                    )
                    if args.command == "event"
                    else delivery_client.read_receipt(args.command_id)
                )
                if args.json:
                    print(json.dumps(delivery_record, sort_keys=True))
                else:
                    print(f"Durable receipt: {delivery_record['receiptId']}.")
            finally:
                delivery_client.close()
        elif args.command == "diagnostics":
            if isinstance(credentials, EphemeralCredentials):
                browser_login(login)
            client = DiagnosticsClient(args.url, args.agent_id, login, tls=tls)
            try:
                report = client.read()
                if args.json:
                    print(json.dumps(report.model_dump(mode="json"), sort_keys=True))
                else:
                    print(
                        f"{report.agentId}: {report.state}; "
                        f"schema {report.schemaRevision}; profile {report.profile}"
                    )
            finally:
                client.close()
        elif args.operation == "login":
            browser_login(login)
            if isinstance(credentials, EphemeralCredentials):
                print("Authenticated. The ephemeral session ends when this command exits.")
            else:
                print("Authenticated. Refresh material is stored in native credential storage.")
        elif args.operation == "refresh":
            login.refresh()
            print("Session refreshed and validated.")
        else:
            result = login.logout()
            print(f"Local session removed: {result}.")
            if result == "remote_revocation_uncertain":
                return 1
        return 0
    except ServiceFault as error:
        print(f"Service operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 401: 3, 403: 3, 404: 4, 409: 5, 410: 6, 429: 7, 503: 7}.get(error.status, 1)
    except IdentityUnavailable:
        print("Authentication dependency unavailable.", file=sys.stderr)
        return 7
    except IdentityDenied as error:
        print(f"Authentication failed: {error}.", file=sys.stderr)
        return 1 if str(error) == "invalid_management_configuration" else 3
    except OSError, ValueError:
        print("Authentication failed: invalid_local_authentication_configuration.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Authentication cancelled.", file=sys.stderr)
        return 130
    finally:
        if login is not None:
            login.close()
        elif isinstance(credentials, NativeCredentials):
            credentials.close()
        if keys is not None:
            keys.close()
