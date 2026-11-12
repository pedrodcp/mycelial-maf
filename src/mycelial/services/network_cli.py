"""Expose role-scoped enrollment/discovery commands through the same typed SDK."""

from __future__ import annotations

import argparse
import json
import ssl
import sys
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import rfc8785

from mycelial.capabilities import CapabilityDefinition, ContractReference
from mycelial.identity import (
    IdentityDenied,
    IdentityUnavailable,
    ServiceTokenClient,
    TrustedIssuerKeys,
)
from mycelial.identity.browser import browser_login
from mycelial.identity.configuration import load_management_profile
from mycelial.identity.human import HumanLogin
from mycelial.identity.storage import EphemeralCredentials, NativeCredentials
from mycelial.services.agent_configuration import AgentProfile, load_agent_profile
from mycelial.services.contracts import validate_record
from mycelial.services.network_client import NetworkClient
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import PageRequest, decode_body


def _connection(
    parser: argparse.ArgumentParser, *, actor: Literal["agent", "admin", "both"]
) -> None:
    if actor == "both":
        profiles = parser.add_mutually_exclusive_group(required=True)
        profiles.add_argument("--agent-profile", type=Path)
        profiles.add_argument("--profile", type=Path)
    elif actor == "agent":
        parser.add_argument("--agent-profile", type=Path, required=True)
    else:
        parser.add_argument("--profile", type=Path, required=True)
    if actor != "agent":
        parser.add_argument("--network-id", type=UUID, required=actor == "admin")
        parser.add_argument("--ephemeral", action="store_true")
    parser.add_argument(
        "--url", required=True, help="Configured public or administrator control HTTPS origin"
    )
    parser.add_argument("--ca-file", type=Path)
    parser.add_argument("--json", action="store_true")


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register revision-bound membership lifecycle and exact discovery operations."""
    network = commands.add_parser("network", help="Enrollment, member status and exact discovery")
    operations = network.add_subparsers(dest="operation", required=True)
    enroll = operations.add_parser("enroll")
    _connection(enroll, actor="agent")
    enroll.add_argument("--api-base-uri", required=True)
    enroll.add_argument("--command-id", type=UUID, required=True)
    status = operations.add_parser("status")
    _connection(status, actor="both")
    status.add_argument(
        "--agent-id", type=UUID, action="append", help="Repeat for at most 50 exact IDs"
    )
    status.add_argument("--query-id", type=UUID)
    members = operations.add_parser("members")
    _connection(members, actor="admin")
    members.add_argument("--limit", type=int, default=25)
    members.add_argument("--cursor")
    directory = operations.add_parser("directory")
    _connection(directory, actor="agent")
    directory.add_argument("--limit", type=int, default=25)
    directory.add_argument("--cursor")
    directory.add_argument("--agent-id", type=UUID)
    for selector in ("name", "version", "sha256", "availability"):
        directory.add_argument(f"--{selector}")
    publish = operations.add_parser(
        "publish", help="Publish a complete revision-checked directory record"
    )
    _connection(publish, actor="agent")
    publish.add_argument("--publication", type=Path, required=True)
    membership = commands.add_parser("membership", help="Administrator admission commands")
    membership_ops = membership.add_subparsers(dest="operation", required=True)
    for operation in ("approve", "suspend", "remove"):
        change = membership_ops.add_parser(operation)
        _connection(change, actor="admin")
        change.add_argument("--agent-id", type=UUID, required=True)
        change.add_argument("--expected-revision", type=int, required=True)
        change.add_argument("--reason-code", required=True)
        change.add_argument("--command-id", type=UUID, required=True)
    capability = commands.add_parser(
        "capability", help="Publish or fetch exact declarative contracts"
    )
    capability_ops = capability.add_subparsers(dest="operation", required=True)
    definition = capability_ops.add_parser("publish")
    _connection(definition, actor="agent")
    definition.add_argument("--body", type=Path, required=True)
    definition.add_argument("--command-id", type=UUID, required=True)
    fetch = capability_ops.add_parser("fetch")
    _connection(fetch, actor="agent")
    fetch.add_argument("--provider-agent-id", type=UUID, required=True)
    fetch.add_argument("--name", required=True)
    fetch.add_argument("--version", required=True)
    fetch.add_argument("--sha256", required=True)


def _agent_only(profile: AgentProfile | None) -> AgentProfile:
    if profile is None:
        raise ServiceFault("forbidden", 403)
    return profile


def _operation(
    args: argparse.Namespace, client: NetworkClient, profile: AgentProfile | None
) -> Any:
    if args.command == "membership":
        operation = {"approve": client.approve, "suspend": client.suspend, "remove": client.remove}[
            args.operation
        ]
        return operation(
            args.agent_id, args.expected_revision, args.reason_code, command_id=args.command_id
        )
    if args.command == "capability":
        if args.operation == "publish":
            definition = CapabilityDefinition.from_body(
                _read_file(args.body, 1048576, private=False)
            )
            return client.publish_capability(definition, command_id=args.command_id).publication()
        reference: ContractReference = {
            "providerAgentId": str(args.provider_agent_id),
            "name": args.name,
            "version": args.version,
            "sha256": args.sha256,
        }
        return client.capability(reference).publication()
    if args.operation == "enroll":
        agent = _agent_only(profile)
        return client.enroll(
            agent.agent_id, agent.principal_id, args.api_base_uri, command_id=args.command_id
        )
    if args.operation == "status":
        agents = args.agent_id
        if not agents:
            if profile is None:
                raise ServiceFault("invalid_request", 400)
            agents = [_agent_only(profile).agent_id]
        return client.status(agents, query_id=args.query_id)
    if args.operation == "members":
        return client.members(PageRequest(args.limit, args.cursor))
    if args.operation == "directory":
        filters = DirectoryFilters(
            args.agent_id, args.name, args.version, args.sha256, args.availability
        )
        return client.directory(PageRequest(args.limit, args.cursor), filters)
    publication = decode_body(_read_file(args.publication, 65536, private=False))
    validate_record("DirectoryPublication", publication)
    agent = _agent_only(profile)
    if publication["networkId"] != str(agent.network_id) or publication["agentId"] != str(
        agent.agent_id
    ):
        raise ServiceFault("invalid_request", 400)
    return client.publish_endpoint(
        agent.agent_id,
        publication["apiBaseUri"],
        publication["capabilityRefs"],
        publication["expectedRevision"],
        availability=publication["availability"],
        reported_at=publication["reportedAt"],
        command_id=UUID(publication["commandId"]),
    )


def execute(args: argparse.Namespace) -> int:
    """Keep credentials private and use standard typed errors/CLI exit classifications."""
    try:
        with ExitStack() as resources:
            tls = ssl.create_default_context(cafile=args.ca_file)
            agent_profile = None
            session: HumanLogin | ServiceTokenClient
            if getattr(args, "agent_profile", None) is not None:
                if getattr(args, "ephemeral", False):
                    raise ServiceFault("invalid_agent_configuration", 400)
                agent_profile = load_agent_profile(args.agent_profile)
                session = agent_profile.token_client(tls)
                resources.callback(session.close)
                network = agent_profile.network_id
            else:
                profile = load_management_profile(args.profile)
                if profile.principal.kind != "network_admin":
                    raise ServiceFault("forbidden", 403)
                if args.network_id is None:
                    raise ServiceFault("invalid_request", 400)
                network = args.network_id
                credentials = (
                    EphemeralCredentials() if args.ephemeral else NativeCredentials(profile.binding)
                )
                if isinstance(credentials, NativeCredentials):
                    resources.callback(credentials.close)
                keys = TrustedIssuerKeys(profile.issuer, tls=tls)
                resources.callback(keys.close)
                login = HumanLogin(profile, keys, credentials, tls=tls)
                resources.callback(login.close)
                if args.ephemeral:
                    browser_login(login)
                session = login
            client = NetworkClient(args.url, network, session, tls=tls)
            resources.callback(client.close)
            value = _operation(args, client, agent_profile)
            # The SDK has already validated the exact permitted record shape.
            print(
                rfc8785.dumps(value).decode()
                if args.json
                else json.dumps(value, indent=2, ensure_ascii=False)
            )
            return 0
    except ServiceFault as error:
        print(f"Network operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 401: 3, 403: 3, 404: 4, 409: 5, 410: 6, 413: 2, 429: 7, 503: 7}.get(
            error.status, 1
        )
    except IdentityUnavailable:
        print("Network authentication dependency unavailable.", file=sys.stderr)
        return 7
    except IdentityDenied as error:
        print(f"Authentication failed: {error}.", file=sys.stderr)
        return 2 if str(error) == "invalid_management_configuration" else 3
    except OSError, ValueError:
        print("Network operation failed: invalid_local_configuration.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
