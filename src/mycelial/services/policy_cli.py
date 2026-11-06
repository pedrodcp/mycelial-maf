"""Expose explicit owner review/register/activate/revoke through the policy SDK."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import PageRequest, decode_body

KINDS = ("policy", "limits", "planning_method", "custom_handler", "goal_type", "renewal_policy")


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register owner commands requiring exact immutable identity and command UUIDs."""
    definition = commands.add_parser(
        "definition", help="Review and activate immutable owner definitions"
    )
    operations = definition.add_subparsers(dest="operation", required=True)
    for name in ("register", "read", "activate", "revoke", "list"):
        operation = operations.add_parser(name)
        operation.add_argument("--profile", type=Path, required=True)
        operation.add_argument("--url", required=True)
        operation.add_argument("--agent-id", type=UUID, required=True)
        operation.add_argument("--ca-file", type=Path)
        operation.add_argument("--json", action="store_true")
        operation.add_argument("--ephemeral", action="store_true")
        if name == "list":
            operation.add_argument("--limit", type=int, default=25)
            operation.add_argument("--cursor")
            continue
        if name != "read":
            operation.add_argument("--kind", choices=KINDS, required=True)
            operation.add_argument("--command-id", type=UUID, required=True)
        if name == "register":
            operation.add_argument("--body", type=Path, required=True)
            operation.add_argument("--toml", action="store_true", help="Strict policy TOML input")
        else:
            for field in ("name", "version", "sha256"):
                operation.add_argument(f"--{field}", required=True)
            if name != "read":
                operation.add_argument("--expected-revision", type=int, required=True)


def execute(args: argparse.Namespace, client: PolicyClient) -> dict[str, Any]:
    """Use the authenticated caller's session; no agent credential is requested."""
    if args.operation == "register":
        content = _read_file(args.body, 1048576, private=False)
        if args.toml:
            if args.kind != "policy":
                raise ServiceFault("invalid_request", 400)
            return client.register_toml(content, command_id=args.command_id)
        return client.register(args.kind, decode_body(content), command_id=args.command_id)
    if args.operation == "list":
        return client.activations(PageRequest(args.limit, args.cursor))
    reference = {"name": args.name, "version": args.version, "sha256": args.sha256}
    if args.operation == "read":
        return client.read(reference)
    return client.change(
        args.kind,
        reference,
        args.expected_revision,
        command=args.operation,
        command_id=args.command_id,
    )
