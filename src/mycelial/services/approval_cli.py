"""Expose owner approval review and explicit grant/revoke without dispatching work."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.approval_client import ApprovalClient
from mycelial.services.wire import PageRequest


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Require explicit approval, revision and command identities for every mutation."""
    approval = commands.add_parser("approval", help="Review and manage exact operation approvals")
    operations = approval.add_subparsers(dest="operation", required=True)
    for name in ("list", "show", "grant", "revoke"):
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
        else:
            operation.add_argument("--approval-id", type=UUID, required=True)
        if name in {"grant", "revoke"}:
            operation.add_argument("--expected-revision", type=int, required=True)
            operation.add_argument("--command-id", type=UUID, required=True)
        if name == "grant":
            operation.add_argument("--expires-at", help="Optional shorter UTC expiry")


def execute(args: argparse.Namespace, client: ApprovalClient) -> dict[str, Any]:
    """Call only the owner's API; never request or forward agent identity credentials."""
    if args.operation == "list":
        return client.approvals(PageRequest(args.limit, args.cursor))
    if args.operation == "show":
        return client.read(args.approval_id)
    return client.change(
        args.approval_id,
        args.expected_revision,
        command=args.operation,
        command_id=args.command_id,
        expires_at=getattr(args, "expires_at", None),
    )
