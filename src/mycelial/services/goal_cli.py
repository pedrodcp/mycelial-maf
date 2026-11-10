"""Expose explicit owner goal submission, inspection and cumulative budget controls."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.goal_client import GoalClient
from mycelial.services.settings import _read_file
from mycelial.services.wire import PageRequest, decode_body


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Keep stable command IDs and revisions explicit in owner mutations."""
    goal = commands.add_parser("goal", help="Submit and manage owner goals and budgets")
    operations = goal.add_subparsers(dest="operation", required=True)
    for name in (
        "submit",
        "list",
        "show",
        "plan",
        "work",
        "cancel-task",
        "suspend",
        "resume",
        "cancel",
        "budget",
    ):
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
        elif name == "submit":
            operation.add_argument("--body", type=Path, required=True)
        else:
            operation.add_argument("--goal-id", type=UUID, required=True)
            if name == "work":
                operation.add_argument("--limit", type=int, default=25)
                operation.add_argument("--cursor")
            if name == "cancel-task":
                operation.add_argument("--request-id", type=UUID, required=True)
            if name not in {"show", "plan", "work"}:
                operation.add_argument("--expected-revision", type=int, required=True)
                operation.add_argument("--command-id", type=UUID, required=True)
            if name == "budget":
                operation.add_argument("--new-request-limit", type=int, required=True)


def execute(args: argparse.Namespace, client: GoalClient) -> dict[str, Any]:
    """Use only the owner's native session and selected private service origin."""
    if args.operation == "submit":
        return client.submit(decode_body(_read_file(args.body, 65536, private=False)))
    if args.operation == "list":
        return client.goals(PageRequest(args.limit, args.cursor))
    if args.operation == "plan":
        return client.plan(args.goal_id)
    if args.operation == "work":
        return client.work(args.goal_id, PageRequest(args.limit, args.cursor))
    if args.operation == "cancel-task":
        return client.cancel_work(
            args.goal_id, args.request_id, args.expected_revision, command_id=args.command_id
        )
    if args.operation == "show":
        return client.read(args.goal_id)
    return client.change(
        args.goal_id,
        args.expected_revision,
        command="increase_request_limit" if args.operation == "budget" else args.operation,
        command_id=args.command_id,
        new_request_limit=getattr(args, "new_request_limit", None),
    )
