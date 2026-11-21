"""Interrupt quota capture at the installed source transaction boundaries."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    from tools.service_fixture import ServiceFixture

_RELEASE = "/tmp/quota-terminal-release"  # noqa: S108 -- isolated fixture tmpfs.


def quota_fault_command(
    *, interrupt_before_commit: UUID | None = None
) -> tuple[list[str], list[str]]:
    """Select the fixed post-SQL or terminal interruption for this fixture."""
    arguments: list[str] = []
    if interrupt_before_commit is None:
        program = f"""
from pathlib import Path
from mycelial.cli import main
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.settings import ServiceFault

commit_intent = JournalClient.commit_intent

def hold_publisher(client, receipt, capsule):
    if (capsule.kind == 'accounting_changed' and capsule.plan.operation == 'publisher_adjustment'
            and not Path({_RELEASE!r}).exists()):
        raise ServiceFault('journal_unavailable')
    return commit_intent(client, receipt, capsule)

JournalClient.commit_intent = hold_publisher
raise SystemExit(main())
"""
    else:
        arguments.append(str(interrupt_before_commit))
        program = '''
import os
import sys
from uuid import UUID
from sqlalchemy import text
from mycelial.cli import main
from mycelial.services.recovery_quota_accounting import QuotaCaptureTransaction

command_id = UUID(sys.argv.pop(1))
save = QuotaCaptureTransaction.save

def exit_before_owner_commit(transaction, connection):
    keys, gap = save(transaction, connection)
    if not keys or gap:
        return keys, gap
    staged = connection.execute(text("""
        SELECT EXISTS(SELECT 1 FROM control.memberships m JOIN control.commands c
            USING(principal_id) WHERE c.command_id=:command AND m.state='requested')
        AND (SELECT count(DISTINCT family)=2 FROM control.recovery_accounting_changes
            WHERE change_id=ANY(CAST(:changes AS uuid[]))
            AND mutation_xid=pg_current_xact_id()::text
            AND family IN ('storage_usage','publication_usage')
            AND terminal_receipt IS NULL)
    """), {"command": command_id, "changes": keys}).scalar_one()
    if staged:
        os._exit(8)
    return keys, gap

QuotaCaptureTransaction.save = exit_before_owner_commit
raise SystemExit(main())
'''
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        program,
        *arguments,
        "serve",
        "--config",
        "/service/service.toml",
    ]


def wait_for_quota_rollback(fixture: ServiceFixture, container: str) -> None:
    """Confirm that the disposable source exited at the pre-commit gate."""
    code = fixture.docker("wait", container, timeout=10)
    if code != "8":
        raise AssertionError(f"unexpected quota source exit {code}")


def release_quota_terminal(fixture: ServiceFixture, container: str) -> None:
    """Let the service publish the original committed quota change."""
    fixture.docker(
        "exec",
        container,
        "python",
        "-I",
        "-c",
        f"from pathlib import Path; Path({_RELEASE!r}).touch()",
    )
