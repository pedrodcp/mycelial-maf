"""Interrupt one quota terminal in the installed service fixture."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from tools.service_fixture import ServiceFixture

_RELEASE = "/tmp/quota-terminal-release"  # noqa: S108 -- isolated fixture tmpfs.


def quota_fault_command() -> tuple[list[str], list[str]]:
    """Hold publisher terminal publication behind a fixture-owned gate."""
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
    return ["--entrypoint", "python"], [
        "-I",
        "-c",
        program,
        "serve",
        "--config",
        "/service/service.toml",
    ]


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
