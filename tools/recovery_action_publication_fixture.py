"""Hold one installed action terminal without changing its owning transaction."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from tools.service_fixture import ServiceFixture

_RELEASE = "/tmp/action-publication-release"  # noqa: S108 -- isolated fixture tmpfs.
_HOOK = """
from pathlib import Path as _ActionPath
from mycelial.services.recovery_journal import JournalClient as _ActionClient
from mycelial.services.settings import ServiceFault as _ActionFault
_action_original_commit = _ActionClient.commit_intent
_action_operation = {operation!r}
_action_release = _ActionPath({release!r})

def _action_hold_terminal(client, receipt, capsule):
    plan = getattr(capsule, 'plan', None)
    selected = getattr(plan, 'operation', None)
    if capsule.kind == 'first_retention_bound':
        selected = capsule.boundPlan.recordRef.recordKind
    if selected == _action_operation and not _action_release.exists():
        raise _ActionFault('journal_unavailable')
    return _action_original_commit(client, receipt, capsule)

_ActionClient.commit_intent = _action_hold_terminal
"""


def action_fault_command(
    operation: str, entrypoint: list[str], command: list[str]
) -> tuple[list[str], list[str]]:
    """Wrap the configured runtime with one finite terminal fault."""
    if not operation.isidentifier() or len(operation) > 80:
        raise ValueError("action_fixture_requires_operation")
    hook = _HOOK.format(operation=operation, release=_RELEASE)
    if entrypoint:
        if entrypoint != ["--entrypoint", "python"] or command[:2] != ["-I", "-c"]:
            raise ValueError("action_fixture_requires_python_entrypoint")
        return entrypoint, [*command[:2], hook + command[2], *command[3:]]
    launch = "\nfrom mycelial.cli import main\nraise SystemExit(main())\n"
    return ["--entrypoint", "python"], ["-I", "-c", hook + launch, *command]


def release_action_publication(fixture: ServiceFixture, container: str) -> None:
    """Allow the installed source to publish the same retained terminal."""
    fixture.docker(
        "exec",
        container,
        "python",
        "-I",
        "-c",
        f"from pathlib import Path; Path({_RELEASE!r}).touch()",
    )
