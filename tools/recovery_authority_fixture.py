"""Control publication at one installed authority terminal boundary."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from tools.service_fixture import ServiceFixture

AuthorityPublicationSlot = Literal["policy", "limits"]
_RELEASE = "/tmp/authority-publication-release"  # noqa: S108 -- isolated fixture tmpfs.
_HOOK = """
from pathlib import Path as _AuthorityPath
from mycelial.services.recovery_journal import JournalClient as _AuthorityClient
from mycelial.services.settings import ServiceFault as _AuthorityFault
_authority_original_commit = _AuthorityClient.commit_intent
_authority_slot = {slot!r}
_authority_release = _AuthorityPath({release!r})

def _authority_hold_terminal(client, receipt, capsule):
    if (capsule.kind == 'policy_activation_changed' and capsule.slot == _authority_slot
            and not _authority_release.exists()):
        raise _AuthorityFault('journal_unavailable')
    return _authority_original_commit(client, receipt, capsule)

_AuthorityClient.commit_intent = _authority_hold_terminal
"""


def authority_fault_command(
    slot: AuthorityPublicationSlot, entrypoint: list[str], command: list[str]
) -> tuple[list[str], list[str]]:
    """Hold one slot's terminal while the existing installed service runs."""
    hook = _HOOK.format(slot=slot, release=_RELEASE)
    if entrypoint:
        if entrypoint != ["--entrypoint", "python"] or command[:2] != ["-I", "-c"]:
            raise ValueError("authority_fixture_requires_python_entrypoint")
        return entrypoint, [*command[:2], hook + command[2], *command[3:]]
    launch = "\nfrom mycelial.cli import main\nraise SystemExit(main())\n"
    return ["--entrypoint", "python"], ["-I", "-c", hook + launch, *command]


def release_authority_publication(fixture: ServiceFixture, container: str) -> None:
    """Allow the same runtime to publish its retained terminal."""
    fixture.docker(
        "exec",
        container,
        "python",
        "-I",
        "-c",
        f"from pathlib import Path; Path({_RELEASE!r}).touch()",
    )
