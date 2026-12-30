"""Expose the steps that let a restored agent do new work as local operator commands.

``prepare`` fills the successor database (R1). ``link`` writes the registry that seals the
epoch of the lost agent (R2), and nobody can undo that registry after its installation.
``activate`` enrolls the new producers (R3). ``principal`` lets one restored principal sign
in. ``enable`` opens one class of work (R4), ``disable`` closes it (R5), and ``status``
shows each class.

No command starts an agent, writes to custody or installs a file.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any, get_args
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import Engine

from mycelial.services.database import create_pool
from mycelial.services.operator_outputs import write_outputs
from mycelial.services.recovery_baseline import read_fenced_baseline
from mycelial.services.recovery_epoch_operator import linked_profile, propose_rollover
from mycelial.services.recovery_journal import (
    MAX_FRAME,
    ClientProfile,
    OperatorRegistry,
    protected_json,
)
from mycelial.services.restore_enablement import (
    ServiceLiveChecks,
    disable_restored_class,
    enable_restored_class,
    enable_restored_principal,
    gate_status,
)
from mycelial.services.restore_gate import RestoredClass
from mycelial.services.restore_journal import VerifiedRestoreEvidence, read_restore_evidence
from mycelial.services.restore_projection import restore_projection_status
from mycelial.services.restore_quarantine import load_restore_settings
from mycelial.services.restore_successor import prepare_successor
from mycelial.services.restore_successor_link import (
    ReplacedKey,
    SuccessorProducers,
    activate_successor,
    replace_producer_keys,
    settle_successor,
    successor_profiles,
)
from mycelial.services.settings import (
    DatabaseSettings,
    ServiceFault,
    load_database_settings,
    load_settings,
)

# The option of each producer profile, and its place in the profiles of the successor.
_PROFILES = {
    "journal": "The profile that the service uses for each change without another profile",
    "accounting": "The accounting profile of the service, when it has its own",
    "action": "The action profile of the service, when it has its own",
    "authority": "The authority profile of the service, when it has its own",
    "retention_operator": "The profile of the person who changes the retention periods",
    "revocation_operator": "The profile of the person who revokes identities",
}


class _Key(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    oldKeyId: str
    keyId: str
    publicKey: str
    uid: int


class _Keys(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: int = Field(ge=1, le=1)
    keys: list[_Key] = Field(min_length=1, max_length=64)


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the operator steps of a restored agent."""
    parser = commands.add_parser("restore", help="Let a restored agent do safe new work")
    operations = parser.add_subparsers(dest="operation", required=True)
    names = ("prepare", "link", "activate", "principal", "enable", "disable", "status")
    parsers = {name: operations.add_parser(name) for name in names}
    for name, command in parsers.items():
        command.add_argument("--operator", type=Path, required=True)
        if name in {"prepare", "enable"}:
            command.add_argument("--service", type=Path, required=True)
        else:
            command.add_argument("--database", required=True)
    parsers["prepare"].add_argument("--config", type=Path, required=True)
    for name in ("prepare", "link", "activate"):
        parsers[name].add_argument("--reader", type=Path, required=True)
    for name in ("link", "activate"):
        command = parsers[name]
        command.add_argument("--baseline", type=Path, required=True)
        command.add_argument("--registry", type=Path, required=True)
        command.add_argument("--output", type=Path, required=True)
        for option, text_ in _PROFILES.items():
            command.add_argument(
                f"--{option.replace('_', '-')}-profile",
                type=Path,
                required=option == "journal",
                help=text_,
            )
    parsers["link"].add_argument("--keys", type=Path, required=True)
    parsers["link"].add_argument(
        "--confirm-restore-id",
        type=UUID,
        required=True,
        help="Repeat the restore ID: the next epoch cannot be undone",
    )
    parsers["activate"].add_argument("--runtime-role", required=True)
    parsers["activate"].add_argument("--connection-limit", type=int, default=-1)
    parsers["principal"].add_argument("--principal-id", type=UUID, required=True)
    parsers["principal"].add_argument(
        "--credentials-replaced",
        action="store_true",
        help="confirm that this principal has a new secret at its identity provider",
    )
    for name in ("enable", "disable"):
        parsers[name].add_argument(
            "--class", dest="restored", choices=get_args(RestoredClass), required=True
        )
    parsers["enable"].add_argument(
        "--revision", type=int, required=True, help="The revision that status shows"
    )
    parsers["enable"].add_argument("--hours", type=int, default=24)


def _evidence(path: Path) -> VerifiedRestoreEvidence:
    profile = ClientProfile.model_validate(protected_json(path, 65536))
    return read_restore_evidence(path, profile.authorityRef)


def _producers(args: argparse.Namespace) -> SuccessorProducers:
    paths = {name: getattr(args, f"{name}_profile") for name in _PROFILES}
    return SuccessorProducers(
        **{
            name: ClientProfile.model_validate(protected_json(path, 65536))
            for name, path in paths.items()
            if path is not None
        }
    )


def _registry(path: Path) -> OperatorRegistry:
    return OperatorRegistry.model_validate(protected_json(path, MAX_FRAME))


class _Database:
    """Open the successor database with the operator's credential for one command."""

    def __init__(self, operator: DatabaseSettings, name: str) -> None:
        self.engine = create_pool(operator.model_copy(update={"name": name}), 1, control=False)

    def __enter__(self) -> Engine:
        return self.engine

    def __exit__(self, *_: object) -> None:
        self.engine.dispose()


def _prepare(args: argparse.Namespace) -> dict[str, Any]:
    restore, service = load_restore_settings(args.config), load_settings(args.service)
    projected = restore_projection_status(restore)
    # The projection can be old. Only a live answer shows that custody has no later record.
    checkpoint = _evidence(args.reader).checkpoint
    if (checkpoint.headSequence, checkpoint.headHash) != (
        projected["acceptedHeadSequence"],
        projected["acceptedHeadHash"],
    ) or checkpoint.authorityRef.id != service.instance_id:
        raise ServiceFault("successor_head_changed", 409)
    with _Database(load_database_settings(args.operator), service.database.name) as engine:
        report = prepare_successor(restore, engine, service, closed_epoch=checkpoint.epoch)
    return report | {"epoch": checkpoint.epoch}


def _link(args: argparse.Namespace) -> dict[str, Any]:
    operator = load_database_settings(args.operator)
    baseline, producers = read_fenced_baseline(args.baseline), _producers(args)
    keys = _Keys.model_validate(protected_json(args.keys, 65536)).keys
    settlement = settle_successor(
        operator,
        args.database,
        baseline,
        _evidence(args.reader),
        producers,
        restore_id=args.confirm_restore_id,
    )
    registry = replace_producer_keys(
        propose_rollover(_registry(args.registry), baseline, settlement),
        baseline,
        [ReplacedKey(key.oldKeyId, key.keyId, key.publicKey, key.uid) for key in keys],
        producers,
    )
    reader = ClientProfile.model_validate(protected_json(args.reader, 65536))
    write_outputs(
        args.output,
        {
            "registry.json": registry.model_dump(mode="json"),
            "reader.json": linked_profile(reader, baseline, registry.registryRevision).model_dump(
                mode="json"
            ),
        },
    )
    return {
        "restoreId": str(args.confirm_restore_id),
        "closedEpoch": baseline.manifest.epoch,
        "headSequence": baseline.manifest.headSequence,
        "registryRevision": registry.registryRevision,
        "endedCharges": len(settlement.aborted),
        "unresolvedIntents": len(settlement.carried),
        "coveredScopes": list(settlement.covered),
    }


def _activate(args: argparse.Namespace) -> dict[str, Any]:
    operator, producers = load_database_settings(args.operator), _producers(args)
    baseline, evidence = read_fenced_baseline(args.baseline), _evidence(args.reader)
    linked = successor_profiles(baseline, evidence, producers)
    profiles = {name: value for name, value in vars(linked).items() if value is not None}
    # The activation opens the database and cannot run again, so save the profiles first.
    write_outputs(
        args.output,
        {f"{name}.json": value.model_dump(mode="json") for name, value in profiles.items()},
    )
    activate_successor(
        operator,
        args.database,
        baseline,
        evidence,
        _registry(args.registry),
        producers,
        runtime_role=args.runtime_role,
        operator_role=operator.role,
        connection_limit=args.connection_limit,
    )
    return {"epoch": baseline.manifest.epoch + 1, "profiles": sorted(profiles)}


def _principal(args: argparse.Namespace) -> dict[str, Any]:
    with _Database(load_database_settings(args.operator), args.database) as engine:
        enable_restored_principal(
            engine, args.principal_id, credentials_replaced=args.credentials_replaced
        )
    return {"principalId": str(args.principal_id), "enabled": True}


def _enable(args: argparse.Namespace) -> dict[str, Any]:
    service = load_settings(args.service)
    live = ServiceLiveChecks(service)
    try:
        with _Database(load_database_settings(args.operator), service.database.name) as engine:
            return enable_restored_class(
                engine,
                args.restored,
                live,
                revision=args.revision,
                duration=timedelta(hours=args.hours),
            )
    finally:
        live.close()


def _disable(args: argparse.Namespace) -> dict[str, Any]:
    with _Database(load_database_settings(args.operator), args.database) as engine:
        return {"closed": disable_restored_class(engine, args.restored)}


def _status(args: argparse.Namespace) -> dict[str, Any]:
    with _Database(load_database_settings(args.operator), args.database) as engine:
        return gate_status(engine)


_OPERATIONS = {
    "prepare": _prepare,
    "link": _link,
    "activate": _activate,
    "principal": _principal,
    "enable": _enable,
    "disable": _disable,
    "status": _status,
}


def execute(args: argparse.Namespace) -> int:
    """Print bounded facts of the finished step or one fixed failure category."""
    try:
        print(json.dumps(_OPERATIONS[args.operation](args), indent=2, sort_keys=True))
        return 0
    except ServiceFault as error:
        print(f"Restore operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 404: 4, 409: 5, 413: 2}.get(error.status, 7)
    except OSError, OverflowError, ValueError, ValidationError:
        print("Restore operation failed: invalid_local_configuration.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
