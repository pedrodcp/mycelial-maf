"""Expose the steps of a planned stop as explicit local operator commands.

``capture`` fences the stopped source and writes its baseline. ``propose`` settles
the open intents and writes the next registry. ``activate`` changes the source to the
new epoch after the custodian has signed its opening. ``release`` lets the source
start again without a new epoch, and only while custody has not opened one.

Run them as the Unix user of the registered restore reader. No command stops an
agent, writes to custody or installs a file.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from pydantic import ValidationError

from mycelial.services.operator_outputs import write_outputs
from mycelial.services.recovery_baseline import (
    FencedBaseline,
    capture_fenced_baseline,
    read_fenced_baseline,
)
from mycelial.services.recovery_epoch_operator import (
    activate_source,
    linked_profile,
    propose_rollover,
    release_source_fence,
    settle_open_intents,
)
from mycelial.services.recovery_journal import (
    MAX_FRAME,
    ClientProfile,
    OperatorRegistry,
    protected_json,
)
from mycelial.services.restore_journal import VerifiedRestoreEvidence, read_restore_evidence
from mycelial.services.settings import ServiceFault, load_database_settings


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the capture/propose/activate/release operator seam."""
    parser = commands.add_parser("epoch", help="Start a new recovery record epoch")
    operations = parser.add_subparsers(dest="operation", required=True)
    capture = operations.add_parser("capture")
    propose = operations.add_parser("propose")
    activate = operations.add_parser("activate")
    release = operations.add_parser("release")
    for command in (capture, propose, activate, release):
        command.add_argument("--operator", type=Path, required=True)
        command.add_argument("--reader", type=Path, required=True)
    capture.add_argument("--exporter", type=Path, required=True)
    capture.add_argument("--directory", type=Path, required=True)
    capture.add_argument("--enrollment-id", type=UUID, help="Repeat one interrupted capture")
    for command in (propose, activate, release):
        command.add_argument("--database", required=True)
        command.add_argument("--baseline", type=Path, required=True)
    propose.add_argument("--registry", type=Path, required=True)
    activate.add_argument("--profile", type=Path, action="append", required=True)
    for command in (propose, activate):
        command.add_argument("--output", type=Path, required=True)
    release.add_argument(
        "--recapture",
        action="store_true",
        help="Open the fence only for a new baseline after an epoch that did not activate",
    )
    for command in (activate, release):
        command.add_argument("--connection-limit", type=int, default=-1)


def _client(path: Path) -> ClientProfile:
    return ClientProfile.model_validate(protected_json(path, 65536))


def _evidence(path: Path) -> VerifiedRestoreEvidence:
    """Read all signed records again with the reader's own protected profile."""
    return read_restore_evidence(path, _client(path).authorityRef)


def _summary(baseline: FencedBaseline) -> dict[str, Any]:
    return {
        "baseline": str(baseline.path),
        "baselineSha256": baseline.file_sha256,
        "epoch": baseline.manifest.epoch,
        "headSequence": baseline.manifest.headSequence,
    }


def _capture(args: argparse.Namespace) -> dict[str, Any]:
    evidence = _evidence(args.reader)
    baseline = capture_fenced_baseline(
        operator=load_database_settings(args.operator),
        exporter=load_database_settings(args.exporter),
        authority=evidence.checkpoint.authorityRef,
        checkpoint=evidence.checkpoint,
        directory=args.directory,
        enrollment_id=args.enrollment_id or uuid4(),
    )
    return _summary(baseline)


def _propose(args: argparse.Namespace) -> dict[str, Any]:
    baseline = read_fenced_baseline(args.baseline)
    registry = OperatorRegistry.model_validate(protected_json(args.registry, MAX_FRAME))
    settlement = settle_open_intents(
        load_database_settings(args.operator), args.database, baseline, _evidence(args.reader)
    )
    revised = propose_rollover(registry, baseline, settlement)
    reader = linked_profile(_client(args.reader), baseline, revised.registryRevision)
    write_outputs(
        args.output,
        {
            "registry.json": revised.model_dump(mode="json"),
            "reader.json": reader.model_dump(mode="json"),
        },
    )
    gaps = settlement.closed_gaps
    return _summary(baseline) | {
        "registryRevision": revised.registryRevision,
        "abortedIntents": len(settlement.aborted),
        "unresolvedIntents": len(settlement.carried),
        "closedGaps": 0 if gaps is None else gaps.count,
        "coveredScopes": list(settlement.covered),
    }


def _activate(args: argparse.Namespace) -> dict[str, Any]:
    baseline = read_fenced_baseline(args.baseline)
    changes = activate_source(
        load_database_settings(args.operator),
        args.database,
        baseline,
        _evidence(args.reader),
        [_client(path) for path in args.profile],
        connection_limit=args.connection_limit,
    )
    # The order of the arguments names the files; two profiles can share a producer.
    names = [f"profile-{number}.json" for number in range(1, len(changes) + 1)]
    write_outputs(
        args.output,
        {
            name: change.after.model_dump(mode="json")
            for name, change in zip(names, changes, strict=True)
        },
    )
    return {
        "epoch": baseline.manifest.epoch + 1,
        "profiles": dict(zip(map(str, args.profile), names, strict=True)),
    }


def _release(args: argparse.Namespace) -> dict[str, Any]:
    baseline = read_fenced_baseline(args.baseline)
    release_source_fence(
        load_database_settings(args.operator),
        args.database,
        baseline,
        _evidence(args.reader).checkpoint,
        recapture=args.recapture,
        connection_limit=args.connection_limit,
    )
    return {"epoch": baseline.manifest.epoch, "released": True}


_OPERATIONS = {
    "capture": _capture,
    "propose": _propose,
    "activate": _activate,
    "release": _release,
}


def execute(args: argparse.Namespace) -> int:
    """Print bounded facts of the finished step or one fixed failure category."""
    try:
        print(json.dumps(_OPERATIONS[args.operation](args), indent=2, sort_keys=True))
        return 0
    except ServiceFault as error:
        print(f"Epoch operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 404: 4, 409: 5, 413: 2}.get(error.status, 7)
    except OSError, ValueError, ValidationError:
        print("Epoch operation failed: invalid_local_configuration.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
