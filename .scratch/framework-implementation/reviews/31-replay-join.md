# Ticket31 baseline and journal join review

Fixed point: `4c3929c`. Two fresh-context read-only reviewers inspected the new
`restore_replay.py`, extended baseline test and installed fixture changes.
Neither edited files, ran tests or started services.

## Standards

No hard documented-standard breaches or material smell findings. The module
reuses bounded authenticated readers, pins both observed prefixes and the exact
baseline cut, and retains unresolved intents from full history. The opt-in
source interruption reports actual receipt/capsule identities after SQL commit;
default fixture behavior is unchanged. Trusted source-operator reopening is
explicit and grants no restored authority.

## Spec

Initial review found P2 in verification: the first successful tracer kept every
old intent unresolved and exercised no accepted-floor denial. The corrected
tracer retains one abandoned intent and interrupts another real owning call
after SQL but before terminal publication. Two intents are pending at capture;
normal source acquisition later publishes the exact original terminal. The test
requires that transaction in pending_at_baseline but absent from pending_now,
the original holder/generation and hash link in the first suffix terminal, and
the unrelated unknown intent still pending. It also accepts a valid caller
floor and denies a wrong hash and excessive checkpoint revision.

Spec re-review resolves the P2, subject to the real run passing; the corrected
Linux tracer passes1/1 in30.49s. No remaining concrete actionable defect or scope
creep was found in this bounded correction. First-fetch-versus-current checkpoint
fault interleavings remain unqualified. Full capture, quarantine state projection
and safe activation remain required for the whole ticket.

## Evidence

The genuine missing-SDK red, first green and stronger final green remain separate
artifacts in `../evidence/31/qualification.json` under `baselineJournalJoin`.
The final production image is39bd0b75; the oracle extension changes only tests
and fixture tooling. Component evidence does not establish ticket completion,
reference-host sandbox/workload qualification or release readiness.


Native verification:234 passes/604 skips in the full run; five loopback-socket
fixture binds were denied by the sandbox. The exact five failed testcase
identities then pass with local socket permission (13.04s), with no code changes.
This establishes239 unique passing cases across preserved runs, not a fabricated
single green full run. Ruff/format/strict mypy414/imports/frozen111-package lock
and contract/document verification2157 files pass.
