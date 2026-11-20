# Ticket 41 execution record

Date: 2026-11-20.
Branch: `codex/41-recovery-deletion-capture`.
Starting revision: `96dadddab5072d9cc87c8996684a98261a3be2d4`.

The user requests regression diagnosis, then the remaining approved implementation.
The user requests a commit at each necessary step.
The [frozen matrix](41-deletion-matrix.md) defines the implementation scope.

## Sequence

1. Reproduce the legacy work-retention failure. Minimise the failure, test ranked
   causes, and verify the correction through the original installed integration test.
2. Complete D14/D15 consent changes and restrictive access/removal obligations.
3. Complete D2/D3/D4 staging terminals and removal, then D1/D5 file floors and removal.
4. Complete D8 transitive provenance, then D7 received collection.
5. Complete D9–D13 first-retention bounds with the approved closed catalogue.
6. Complete D16 removal obligations and completions for the remaining catalogue.
7. Run affected validation, independent Standards/Spec reviews, and final quality checks.
   Update the matrix, ticket, evidence, and PR description.

Each implementation step includes meaningful security and behaviour checks before its commit.
Existing capture guards, original clocks, identities, unknown outcomes, and restore quarantine remain requirements.
No step grants scope completeness, restored work, or release qualification.

## Environment

The original PR evidence uses WSL2 Linux x86-64.
The current diagnostic environment uses the existing Ubuntu ARM64 compatibility VM.
The VM has four CPUs, 6 GiB RAM, and a 32 GiB disk.
The isolated source directory is `$HOME/mycelial-qualification/src/ticket41`.
The service image is `mycelial-ticket41-compat:local`.
The interpreter is CPython 3.14.7. The installer is uv 0.13.7.
Dependencies use the frozen lock and approved image digests.
Hosted Actions remain disabled.

## Diagnosis

The [diagnosis](evidence/41/disclosure-diagnosis.md) reproduces disclosure deadline exhaustion.
The historical parent has the same latency sensitivity under controlled CPU pressure.
The correction removes a redundant read before the authoritative claim.
The original installed integration case and the focused native tests pass after correction.
Extreme CPU pressure still causes deadline refusal, as required.
The diagnosis records two invalid diagnostic expectations and their failed reports.
The correction preserves the deadline and current-authority checks.
