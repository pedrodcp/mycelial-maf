# Ticket 41 evidence

Base: `develop` at `829cf69`. Host: WSL2 Linux 6.18.58.1 x86-64, CPython 3.14.7,
uv 0.13.7, Docker 29.10.0 (cgroup v2). This host establishes component behaviour
only; no hosted Actions were dispatched.

## Slice 1: D6 fail-closed guard

`OriginStore.register_task_derivation` refuses with
`task_derivation_capture_unavailable` (409) before any SQL while a recovery
journal profile is configured. Before this change, it skipped the profile check
and wrote uncaptured content.

Frozen install:

```sh
uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
```

The profiled branch is verified at the public `OriginStore` method with a
stubbed store that fails if any pool is touched, not on the installed
compatibility harness: the guard runs before any SQL. A second case confirms
invalid `sources` still return `invalid_request` (400) under capture.

Red (before the guard): failed because execution reached the `ordinary` pool.
Green: 1 passed, 2.19s; after review, 2 passed, 1.97s.

```sh
.venv/bin/python -m pytest tests/test_task_derivation_capture.py -q --tb=short --no-showlocals
```

Unprofiled real-PostgreSQL task derivation regression: 1 passed, 216.42s
([xml](d6-guard-unprofiled-task-derivation.xml)).

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RETENTION_INTEGRATION=1 .venv/bin/python -m pytest "tests/integration/test_work_retention_postgres.py::test_registered_worker_input_reference_cannot_substitute_different_bytes" -q --tb=short --no-showlocals -p no:cacheprovider
```

Full native quality (lock, format, lint, mypy, import boundaries, contracts,
tests): initial run exit 0, 449 passed / 674 skips, 294.39s. After review
fixes, the first rerun failed ruff F821 (missing `UUID` import in the new test);
the corrected final run: exit 0, **450 passed / 674 explicit opt-in skips**, 280.41s
([log](native-quality.log.raw.gz), [xml](native-quality.xml)).

```sh
PYTEST_ADDOPTS='--tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/native-quality.xml' .venv/bin/python tools/check.py
```

Not run: other opt-in integration cohorts. This slice changes only a
profile-configured branch, and no existing integration caller of task
derivation configures a profile.

## Slice 2: D6 task-derivation capture

User design (2026-11-19): the first plan pins the observed task-input clocks,
delete-by values and a provenance digest as `parentCaptured: false`. Explicit
sources follow the derived rule. Restore validates the records but never rebuilds
those rows. Result export stays refused until worker-result capture lands.

Runtime: `TaskDerivationPlanIntent` family in `recovery_journal.py`, custodian
reservation and commit checks, restore replay validation, schema `0059` outbox,
backup catalogue `control-v59` and runtime grants, `recovery_task_derivation.py`,
`OriginStore` routing and the `describe` publication barrier.

Compatibility image (rebuilt after each runtime change):

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
```

Red, with only the slice 1 guard in place: the source refused with
`task_derivation_capture_unavailable` (409) before reaching its pre-commit gate
([xml](d6-capture-red.xml)). The first attempt instead failed on a test bug, a
JSON literal parsed as a bind parameter. It was fixed before this red.

D6 module, 4 cases, 132.67s:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_TASK_DERIVATION_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_task_derivation_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider
```

- Pre-commit source kill: one durable first plan, rollback observed, phase switch
  to an original plan refused (`journal_conflict` 409), retry keeps the first clock
  and metadata, intent and commit only, restore prefix replays.
- Interrupted publication: `journal_capture_pending` (503). A forged local marker
  gives `journal_identity_mismatch` (403); custody is unchanged.
- Uncaptured legacy explicit source: `source_evidence_missing` (409), no plan, no
  rows.
- Custodian SIGSTOP: 503 with no rows. After resume, the same request succeeds with
  one plan.

The last three were written after the implementation, so they were never seen red
on their own. Mutation check: removing `require_task_derivation_publication` from
`OriginStore.describe` makes the interrupted-publication case fail (29.73s,
throwaway image `mycelial-ticket41-mutant:local`, since deleted). The source was
restored and reinstalled.

Restore projection (`test_recovery_baseline_postgres.py`, extended), 1 passed,
168.02s, with `MYCELIAL_AGE_BINARY=$HOME/.local/bin/age` (age v1.3.2, SHA-256
`eb7dd1b5…9b2c`). A committed post-baseline task derivation is absent from the
projected ledgers and origins. Its obligation is reported as
`deferredTransitions == 1`; the first run failed on the previous `== 0`
expectation, which was then updated.

Affected cohort: 11 modules (task derivation, baseline, original/derived/file
collection, deletion, retention floor, quarantine restore, backup export, file
replay, journal records). **30 passed, 3 failed**, 1352.49s
([log](d6-affected-cohort.log.raw.gz), [xml](d6-affected-cohort.xml)), with every
flag above plus `MYCELIAL_RECOVERY_COLLECTION_INTEGRATION`, `…_DERIVED_COLLECTION_…`,
`…_FILE_COLLECTION_…`, `…_DELETION_…`, `…_RETENTION_FLOOR_…`, `MYCELIAL_RESTORE_INTEGRATION`,
`MYCELIAL_BACKUP_EXPORT_INTEGRATION`, `…_FILE_REPLAY_…`, `…_JOURNAL_…` and
`…_BASELINE_…` set to 1. All three failures were `backup_expired` (410) in
`test_control_backup_export_postgres.py`. Those cases use 1–2 s configuration
lifetimes. Rerun alone on the same candidate, all three passed in 145.59s
([xml](d6-backup-export-isolated.xml)). No develop baseline was run under the same
load, so this records them as load-sensitive, not proven unrelated.

Full quality: `tools/check.py` passed lock, format, lint, mypy, import boundaries
and contracts. Twice its pytest step hit the script's fixed 300 s timeout at about
97%. Run directly, pytest passed: **449 passed / 678 explicit opt-in skips**,
337.98s ([log](native-pytest-d6.log.raw.gz), [xml](native-quality-d6.xml)). The
slice 1 commit `a875c8a`, freshly frozen-installed in a separate worktree on the
same host, took 356.32s (450 passed / 674 skips). The host is slower than during
the earlier 280–294 s runs, so this is not a regression from this change. The
300 s cap was left unchanged.

```sh
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider --durations=8
```

## D6 review fixes

Review: [41-code-review.md](../../reviews/41-code-review.md), D6 section.

- **Fail-open fixed.** After enrollment, omitting the profile let the legacy
  `_register_content(task_source=…)` path skip `require_collection_profile`.
  Red: the source wrote readable, uncaptured content. Now every legacy write runs
  the check and refuses with `journal_profile_required` (503).
- **Malformed retained provenance** now refuses with `source_evidence_missing`
  (409). Red on the pre-fix image: raw `KeyError: 'deleteBy'`.
- **New coverage:** retry after interrupted publication, a non-owner identity,
  concurrent conflicting registrations (one first plan) and expiry/removal during
  a custodian SIGSTOP (removal happens; publication pending until resume, then one
  `content_local_removed`). These were never seen red on their own; the other new
  checks were. Native validator unit tests (4) were also not seen red.
- D6 module: **9 passed**, 329.65s ([xml](d6-review-green.xml)). Native pytest:
  **452 passed / 683 skips**, 228.59s ([xml](native-quality-d6-review.xml)).
  Format, lint, mypy, import boundaries, contracts and the frozen lock all pass.

**Unresolved regression.** The unprofiled real-PostgreSQL case
`test_work_retention_postgres.py::test_registered_worker_input_reference_cannot_substitute_different_bytes`
passed at slice 1 (`9e2675a`). After the review fixes it failed three times in a
row ([xml](d6-review-unprofiled-task-derivation.xml)). It fails during task setup,
before task derivation: the disclosure offer returns `temporarily_unavailable`
(`test_work_retention_postgres.py:273`). Service containers logged nothing, and
no root cause has been found. The candidate commit `531b8ce` was not re-run on
this case. Treat this branch as **not merge-ready** until it is diagnosed.

## 2026-11-20 diagnosis update

The [diagnosis](disclosure-diagnosis.md) reproduces disclosure deadline exhaustion on both revisions.
The correction removes a redundant read before the exact authenticated claim.
The native latency regression and original installed Linux integration case pass after correction.
Extreme CPU pressure still causes safe deadline refusal.
The diagnosis records the host differences, failed diagnostic expectations, and remaining validation limits.
The remaining matrix entries still prevent ticket closure.

- [D9 configuration first bounds and export/expiry corrections](configuration-bound.md).

- [D10 event configuration and separate operator publication](event-bound.md).

- [D11 network configuration first bounds](network-bound.md): seven installed checks and two independent reviews.

- [D12 history and command payloads](history-bound.md): owning first facts, restrictive membership gaps, and installed review regressions.

- [D13 payload owners and captured task-input ancestry](payload-bound.md): eleven installed cases and reproduced review corrections.

- [D16 SQL record removal](record-removal.md): prepaid removal, exact custody identities, source loss,
  validation-accounting correction, explicit composite custody budgets, and reviewed pagination checks.
