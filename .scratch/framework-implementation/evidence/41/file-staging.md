# File staging capture evidence

Date: 2026-11-20. Scope: D2, D3, D4 in the approved deletion matrix.

## Red and green

The installed pre-change checksum case returns a checksum refusal but no independent staging terminal.
[Red report](file-staging-installed-red.xml): one failure in 10.39 seconds.
The initial native model import also fails before implementation.

The new installed cohort passes four cases in 76.40 seconds.
[Green report](file-staging-installed-green.xml) covers checksum failure and exact retry;
failed unlink with quota retained until later cleanup; abandonment with token fencing;
and abandonment cleanup during an independent-custody outage.
The last case verifies pending proof, later publication, and the original first clock.

Native model and catalogue checks pass nine cases in 1.27 seconds.
[Native report](file-staging-model-green.xml) rejects private fields, invalid bounds,
early abandonment, false namespace removal, and released-byte claims for availability.

## Commands and configuration

The existing Ubuntu ARM64 compatibility VM uses four CPUs, 6 GiB RAM, and a 32 GiB disk.
The installed interpreter is CPython 3.14.7. The installer uses the frozen uv lock.
The isolated source is `$HOME/mycelial-qualification/src/ticket41`.
The service image is `mycelial-ticket41-compat:local`.
The clean Python source exporter excludes caches and macOS metadata sidecars.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -m pytest tests/test_file_staging_capture.py tests/test_restore_catalog_compatibility.py -q --tb=short --junitxml=.scratch/framework-implementation/evidence/41/file-staging-model-green.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src/mycelial/services tests/test_file_staging_capture.py tests/integration/test_recovery_file_staging_postgres.py tools/recovery_file_collection_fixture.py
.venv/bin/mypy src tests tools
```

Guest installation and image build:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/ticket41"
tar -xzf /tmp/mycelial-ticket41-current.tar.gz
UV_CACHE_DIR="$HOME/.cache/uv" uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_FILE_STAGING_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_file_staging_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-staging-capture-green.xml
```

The red command selects only `test_checksum_failure_has_an_independent_terminal_and_retry_keeps_first_clock`.
It runs against the pre-staging installed candidate and writes `/tmp/ticket41-staging-capture-red.xml`.

## Limits

These are installed component checks. They establish no Linux sandbox, workload, or release qualification.
The restore reader accepts the new records but grants no coverage or restored work.
Namespace removal does not attest physical erasure, remote erasure, or stopped workers.
Legacy missing evidence stays explicit. Cleanup cannot create a retrospective independent intent.
## Review corrections

Commit `b398a2d` receives zero Standards findings and three Spec findings.
The Spec findings concern predecessor publication, hidden receipt-loss uncertainty,
and missing installed fault coverage.

[Receipt-loss red](file-staging-receipt-red.xml) returns `pending: false` after custody accepts an intent and source SQL loses its receipt.
[Predecessor red](file-staging-predecessor-red.xml) reserves a new attempt before publishing its failed predecessor.
The corrected boundary publishes and verifies that exact predecessor before admission.
All unadmitted proposals now retain explicit uncertainty.

[Existing file cohort](file-staging-existing-files-initial.xml) passes seven cases and fails one typed-fault assertion.
Staging publication masks an existing forged-signature refusal with a pending response.
The correction validates first-collection signatures before checking the staging barrier.
The isolated affected case then passes in the [expanded report](file-staging-expanded-initial.xml).

That expanded report also exposes two retention-maintenance retry failures.
Maintenance removes live first-plan metadata at the shorter staging deadline.
The correction retains that metadata until its original bound, with zero file reservation.
The fixed preview uses the original metadata deadline after staging removal.

The [combined candidate report](file-staging-floor-initial.xml) passes all ten staging cases.
Its two remaining failures belong to the in-progress D1 file-floor slice.
The [staging subset](file-staging-reviewed-green.xml) contains those same ten unchanged passing cases.
The candidate includes uncommitted D1 work, so this is component evidence rather than an exact-commit whole-suite claim.

The expanded command selects `tests/integration/test_recovery_file_staging_postgres.py`
with `MYCELIAL_RECOVERY_FILE_STAGING_INTEGRATION=1`, the same image and interpreter,
`-q --tb=short --no-showlocals -p no:cacheprovider`, and its named XML output.
The typed-fault case additionally enables `MYCELIAL_RECOVERY_FILE_COLLECTION_INTEGRATION=1`.
The combined command adds `tests/integration/test_recovery_file_floor_postgres.py`
with `MYCELIAL_RECOVERY_FILE_FLOOR_INTEGRATION=1` and writes `/tmp/ticket41-staging-floor-green.xml`.

Both independent reviewers inspect `b398a2d...525f0ae` and report zero remaining or new findings.
