# Received-file first collection, D7 and received D8 parents

Status: implementation committed for independent review; expanded installed verification remains in progress.

The first proposal pins the authenticated task/source identity, first local clock,
source and task ceilings, local policy revisions, and maximum reservation.
The source persists this bounded proposal before requesting an independent typed intent.
Receiving SQL joins that intent and the exact per-attempt staging token.
Availability SQL and its immutable relay commit together after digest verification and durable rename.
The source publishes the staging terminal before the received availability terminal.
Content, worker input, and per-chunk reads authenticate the availability barrier.
Exact retry preserves the first clock and cannot enlarge the first reservation.
Task-input references remain explicitly uncaptured observations until D13.
Passive restore retains quarantine and grants no work from these observations.

The native closed-model cohort passes 21 cases in 1.15 seconds.
The real-task provenance correction expands this cohort to 26 passing cases in 1.30 seconds.
Format, lint, and strict types pass for 499 files before the final fixture-only scope correction.

The [valid previous-commit comparison](received-valid-parent-red.xml) refuses a real accepted task
with `received_capture_unavailable` in 104.26 seconds.
The first implementation run exposes the separately committed real-task provenance defect.
After that correction, [the first installed cohort](received-background-publication.xml)
passes normal collection and abandonment, but its interruption assertion fails.
The live maintenance publisher correctly publishes the intentionally interrupted terminal before the read.
The corrected fixture stops that provider daemon and uses only named SDK actors for publication.
The [received-parent fixture](received-derived-owner-fixture.xml) then refuses the owner's missing artifact-management scope.
The corrected fixture explicitly provisions that existing scope through the operator.
These fixture failures remain recorded and do not count as passing verification.

The earlier setup files retain disk-pressure, missing image, and uncaptured-acceptance failures.
Only unused Docker build cache is removed to recover VM disk space.
The fixture now captures actual task acceptance before receiving its file.

Native command:

```sh
.venv/bin/python -m pytest tests/test_task_derivation_capture.py tests/test_received_capture.py tests/test_transitive_capture.py tests/test_file_staging_capture.py tests/test_file_floor_capture.py tests/test_restore_catalog_compatibility.py -q -p no:cacheprovider --junitxml=/tmp/ticket41-received-provenance-native.xml
```

Installed command, after clean public export, frozen installation, and locked offline image build:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_WORK_INTEGRATION=1 MYCELIAL_RECOVERY_RECEIVED_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_received_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-received-faults-final.xml
```

The environment remains the existing Ubuntu ARM64 VM with four CPUs and six GiB RAM.
These component checks establish no sandbox, workload, release, capture-epoch, or restored-work qualification.
