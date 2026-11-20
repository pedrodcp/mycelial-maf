# Local transitive provenance evidence

Date: 2026-11-20. Scope: D8 local derived, original-file, and task-derived parents.
Received parents remain pending with D7.

[Installed red](transitive-installed-red.xml) refuses both conflicting transitive-child calls with `source_evidence_missing`.
The first-level direct derivation already succeeds, so this isolates the second derivation boundary.

The additive plan retains ordered direct sources, complete flat local ancestry,
first parent clocks and bounds, exact metadata/content hashes, and closed inherited origin references.
No origin reference grants permission.
Current source metadata and bounds remain authoritative before SQL and fresh use.
Custody and restore readers require committed parent transactions and known ancestry closure.
Task-input observations remain uncaptured. Passive restore defers their descendants.

[Initial cohort](transitive-initial.xml) passes three cases and exposes two failures.
One fixture sends `register` to the file SDK instead of `put`.
The other changes direct-original metadata order.
The correction uses the proper fixture operation and retains the existing direct-original plan.

[Installed green](transitive-installed-green.xml) passes five cases in 99.51 seconds.
Three cases cover inline, original-file, and task-derived parent chains.
Each checks concurrent conflicting registration, exact retry, custodian restart, source database-volume loss,
complete independent record preservation, unchanged clocks/bounds, and no private values in custody.
Another case covers custody refusal, interruption after SQL, blocked fresh use, and exact publication retry.
The retained original derivation case covers source termination before SQL commit and original metadata order.

[Native green](transitive-model-green.xml) passes eleven capsule, guard, and catalogue cases in 1.30 seconds.
The new cases preserve old wire round trips and reject duplicate/unknown direct sources and private origin fields.

## Commands and configuration

The environment matches [file-floor evidence](file-floor.md).
The existing VM uses Ubuntu ARM64, four CPUs, 6 GiB RAM, and a 32 GiB disk.
The installed interpreter is CPython 3.14.7. Dependencies use the frozen uv lock.
The clean export, frozen reinstall, and offline locked image build precede the installed cohort.

```sh
.venv/bin/python -m pytest tests/test_transitive_capture.py tests/test_file_floor_capture.py tests/test_task_derivation_capture.py tests/test_restore_catalog_compatibility.py -q --tb=short --junitxml=.scratch/framework-implementation/evidence/41/transitive-model-green.xml
.venv/bin/ruff check src tests tools
.venv/bin/mypy src tests tools
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_TRANSITIVE_INTEGRATION=1 MYCELIAL_RECOVERY_DERIVED_COLLECTION_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_transitive_postgres.py tests/integration/test_recovery_derived_collection_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-transitive-corrected-green.xml
```

The installed red selects only the new inline-parent chain case on the preceding image.
All other opt-in cohorts remain unrun for this slice.
These component checks establish no sandbox, workload, or release qualification.
They grant no captured scope completeness or restored work.
Independent review remains pending at this commit.
