# Original-file retention floor evidence

Date: 2026-11-20. Scope: D1 in the approved deletion matrix.

New `original_and_file_collection` floors cover the original collection revision boundary.
Historical `original_collection` capsules remain inline-only.
The validator test proves that the two families have different bindings.
It rejects a descendant whose file parent exceeds a captured file floor.

[Native red](file-floor-model-red.xml) rejects the new explicit family before implementation.
[Native green](file-floor-model-green.xml) passes ten model, catalogue, and staging cases in 1.41 seconds.

[Initial installed candidate](file-staging-floor-initial.xml) exposes two D1 failures.
The manifest still returns its older metadata bound.
Full source quota also rolls back cleanup proof accounting after namespace removal.
The correction returns effective retention without rewriting immutable source metadata.
It uses precharged file proof/report space to finalize mandatory cleanup at capacity.

[Installed green](file-floor-installed-green.xml) passes three cases in 65.14 seconds.
The cases cover normal independent publication, custody failure, and full source control quota.
They verify unchanged first clocks, exact floor family and producer, withheld fresh use,
expiry, actual empty file namespace, zero reservation, and original-clock SQL bounds.
No private values enter custody.

## Commands and configuration

The environment matches [staging evidence](file-staging.md): existing Ubuntu ARM64 VM,
four CPUs, 6 GiB RAM, 32 GiB disk, CPython 3.14.7, frozen uv lock,
isolated source `$HOME/mycelial-qualification/src/ticket41`, and image `mycelial-ticket41-compat:local`.
The same clean export, frozen installation, and locked offline image build precede the installed cohort.

```sh
.venv/bin/python -m pytest tests/test_file_floor_capture.py tests/test_restore_catalog_compatibility.py tests/test_file_staging_capture.py -q --tb=short --junitxml=.scratch/framework-implementation/evidence/41/file-floor-model-green.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

Guest cohort:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_FILE_FLOOR_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_file_floor_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-file-floor-green.xml
```

These installed component checks establish no sandbox, workload, or release qualification.
They grant no restored work, capture completeness, or physical/remote erasure claim.
Independent review and the full native quality run remain pending at this commit.
