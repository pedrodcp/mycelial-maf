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

Red (before the guard): failed because execution reached the `ordinary` pool.
Green: 1 passed, 2.19s.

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
tests): exit 0, **449 passed / 674 explicit opt-in skips**, 294.39s
([log](native-quality.log), [xml](native-quality.xml)).

```sh
PYTEST_ADDOPTS='--tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/native-quality.xml' .venv/bin/python tools/check.py
```

Not run: other opt-in integration cohorts. This slice changes only a
profile-configured branch, and no existing integration caller of task
derivation configures a profile.
