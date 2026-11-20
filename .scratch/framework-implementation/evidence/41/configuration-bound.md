# Configuration first bound, D9

The source pins an immutable configuration identity and first clock before independent intent.
Name/version retries keep the first UUID and original deadline. Changed content cannot create another first clock.
Owning SQL stores the body, first bounds, and immutable completion atomically.
Deferred constraints require actual body admission and completion in the same transaction.
Reads and dependent use require signed terminal custody.
Publication retries run outside owning SQL and retain unknown outcomes.
Configuration reads retain current policy, authorization, and expiry guards.
Legacy records acquire no retrospective first intent.
Passive restore joins matching first clocks and only shortens deadlines. Missing bodies remain deferred.

Four installed Linux cases pass in 55.08 seconds.
They cover exact retry, actual database-volume loss, private-value exclusion, interrupted publication,
omitted profiles, SQL abort, concurrent retry, custody outage, and source control quota.
The initial installed probe exposes a missing journal-reader family allowance.
That failure and its corrected result remain in the adjacent XML files.

The native affected cohort passes 33 cases in 1.20 seconds.
The first attempted native command names a nonexistent module and runs no tests.
The corrected command below supplies the reported native result.
Format, lint, and strict types also pass.

## Commands and configuration

Use the existing Ubuntu ARM64 compatibility VM, four CPUs and six GiB RAM.
Use CPython 3.14.7, frozen dependencies, and the locked offline service image.
Source actors run as UID 10001, with source SQL/profile access and no custody keys.
Custody retains its separate UID, signing keys, and storage.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_FIRST_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_configuration_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-configuration-bound-second.xml
.venv/bin/python -m pytest tests/test_first_bound_capture.py tests/test_restore_authority_expiry.py tests/test_restore_catalog_compatibility.py tests/test_received_capture.py tests/test_transitive_capture.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-first-bound-native.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

Migration 0064 adds source progress and excludes it from archived authority.
Older catalogue loaders remain supported.
First admission reserves bounded future removal bookkeeping; D16 wiring remains unfinished.
D10–D13 and D16 remain open. No scope, epoch, restored-work, workload, or release qualification is claimed.
