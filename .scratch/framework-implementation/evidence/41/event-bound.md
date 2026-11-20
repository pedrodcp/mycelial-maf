# Event configuration first bound, D10

The operator pins the source/type identity and first clock before independent intent.
The body identity excludes schema bytes, so a changed schema cannot mint a new clock.
Schema and retention/completion SQL commit atomically.
Deferred source constraints reject missing first intent or completion.
Publication precedes operator acknowledgement and runtime schema use.
An exact concurrent retry also publishes before acknowledgement.

The operator supplies an explicit protected journal profile.
Its UID 10005, SQL migrator credential, producer key, and volume remain separate from runtime UID 10001.
Runtime maintenance skips operator-owned publication.
The actual runtime producer cannot commit the operator's pending intent.
Runtime schema reads verify receipts with the same protected public custody trust.
Legacy rows receive no retrospective first plan.
Original first clocks and bounds survive policy decreases, retries, and SQL abort.

Five installed Linux cases pass in 88.04 seconds.
They cover actual source database-volume loss, private-value exclusion, first clocks, exact retry,
publication interruption, runtime impersonation, direct SQL bypass, concurrent retry, changed-schema conflict,
custody outage, quota, omitted profiles, unknown principals, and policy expiry.
The final expiry variant passes separately in 15.00 seconds while custody remains stopped.
It is one of those five cases, not an additional distinct case.
The native first-bound/catalogue cohort passes nine cases in 1.15 seconds.
Format, lint, and strict types pass. Independent D10 review remains pending.

Two initial probes correctly reject the fixture's missing event permission.
The second probe still uses the old context after the helper is added.
The final fixture explicitly provisions the real stored `owner:event:publish` permission.
No production authorization check is weakened. Both failed probes remain adjacent.

## Commands and configuration

Use the existing Ubuntu ARM64 compatibility VM, four CPUs and six GiB RAM.
Use CPython 3.14.7, frozen installation, and the locked offline service image.
The image remains unchanged between fixture-only permission corrections.
The actor receives only its actual operator/runtime credentials and protected profile.
Custody keeps separate keys and volumes. No hosted Actions run.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_EVENT_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_event_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-event-bound-third.xml
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_EVENT_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_event_bound_postgres.py -q -x -k policy_decrease --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-event-bound-expiry.xml
.venv/bin/python -m pytest tests/test_first_bound_capture.py tests/test_restore_catalog_compatibility.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-event-bound-native.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

Migration 0066 retains the frozen safe backup catalogue and changes only owning event constraints.
These component results grant no scope, epoch, restored-work, workload, or release qualification.
D11–D13 and D16 remain unfinished.

## Independent review corrections

Standards identifies runtime producer reuse at the operator boundary.
Spec identifies an acknowledgement race during first enrollment.
The installed red reproduces both defects in 29.95 seconds.
A third concurrent conflicting-schema case passes in that same probe.

Operator enrollment now rejects matching runtime profile hashes, known runtime service IDs,
and non-event first-bound service/key IDs.
Runtime maintenance always excludes event configuration publication.
The owning operator path always checks actual publication after SQL, including calls that planned without a profile.
Existing rows supply their actual retained body identity.
The deterministic race pauses an unprofiled actor after preparation and lets a profiled actor commit without publication.
The resumed actor now refuses acknowledgement.

The complete corrected installed cohort passes eight cases in 124.01 seconds.
Its command matches the full D10 module above and writes `/tmp/ticket41-event-bound-reviewed-green.xml`.
It includes distinct valid operator publication, actual runtime-credential rejection with privileged SQL,
first-enrollment publication fencing, and simultaneous conflicting schemas.
Format, lint, and strict types pass. Independent correction confirmation remains pending.

Both independent reviewers verify `a435fa0` and report zero remaining or new findings.
