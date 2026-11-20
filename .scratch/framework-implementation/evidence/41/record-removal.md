# D16 SQL record removal

Date: 2026-11-20.

## Implemented boundary

The closed catalogue contains the 20 D16 primary SQL cleanup kinds.
Broker results share their broker-action removal.
Task metadata and captured input share their task-input removal.
Observations retain their separate existing lifecycle.
Checkpoint removal retains the unchanged R7 protocol.

Each new primary body reserves a typed removal intent before admission.
The intent joins its actual independently prior first-bound proposal.
First admission already pays the fixed source removal and publication bookkeeping.
The SQL cleanup functions contact no custody service and request no new quota for captured records.
Fixed owning triggers mark actual body deletion or redaction.
A deferred constraint requires immutable removal progress in that same transaction.
SQL rollback preserves the body, progress, and payload accounting together.

A bounded publisher joins the actual first terminals and the original removal intent.
The closed terminal records the actual local SQL removal clock and deadline.
Its byte count describes existing logical payload accounting.
It proves no disk-sector, remote-copy, scope-completeness, or latest-state erasure.
Control JSON redaction conservatively retains its previous control charge.

Missing prior capture remains a permanent preallocated gap.
Mandatory known-expiry cleanup still runs at the hard source control quota.
The publisher never reserves late intent for an already absent body.
Runtime publication excludes the separate event-operator producer.
The explicit event-operator publisher uses that operator's protected profile and UID.

Custody and restore join prior first intent, exact first terminal, authority,
stream, epoch, producer, immutable binding, and sequence order.
Restore shortens matching configuration bounds.
Other private SQL bodies remain absent and their facts stay deferred.
Restore creates no guessed owner selector, payload, quota refund, or work authority.

## Initial installed checks

The first schema72 inbox/outbox SDK smoke passes: 1 case, 15.43 seconds.
Guest evidence: `/tmp/ticket41-removal-smoke.log` and `.xml`.

The initial deletion cohort has three fixture failures in 29.36 seconds.
The shared unprofiled policy setup also contains two legacy command results.
A global history decrease correctly deletes those rows and records their missing-capture gap.
The initial test incorrectly expects no gap and only one existing command result.
The corrected fixture shortens only its target command's retained history ceiling.
It keeps the actual first collection clocks unchanged.

The corrected installed cohort passes: 3 cases, 45.78 seconds.
It covers ordinary and safety command results, full 128-MiB source control quota,
custody outage, interrupted publication, concurrent exact retry, SQL rollback,
actual database-volume destruction, and independent public restore replay.
Guest evidence: `/tmp/ticket41-removal-isolated.log` and `.xml`.

Commands run in `$HOME/mycelial-qualification/src/ticket41` after sourcing
`$HOME/mycelial-qualification/toolchain-env.sh`:

```sh
UV_CACHE_DIR="$HOME/mycelial-qualification/uv-cache" uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_removal_postgres.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-removal-isolated.xml
```

Native model and catalogue checks pass: 37 cases, 1.14 seconds.
Format, lint, and strict types pass through 545 checked files.
The full native suite, expanded actual-owner deletion cohort, and independent review remain pending.
These checks establish component behavior in the existing ARM64 Linux VM.
They do not establish Linux sandbox, workload, or release qualification.
