# D12 history and command payload first bounds

The source prepares fixed owner keys before custody and owning SQL.
The actual body and completion commit atomically.
Publication precedes private acknowledgement, fresh history use, and approved membership use.
Membership verification keeps its retained control authority after private reason/event expiry.
Expiry uses local first clocks during custody and profile failures.
The user selects restrictive membership commit with a permanent proof gap.
This path stores no new private reason, event, or acknowledgement.

Installed Linux coverage includes seven command/safety cases and fourteen delivery, membership, and live peer cases.
The command/safety cases include concurrent exact retry, SQL/publication interruption, source loss, quota, custody, and profile omission.
The history cases include actual inbox/outbox handlers, membership CAS, requester decisions/offers/sends, source loss, and fresh-use guards.
The SDK actors use protected runtime credentials, real TLS PostgreSQL, and separate custody keys/volumes.
Live peer cases use real OAuth/DPoP and TLS services.
Other SDK identity seams use registered principals and do not qualify production incoming OIDC.

## Review corrections and results

Against `8a35b52`, two publication tests fail at their expected assertions in 23.74 seconds.
Unpublished inbox history processes, and approval verifies after only its old membership terminal publishes.
A public peer test fails in 97.18 seconds: two suspended-peer events allocate two inbox plans before returning 403.
Commit `a74fc40` corrects these paths and related fresh history consumers.
Commit `d3675dd` preserves live membership control after private history expiry.
Both independent reviews report zero remaining findings through `d3675dd`.

The corrected affected cohort passes thirteen cases in 470.57 seconds before a later fixture fails authentication during setup.
The final membership-expiry test and isolated peer-fault case pass in 152.73 seconds.
The earlier two live requester cases pass together in 260.99 seconds.
The command/safety and remaining owning-history cases also pass in the retained D12 cohorts.
Native project quality passes 498 tests with 771 explicit opt-in skips in 178.17 seconds.
The initial sandboxed native run cannot bind required loopback sockets.
The same complete check passes with local loopback access.

## Commands

Use CPython 3.14.7, frozen dependencies, and the existing four-CPU/six-GiB Ubuntu ARM64 VM.
No hosted Actions run.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_HISTORY_BOUND_INTEGRATION=1 MYCELIAL_RECOVERY_MEMBERSHIP_HISTORY_INTEGRATION=1 MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_history_bound_postgres.py tests/integration/test_recovery_membership_history_postgres.py tests/integration/test_recovery_history_work_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-history-review-green.xml
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_MEMBERSHIP_HISTORY_INTEGRATION=1 MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_membership_history_postgres.py::test_approval_needs_history_publication_after_membership_terminal tests/integration/test_recovery_history_work_postgres.py::test_requester_sql_abort_and_custody_outage_keep_first_identity_before_request_unit -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-history-control-green.xml
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py
```

This evidence establishes component behavior only.
D13 payload owners and D16 SQL removal remain unfinished.
Epoch/scope completeness, restored work, workload, and release qualification remain outside this evidence.
