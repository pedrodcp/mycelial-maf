# Command history first bounds, D12/D13 partial

Command results use stable first identities before their owning callback runs.
Exact retries retain the actual committed result identity, including legacy results.
The callback performs only local SQL. Publication runs after SQL commits.
Acknowledgement then checks the current principal and authenticated first bound.
Deferred source constraints require actual result admission and completion together.

The trusted safety lane still commits authenticated control changes during capture failure.
It suppresses new private acknowledgement bodies and sets a monotonic preallocated gap.
The gap refuses later fresh record admission and dependent private record use.
No caller body selects the safety lane.

Six installed Linux cases pass in 78.23 seconds.
They cover ordinary and safety source loss, concurrent exact retry, changed-body conflict,
SQL abort, interrupted publication, omitted profiles, custody outage, and full control quota.
The fault tests confirm that the control change commits exactly once.
Custody contains no private result values.
The initial installed probe detects an import cycle before any source mutation.
Local imports remove that cycle. The failed probe remains beside the corrected result.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-record-command2.xml
```

Use the existing Ubuntu ARM64 compatibility VM, four CPUs and six GiB RAM.
Use CPython 3.14.7 and the locked offline installed image.
The actor exercises the actual CommandLedger callback boundary under runtime UID 10001.
The callback changes a bounded fixture control counter.
It does not qualify every production safety route.
Remaining D12/D13 owners and D16 still require implementation and review.
These results establish component behavior only. No hosted Actions run.
