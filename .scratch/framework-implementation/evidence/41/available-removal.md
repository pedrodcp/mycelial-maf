# Available-file removal, D5

Status: installed correction and both independent reviews pass.

Deletion publication now obtains first clocks, original limits, and digests from authenticated collection relays.
Current SQL expiry can shorten the observed bound. It cannot replace the first original deadline.
This covers original files, received files, and captured registered-content ancestry.
Observed task-source references remain observations and grant no reconstructed task authority.

File publication requires both actual metadata removal and the later artifact namespace-finalization proof.
Source absence alone proves neither outcome.
The first file/received admission already reserves bounded finalization bookkeeping.
Publication reuses that space for its fixed marker and shared deletion enrollment at full control quota.
Mandatory cleanup performs no custody RPC and retains explicit pending proof during an outage.
No capsule claims physical, backup, or remote erasure.

The [installed red](available-removal-red.xml) reproduces two defects in 26.69 seconds.
One case replaces the first deadline with the shortened SQL deadline.
The other case cannot finalize publication at the full source control quota.

The [installed green](available-removal-green.xml) passes four cases in 175.21 seconds.
Two cases cover floor-shortened original files, including full quota, exact restart/retry, and subsequent source-volume destruction.
Two cases cover received-file expiry, including actual byte removal during custody failure and publication at full source quota.
All cases require an empty file namespace, exact first clocks, bounded retention, and no private values in custody.
The full-quota received case adds a derived sender source and genuine original-authority decisions for both ancestors.
The [isolated derived-source case](available-derived-removal-green.xml) passes in 119.78 seconds.

The native first-bound reconstruction check also rejects changed metadata and extended deadlines.
It retains observed task ancestry without claiming that the task parent is independently captured.

## Commands and configuration

Use the existing Ubuntu ARM64 compatibility VM, four CPUs, six GiB RAM, and locked CPython 3.14.7 environment.
The guest source is `$HOME/mycelial-qualification/src/ticket41`.
The image is `mycelial-ticket41-compat:local`.
The source overlay contains the final D7 correction and the two D5 source files.
It excludes the later uncommitted generic first-bound models.
Frozen installation and the locked offline image build precede the installed cohort.

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_WORK_INTEGRATION=1 MYCELIAL_RECOVERY_AVAILABLE_REMOVAL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_available_removal_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-available-removal-green.xml
.venv/bin/python -m pytest tests/test_removal_first_bounds.py -q -p no:cacheprovider --junitxml=/tmp/ticket41-available-removal-native.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

These component results grant no scope completeness, epoch qualification, restored work, workload, or release qualification.

## Independent review corrections

Standards reports zero findings on `8f7a6c1...4bd4b23`.
Spec identifies two P2 defects.
First, expired collections with unpublished terminals block their removal publication and later healthy file rows.
Second, file-only profile omission hides pending removal proof before deletion enrollment exists.
The [five installed reds](available-removal-review-red.xml) reproduce all four collection families and omitted-profile maintenance.
The first fixture run omits the required actor principal; that failed probe is preserved separately.

Historical publication now uses the same immutable owning relay and transaction identity.
It authenticates original, derived, task-derived, file, and received facts without fresh payload or expiry authority.
It publishes staging and actual availability facts before their removal observations.
It creates no new clock, body, registration, task, or execution permission.
Deletion profile checks also honor existing original/file enrollment.
Local cleanup still completes before reporting an omitted profile's pending proof.

The [corrected installed cohort](available-removal-reviewed-green.xml) passes nine cases in 342.87 seconds.
Its command matches the full installed module command above and writes `/tmp/ticket41-available-removal-reviewed-green.xml`.
All cases use the isolated guest source without the uncommitted generic first-bound models.
Both original reviewers inspect `4bd4b23...a669de9` and confirm zero remaining or new findings.
