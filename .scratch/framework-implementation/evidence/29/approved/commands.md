# Approved cleanup validation commands

Final runtime source: `1828343`; final fixture snapshot: `de5a14a`. This includes
`d3b2622` cleanup, `678663f` disclosure guard, `be5113d` scoped JIT correction and
the final SQL namespace correction. Earlier cohorts retain their original source IDs.
Review base: `434a93c` for the approved cleanup increment; complete ticket base `0272c38`.
No hosted Actions were dispatched. These are installed local component checks.

## Native frozen install and complete quality

`FRAMEWORK_UV_CACHE` denotes the existing shared checkout `.runtime/uv-cache`,
the same offline cache used by the historical qualification. It is supplied by
the operator environment; no dependency resolution occurs.

```sh
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" .venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/private/tmp/29-native-sql-final.xml' .venv/bin/python tools/check.py
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" .venv/bin/python -m uv build --wheel --no-build-isolation --offline --out-dir /private/tmp/29-sql-final-native-dist
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py
```

Final native quality: 231 passed, 424 explicit skips, 170.21 seconds.
Ruff formatting/lint, strict mypy (237 files), import boundaries and versioned
contracts/spec checks passed within the same command.

## Linux installed build and sequential cohorts

Mirror source/tests/tools/docs and frozen packaging inputs with `COPYFILE_DISABLE=1`
and tar `--no-xattrs --no-mac-metadata`; this prevents macOS metadata files from
entering the installed migration package. In the existing Linux VM:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-retention-compat:local")'
bash .scratch/framework-implementation/evidence/29/approved/run-final-sql-linux.sh
bash .scratch/framework-implementation/evidence/29/approved/run-final-roles-linux.sh
bash .scratch/framework-implementation/evidence/29/approved/run-final-quality-linux.sh
```

The preserved scripts contain exact opt-in selectors and credential isolation.
They initialise a temporary D-Bus/keyring session without printing generated
credentials. Each test command uses short tracebacks and `--no-showlocals`.
The SQL diagnostic reports error metadata only. Final outputs are recorded
separately; an earlier failed cohort is not converted into a passing summary.

## Preserved failures and scope

The parent directory retains the historical non-destructive validation. This
directory also preserves the initial obsolete cursor expectation, the one-second
fixture timing failure, genuine old disclosure-guard failure, unexplained setup
503s, and final-core pagination OOM before its scoped JIT correction. The exact
OOM diagnosis and its exploratory principal-error limitation are in
[pagination diagnosis](pagination-diagnosis.md). No deadline or resource cap was
raised to hide those failures.

Local logical removal and durable filesystem unlink do not prove physical-media,
backup or remote erasure. The 4-vCPU/6-GiB/32-GiB VM is not the reference host;
workload, isolation, soak, backup/restore and release qualification remain later
gates. Composite planning explicitly uses a ten-second fixture window; the
reference two-second performance is not qualified.

## Disk-pressure stop and continuation

The `be5113d` final-core run recorded 20 passed and one setup error in
446.69 seconds. SQL/files/owner/history cases passed, including the unchanged
public pagination regression and accepted-request erasure. Before the next
disclosure test, the fixture correctly refused to start at 80% disk use.
`core-disk-pressure.log/xml` preserve that full failed run summary.

Docker inventory identified 9.858 GB of inactive reproducible build cache.
The bounded cleanup command was:

```sh
docker buildx prune --force --filter until=1h --max-used-space 2GB --reserved-space 1GB
```

It reclaimed 7.762 GB; root filesystem usage fell from 76% after fixture teardown
to 52% (15 GB available). No image, container, volume or database data was removed.
The existing disk-pressure guard, VM size and resource limits are unchanged.
`run-final-remaining-linux.sh` continues with the 25 cases not successfully run
in that cohort. Passing-case aggregation must retain original failed summaries
and bind all selected cases to the same installed `be5113d` source.

## Accepted-work expiry precondition

The continuation recorded ten further successful cases, then failed before
accepted-work expiry assertions: `test_input_and_capacity_waits_expire_under_original_deadline[False-60]`
returned no taskRef. The exact probe reproduced `declined / policy_denied`.
Preparation took 3.158 seconds, delivery 4.613 seconds and decision polling
2.739 seconds; the original ten-second acceptance window elapsed during this
flow. The stored deadline matched the original exactly. The public reason
coarsens several 403 paths, so the precise rejection site is not asserted.

Fixture-only commit `a950114` sets new original terms to 30/40/45 seconds before
request creation, with a 55-second polling ceiling. It explicitly requires
acceptance and preserves actual expiry, confirmed stopping, unchanged accepted
completion deadline and restart assertions. Product limits and existing requests
are unchanged. Both review axes found no defect or qualification-claim issue.
The former failed run and exact probe remain preserved, not relabelled green.

`run-final-last-linux.sh` runs the fifteen remaining selected cases plus the
strengthened result/checkpoint and validation cleanup cases (18 selections).
Broker/planner and performance cases include actual private removal, durable
proofs and unchanged public control state from test-only `452d6eb`. At that checkpoint the
runtime source was `be5113d` and the fixture snapshot was `a950114`; the final
SQL correction and migration coverage are recorded below.

## Final SQL correction and source-bound results

The actual performance-removal assertion exposed PostgreSQL SQLSTATE42702:
`delete_by` could denote the cleanup function output variable or its table
column. Runtime `1828343` qualifies that column and the identical work-request
case; eligibility, immutable clocks, batch limits, grants and proof logic are
unchanged. Test snapshot `de5a14a` additionally verifies actual request/input
erasure with unchanged accepted intent. The real 0024→0025 legacy data migration
and repeat upgrade preserve state/counters and NULL original provenance.

The final targeted SQL/delivery cohort passed five cases in 236.92 seconds.
The complete broker/planner cohort passed 40 cases in 212.69 seconds. Full
quality passed 231/424 skipped on native (170.21 seconds) and Linux (134.45
seconds). All 155 source/resource entries and both wheel hashes match:
`2862399522d2301b0542b38031402b447227a0cea414892e8aeee3bd5a636485`.

`aggregate-component-cases.py` reproducibly selects 87 unique successful
installed cases: 45 on final runtime and 42 unchanged cases inherited from
`be5113d`. It prefers the latest successful strengthened case and retains each
original failed run summary. `component-cases.json` records every selected ID and
source. The final production delta is restricted to the two namespace fixes,
and both changed branches pass on the final runtime. This is not a claim that
all 87 cases ran on one build. Full details are in `qualification.json`.

Logs/XML have trailing horizontal whitespace normalized for `git diff --check`;
no test result, failure summary or diagnostic value is changed.
