# Ticket 55: trusted-process dispatch and lifecycle evidence

This closes the remaining trusted-process integration seam from ticket 55.
Restricted artifact input remains ticket 56. Receiving transport and worker
installation use the documented compatibility harness; no production ingress
HTTP endpoint or restored-work enablement is added.

## Source and configuration

- Base: `10152e52f9eada3a8ae8c6adfabb4b20f406482d` (`develop`).
- Runtime guard: `fc74866`; test cleanup: `1cf5af1`; bounded fixture option:
  `58fdb20`. The runtime module is unchanged after `fc74866`; later work
  addresses test-fixture portability and validation evidence.
- `src/mycelial/trusted_process.py` SHA-256:
  `8f84b2fb8bd4ab786ccec17bf8d1bd3b666aa6cff21b892c81017e205e9710b4`.
- Native host: macOS 26.7.1 ARM64, CPython 3.14.7, uv 0.13.7.
- Existing local VM: Linux 6.8.0-149-generic ARM64, 4 vCPU, 6 GiB RAM,
  32 GiB disk, native UID 502, rootful Docker 29.9.3. This is a component host.
- Linux tools: CPython 3.14.7, uv 0.13.7, Temurin 21.0.13+9,
  psycopg 3.3.8 / libpq 180006; committed immutable PostgreSQL 17.11 and
  Keycloak 26.8.1 images and the locally built service wheel.
- Default agent container CPU cap remains 1. The final multi-database cohort
  explicitly selects `MYCELIAL_FIXTURE_DATABASE_MIB=512`; omission remains
  256 MiB. The override accepts exactly 256, 512 or 1024 and rejects other
  values before Docker invocation. It changes no production deployment setting.
- New work uses the existing composite profile: acceptance 60 s, candidate
  limit 3, input deadline 90 s and completion deadline 150 s. Original artifact
  expiry is fixed at first registration plus 120 s and is never renewed. The
  expiry cases actually wait for that bound. These are correctness runs,
  not default-window or reference-host performance measurements.
- Test contract `maxInputBytes` maximum: 65,536; tightened request case: 1,024.
  Deliberately over-bound input is committed through an independently bounded
  receiving seam, then dispatch must refuse it. The per-agent staging-budget
  case occupies its public reservation boundary and requires never-started
  observation with no leaked reservation or staged copy.

## Exact commands

Native frozen installation:

```sh
.venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --offline --reinstall-package mycelial-maf
```

The native pre-launch regressions were run before their respective fixes:

```sh
.venv/bin/python -m pytest tests/test_worker_artifact_input.py::test_authority_withdrawn_after_copy_prevents_process_creation -q --tb=short --no-showlocals
.venv/bin/python -m pytest tests/test_worker_artifact_input.py::test_deadline_reached_during_copy_prevents_process_creation -q --tb=short --no-showlocals
```

Each failed because `WorkerNotStarted` was not raised. After both fixes, the
whole file passed 19 cases in 10.48 s. These are product behavior regressions,
separate from fixture setup and resource failures below.

```sh
.venv/bin/python -m pytest tests/test_worker_artifact_input.py -q --tb=short --no-showlocals --junitxml=.scratch/framework-implementation/evidence/55/native-prelaunch-green.xml
.venv/bin/python -m pytest tests/test_identity_fixture_memory.py -q --tb=short --no-showlocals --junitxml=.scratch/framework-implementation/evidence/55/native-fixture-memory-green.xml
PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=.scratch/framework-implementation/evidence/55/native-quality.xml' .venv/bin/python tools/check.py
.venv/bin/python -m uv build --wheel --no-build-isolation --offline --out-dir /tmp/mycelial-ticket55-native-dist
```

`tools/check.py` runs the frozen offline lock check, Ruff format/lint, strict
mypy, import boundaries, contracts and full default pytest collection. Opt-in
integration skips remain explicit; they are not passes.

Linux source was transferred to the task-specific checkout
`~/mycelial-qualification/src/ticket55` without `.git`, local environments,
credentials or runtime data. macOS archive metadata was removed before the
qualified wheel build. Installation uses the same frozen noneditable commands.
The service compatibility image was built using:

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket55-compat:local"))'
```

The committed [runner](run-linux.sh) clears inherited `MYCELIAL_*` flags and
enables only the named cohort. Each pytest run uses `--tb=short --no-showlocals`,
a 240 s diagnostic stack timeout and its own JUnit report:

```sh
bash .scratch/framework-implementation/evidence/55/run-linux.sh artifact
bash .scratch/framework-implementation/evidence/55/run-linux.sh received
bash .scratch/framework-implementation/evidence/55/run-linux.sh workers
bash .scratch/framework-implementation/evidence/55/run-linux.sh unit
bash .scratch/framework-implementation/evidence/55/run-linux.sh quality
uv build --wheel --no-build-isolation --offline --out-dir /tmp/mycelial-ticket55-linux-dist
```

The first command enables `MYCELIAL_WORKER_INTEGRATION=1` for the new module;
`received` enables `MYCELIAL_RECEIVED_INTEGRATION=1`; `workers` enables the
worker flag for the existing module. `unit` and `quality` enable no integration
flag. Reports are written to `/tmp/mycelial-ticket55-evidence` and retained here
under `linux/`. Results, durations and source phases are indexed in the final
qualification record.

## Original failures and environment observations

Raw stdout/stderr logs are versioned losslessly as `.log.raw.gz`; for example,
`gzip -cd linux/mycelial-ticket55-evidence/artifact.log.raw.gz`. The qualification
record names those archives and records the SHA-256 of their uncompressed bytes.
JUnit XML remains directly readable. Uncompressed local logs stay ignored.

- The initial native invocation used the previous installed package and could
  not import `StagedInput`. Reinstalling the frozen current package corrected
  collection. This is not a product red.
- The VM has no host checkout mount. The first copy attempt could not find that
  path; subsequent transfers use tar over stdin. An initial source archive
  omitted the Keycloak Java provider and included macOS `._*` metadata. Both
  were corrected, the package and image rebuilt, and the clean wheel checked
  for absence of those files before behavioral runs. The setup-only run was
  deliberately interrupted: zero tests executed.
- The first new fixture dictionary omitted its required `candidates` key;
  the resulting setup error was corrected before the first passing dispatch
  tracer (107.72 s).
- The initial positive checkpoint tracer passed in 109.56 s.
- The initial five-case lifecycle cohort recorded 2 passed / 3 failed in
  295.05 s. Its 30 s original inputs had expired before prepare or first process
  launch, so it never reached the intended running/continuation checks. Final
  fixtures use 120 s originals, preserving the actual original bounds and
  waiting for expiry rather than changing clocks or granting fresh authority.
- The next eight-case run at the default 256 MiB database cap recorded 5 passed,
  1 failed and 3 error phases in 332.10 s. One case failed both call and teardown.
  Docker's OOM event identifies the disposable PostgreSQL image/container;
  kernel logs confirm a PostgreSQL backend was cgroup-OOM-killed. Subsequent
  setup encountered database recovery. This run remains failed; the final
  512 MiB run is separate evidence.
- Nine native tests verify the memory option's default, finite accepted choices
  and refusal of malformed/unbounded values. Its initial missing-interface
  collection error is kept separately from product behavior reds.
- Native full quality before the memory helper passed 382 tests / 663 explicit
  skips in 130.10 s. Final native validation includes the nine new option tests.
- The Linux runner's `umask 027` exposed an existing symlink-cleanup test's
  assumption that `mkdir(0755)` establishes exactly 0755. It actually created
  0750. The target mode is now explicitly established with `chmod` before
  cleanup; the assertion that cleanup preserves it is unchanged. The original
  42-pass/1-failure unit run and its native reproduction remain separate from
  the passing 43-case Linux unit run (27.63 s).
- Initial Linux full-check invocations stopped before pytest because the
  task-specific source copy omitted the specification and referenced `.github`
  workflow files. The complete tracked source was then transferred with
  `git archive HEAD` for the full contract/document verifier; no check was bypassed.
- Only unused Docker build cache older than 24 h was pruned:
  `docker builder prune --filter until=24h --force` reclaimed 5.134 GB and took
  VM use from 77% to 61%. No image, container, volume or test evidence was pruned.

## Scope of conclusions

Final default quality passes on both hosts: **391 passed / 663 explicit opt-in
skips** (pytest portions: native 124.95 s, Linux 88.03 s). All 457 files pass
strict mypy and format checks; lint, imports, frozen lock and contract/document
verification pass. The selected Linux integration modules pass **49 distinct
cases / 0 skips**: artifact dispatch 8 in 566.08 s, received input 33 in 16.05 s,
existing workers 8 in 402.53 s. Focused worker unit files pass 43 in 27.63 s;
they overlap the full default unit collection and are not additional unique tests.

Native, Linux and the service-image wheel all have SHA-256
`6795935f8688fd92b6b64e581874f6a71de5244e98010c049ef57e8ac648bf01`.
See [qualification.json](qualification.json), [service image manifest](service-image-manifest.json),
[native hash](native-wheel.sha256) and [Linux hash](linux-wheel.sha256).

The tests exercise real authenticated work/disclosure decisions, local durable
received objects, the installed dispatch seam, broker content restrictions and
supervised trusted processes. Existing received-artifact cases retain explicit
authority/task test doubles and a test disk-telemetry monitor; the new service
cases supply the real original-authority and task checks. Do not describe every
component case as a full multi-owner transport test.

Standards and Spec were reviewed independently; see the
[review record](../../reviews/55-code-review.md). No hosted GitHub Actions were
dispatched. Restricted artifact input (56), complete reference applications (33),
recovery capture/reenablement, supported topologies, hostile isolation, workload,
soak and release qualification remain separate. No whole A19/A52/A55/A76 or later
gate is claimed.
