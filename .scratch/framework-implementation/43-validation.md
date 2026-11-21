# Ticket 43 verification

[Ticket 43](issues/43-recovery-fencing-capture.md) follows the recovery producer
sequence after ticket 42. GitHub reports no open PR when work starts.
Ticket 31 merged in PR #33 at `b76db03`.
The branch starts from `7fb1582717efaa3e4129d3aa8cc367347131a0ff`.
The [fencing producer contract](43-fencing-matrix.md) defines F1–F6.
[PR #45](https://github.com/pedrodcp/mycelial-maf/pull/45) targets `develop`.

## Final results

| Check | Result |
| --- | --- |
| Native quality | Lock, formatting, lint, strict mypy, import boundaries and contracts pass. Pytest reports 524 passes and 798 explicit opt-in skips. |
| Linux compatibility | All 20 distinct selected cases have passing results. The final registry retry passes both variants in 36.86 seconds. |
| Source match | All 326 package and resource hashes match across both installs, the archive and the service image. The corrected registry fixture also matches the tracked source. |
| Review | Standards and Spec each report zero actionable findings on the final runtime source. |

## Acceptance mapping

| Criterion | Owning boundary and evidence |
| --- | --- |
| 1. Finite transition matrix | The v1 contract maps acquisition, renewal, guards, expiry, registry revisions and the operator source fence to their installed owners. |
| 2. Durable ordering | Coordinator tests observe independent intent, committed generation and pending relay. Custodian tests interrupt floor and terminal publication. |
| 3. Behavior and recovery | The same eligible inbox, outbox and renewal operations proceed after publication. Exact retries, conflicting holders, expired clocks and source loss preserve the original evidence. |
| 4. Data and authority limits | The retained proof matches exact typed fields and signatures. UID, scope, profile and holder checks enforce authority. Capacity cases protect pending terminal space. |
| 5. Local checks and reviews | Native quality, serial Linux cases, package hash checks, Standards review and Spec review use the candidate sources recorded below. |
| 6. Quarantine | The disk-loss case restores read-only control. Independent checkpoints and baseline records retain empty coverage and no state root. |

| Matrix entry | Selected Linux cases |
| --- | --- |
| F1 and F4 | `test_recovery_capture_postgres.py` covers reservation reply loss, elapsed exact retry, same-process recovery, a competing holder and independent pending evidence after source loss. |
| F2 and F3 | The same capture module verifies pending and published operations, unchanged queue state and quota, and stale dispatch denial. The worker-session case checks each lease clock. The delivery case checks normal uncaptured use. |
| F5 | `test_recovery_journal_custody.py` verifies denial before and after floor publication, capacity, exact retry, restart, rollback and retained signed evidence. |
| F6 | Coordinator identity/profile cases reject omission and substitution. The focused baseline case fences actual source connections and reads independent custody after source loss. |

## Before and during review

- Installed `develop` lets the reader use the new registry revision during a
  publication fault. The test fails on the expected assertion in 6.56 seconds.
- The two coordinator tests fail as expected on that image in 34.25 seconds.
  Enqueue proceeds while proof is pending. An exact retry reserves a second intent.
- The first candidate `bd358fa` runs 18 Linux cases in 340.69 seconds.
  Fifteen pass. Three cases fail during historical setup, broad baseline setup
  and worker admission.
- The full historical image expects schema `0048_recovery_membership`.
  The current fixture uses `0073_recovery_authority` and new settings fields.
  The retry uses the two exact `b9ac054` fencing modules with current schema,
  settings and custody. Module hashes match.
- The broad baseline case expects three unresolved intents and sees six.
  The first `develop` diagnostic lacks `MYCELIAL_AGE_BINARY`.
  The corrected `develop` run reproduces six versus three in 18.45 seconds.
  Ticket 41 adds a prepaid removal intent for the policy body and each of its
  two command results. The focused case isolates the source connection fence.
- Worker admission returns HTTP 503 on the first candidate and on `develop`
  with a 16 MiB custody fixture. The retry allocates the existing 64 MiB
  composite test budget. It reaches the PostgreSQL disk guard at 80 percent.
- The three-case `d00086e` retry takes 94.98 seconds. The historical writer
  replay and focused baseline pass. The disk guard stops worker setup.
- The 24-hour build-cache filter reclaims 0 bytes.
  `docker builder prune --all --force --filter "until=1h"` reclaims 2.575 GB.
  Guest disk use drops from 79 to 71 percent.
  The isolated `d00086e` worker retry passes in 120.16 seconds.
- The first native source comparison omits two wheel resources.
  The comparison now includes `protocol.schema.json` and `reference-limits.json`
  from the build configuration.
- The `8e93f9c` Linux cohort reports 19 passes and one fixture failure in
  460.62 seconds. The conflicting proposal removes a registered stream.
  The custodian returns `journal_epoch_mismatch` before it checks pending proof.
  The `f05064a` fixture keeps both streams and varies the registry revision.
  Formatting, lint and mypy pass for the revised fixture.

## Pinned inputs

Validation uses source commit `8e93f9c8bae8788012da322857e8b959cc23f4c5`.
The Git archive has SHA-256
`e54e517f7b8a569ceefcafd23e2a939599baa701fec1899b81338d0eb98a7c46`
on the host and guest. All 326 package and resource hashes match the source,
native install, guest install and compatibility image. The sorted hash list
has SHA-256 `29d794bc8f775d4adaaf7092b9659a85ae2201f53ada7d0498f65773f8574279`.

| Installed artifact | SHA-256 |
| --- | --- |
| Compatibility image | `b8ae3c0e14e48e1e9e17fe92fbddae6c4dbe8082ecccee191d7e42d8e407a542` |
| Compatibility wheel | `d328ce6538778cfc09cccf32eb3757f75d86339cc7bf03c939afa57ce0c1703a` |
| Historical writer image | `30b81ec60224402d5d3df9083c773ee1953acaf3a277e87e61c8c759209b8ce3` |
| Historical `coordinator.py` | `bde4461ee73b2b29131c4bd451ca488722e1d3e81f9605de299a26fc9f98e5a3` |
| Historical `recovery_capture.py` | `8c153db6adc1e5276484329d141577472e53484d99a2e2fec810b2386c6908a3` |

The source comparison uses SHA-256 over each package file and each
`force-include` resource in `pyproject.toml`. It excludes generated bytecode.
The retry at `f05064a471ff98058a9da8dffe427a1e6199c6bf` changes one test
fixture. The installed package and the rest of the tests retain their hashes.
Compare the tested paths with the final PR head.

```sh
git diff --exit-code 8e93f9c f05064a -- src tools deploy examples docs/contracts/v1 pyproject.toml uv.lock .github
git diff --exit-code f05064a HEAD -- src tests tools deploy examples docs/contracts/v1 pyproject.toml uv.lock .github
```

## Native commands

Run on macOS 26.7.1 ARM64 with CPython 3.14.7 and uv 0.13.7.
Use loopback for the installed identity and broker tests.
Frozen lock, formatting, lint, strict types, import boundaries and contracts
pass. Pytest reports 524 passes and 798 opt-in skips in 185.96 seconds.
The complete command takes 195.97 seconds.

```sh
export UV_CACHE_DIR="$PWD/.runtime/uv-cache"
.venv/bin/uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
PYTEST_ADDOPTS="--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-ticket43-native.xml" \
  .venv/bin/python tools/check.py
git diff --check
```

## Linux commands

Use the existing Lima `mycelial-qualification` guest on Ubuntu ARM64.
The guest uses four CPUs, 6 GiB RAM, CPython 3.14.7 and uv 0.13.7.
Use one serial pytest invocation in the isolated source directory.
The journal and source use separate UIDs, keys and storage.
Export the full tracked tree with `git archive 8e93f9c` and copy it to the guest
with `limactl copy`. Export the two historical modules separately.

```sh
git archive b9ac054 src/mycelial/services/coordinator.py src/mycelial/services/recovery_capture.py \
  > /tmp/ticket43-b9ac054-fencing.tar
```

Run the following commands from the extracted `src/ticket43-8e93f9c` directory.
The historical Dockerfile starts from `mycelial-ticket43-8e93f9c:local`.
It copies the two historical modules into `/usr/local/lib/python3.14/site-packages/mycelial/services/`.
Compare each file hash with the original module before the replay test.

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
exec 9>"$HOME/mycelial-qualification/.ticket43-validation.lock"
flock -n 9
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket43-8e93f9c:local
.venv/bin/python -c 'from tools.service_image import prepare_image; import os; print(prepare_image(image=os.environ["MYCELIAL_SERVICE_IMAGE"]))'
export MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE=mycelial-ticket43-b9ac054-writer-8e93f9c:local
docker build --quiet --network=none --tag "$MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE" ../ticket43-b9ac054-writer-8e93f9c
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1 MYCELIAL_RECOVERY_CAPTURE_INTEGRATION=1
export MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1 MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_RECOVERY_WORKER_SESSION_INTEGRATION=1 MYCELIAL_DELIVERY_INTEGRATION=1
export MYCELIAL_AGE_BINARY="$HOME/mycelial-qualification/tools/age-v1.3.2-linux-arm64/bin/age"
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket43-linux.xml --durations=20 \
  tests/integration/test_recovery_journal_custody.py \
  tests/integration/test_recovery_capture_postgres.py \
  tests/integration/test_recovery_baseline_postgres.py::test_operator_fence_keeps_independent_baseline_after_source_loss \
  tests/integration/test_restore_disk_loss.py \
  tests/integration/test_recovery_worker_session_postgres.py::test_replacing_worker_session_retains_original_job_and_revokes_old_channel \
  tests/integration/test_delivery_postgres.py::test_fenced_processing_commits_inbox_and_outbox_once
```

For the failing `develop` runs, use the same pytest options without
`--durations=20`. Set `MYCELIAL_SERVICE_IMAGE=mycelial-ticket42-compat:local`.
Run the registry terminal case and the coordinator cases in separate commands.
The registry run uses the original single terminal fault.
The first coordinator run uses the two original new tests in the same module.

- Registry node `test_registry_revision_requires_terminal_before_custody_use`.
  Set `MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1`.
- Coordinator nodes `test_pending_coordinator_publication_blocks_eligible_delivery_and_renewal`
  and `test_coordinator_reuses_intent_after_reservation_reply_loss`.
  Set `MYCELIAL_RECOVERY_CAPTURE_INTEGRATION=1` and `MYCELIAL_FIXTURE_DATABASE_MIB=512`.
- Broad baseline node `test_fenced_baseline_preserves_control_and_excludes_existing_and_new_source_connections`.
  Set `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` and the age binary above.
- The worker retry uses the worker node above, two fixture CPUs, 512 MiB for
  PostgreSQL and the `d00086e` test image with a 64 MiB custody budget.

Overlay the corrected fixture from
`git archive f05064a tests/integration/test_recovery_journal_custody.py`
in the same isolated guest directory. Its SHA-256 is
`7d6449189e12b45da3f33caae0843dbd3e3f61ea95246f9e2efd58a1e681b1ba`.
Use the same compatibility image and lock for both parameters.

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket43-8e93f9c:local
export MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket43-registry-final.xml \
  tests/integration/test_recovery_journal_custody.py::test_registry_revision_requires_terminal_before_custody_use
```

## Independent reviews

Standards and Spec run in parallel against the fixed `develop` base.
The findings lead to exact retry deadlines, storage-safe worker fencing,
generation-pinned dispatch and refusal when enqueue lacks exact proof.
The follow-up checks catch sole-runtime reconnect and terminal capacity at
registry restart. The final corrections keep the old intent, preflight all new
stream files and remove only unpublished registry staging files after a crash.
Both independent reviews report zero actionable findings on `8e93f9c`.

## Qualification boundary

This record covers the named fencing slices of A55, A77 and A82.
Ticket 49 owns epoch linkage, replay completeness and live reconciliation.
Ticket 50 owns fresh work after restore.
The remaining Linux opt-in cases, hosted Actions, topology, isolation,
workload, soak and release qualification stay outside this run.
The broad baseline fixture stays outside the passing cohort.
Its existing assertion failure reproduces on `develop`.
