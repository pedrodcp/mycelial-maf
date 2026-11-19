# Ticket 33 continuation evidence

This continuation implements the exact reference applications, peer input
transport 58 and the user-approved bounded result-return blocker 59 on draft
[PR #42](https://github.com/pedrodcp/mycelial-maf/pull/42), targeting `develop`.
Ticket 55's integration closeout (`484cd4e`) is included through merge `7538cb4`.

## Scope and environment

- Native: macOS 26.7.1, ARM64, CPython 3.14.7, uv 0.13.7, frozen non-editable
  installation. `installed-final-native.json` verifies 280 current package hashes;
  `installed-native.json` preserves the earlier pre-review package snapshot.
- Linux: existing `mycelial-qualification` Lima VM, ARM64, 4 vCPU / 6 GiB RAM /
  32 GiB disk, rootful Docker, CPython 3.14.7, uv 0.13.7, Temurin
  21.0.13+9 and age 1.3.2 from `~/mycelial-qualification/toolchain-env.sh`.
- Isolated checkout: `~/mycelial-qualification/src/ticket33`; task logs and JUnit:
  `/tmp/mycelial-ticket33-evidence`. No hosted Actions were dispatched.
- Current image: `mycelial-ticket33-compat:local`,
  `sha256:f7c7feb099b151025eeabaffbef62d28aa763b90d9e8efb062736628f682e0ea`,
  Linux/ARM64. `source-qualified.json` binds the 523 final code/test/toolchain
  inputs, matching runtime source `0a81405`; every entry was compared on Linux.
  `source-final.json` preserves the earlier matrix-5 snapshot before the standing
  fixture's schema/listener corrections. Core package hashes match
  on native and Linux. Evidence/prose are outside that hash set.
- Earlier image phases remain explicit: `source-manifest.json` (521 inputs,
  image `85bc344e…`) predates the independent-review fixes;
  `source-review-fixes.json` (523 inputs, image `1007ebdd…`) binds the corrected
  transport/retention implementation before `permission()` switched from repeat
  claim to the existing online verification path. Neither snapshot is presented
  as the final full workflow's test source.
- Component profile: `MYCELIAL_FIXTURE_DATABASE_MIB=512`,
  `MYCELIAL_FIXTURE_AGENT_CPUS=2`; the three-agent reference case selects
  120 s acceptance, 150 s input, 480 s completion, three candidates, 10 s planner.
  Original fixed clocks, request spending and authority freshness remain enforced.
- Three actual HTTPS agent services, two owners, separate database roles,
  identities and artifact volumes. They share a local management realm and
  PostgreSQL cluster. Installed planner, evidence and validator wiring is an
  explicitly confirmed compatibility seam.

This evidence does not establish default deadline/resource performance,
restricted artifact staging (56), separate-issuer/two-host support (34), whole
security/concurrency/isolation matrices (35–37), reference-host workloads/soak
(38–39), release readiness (40) or restored fresh-work enablement (41–50).

## Reproduction commands

Native installation and quality (run in the repository):

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python -m uv sync \
  --frozen --all-groups --no-editable --no-build-isolation --offline \
  --reinstall-package mycelial-maf
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py
```

`tools/check.py` runs the offline frozen-lock check, Ruff formatting/lint,
strict mypy, import boundaries, contract/spec verification and the complete
default pytest suite. The passing native run requires ordinary loopback socket
access. The first sandboxed run is retained separately.

Focused native check before the final race fix:

```sh
.venv/bin/python -m pytest tests/test_reference_workflow.py \
  tests/test_reference_probes.py tests/test_reference_handlers.py \
  tests/test_received_results.py tests/test_artifact_transfer_client.py \
  tests/test_received_transfer.py tests/test_reference_apps.py \
  -q --tb=short --no-showlocals \
  --junitxml=.scratch/framework-implementation/evidence/33/native-focused.xml
```

Linux commands below run after sourcing the toolchain environment and changing
to the isolated checkout. The source archive contains versioned files and new
`src/`, `tests/`, `examples/` files plus ticket 59; it excludes untracked research,
credentials, caches and runtime state. The final install uses the same frozen
command as native, followed by:

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket33-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket33-compat:local \
MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2 \
MYCELIAL_REFERENCE_INTEGRATION=1 MYCELIAL_WORK_INTEGRATION=1 \
.venv/bin/python -m pytest tests/integration/test_reference_collaboration.py \
  -q -s --tb=short --no-showlocals -o faulthandler_timeout=360 \
  --junitxml=/tmp/mycelial-ticket33-evidence/reference-matrix-2.xml
```

The transferred-source identity PostgreSQL check used:

```sh
MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_RECEIVED_INTEGRATION=1 \
.venv/bin/python -m pytest tests/integration/test_received_artifacts_postgres.py \
  -q --tb=short --no-showlocals \
  --junitxml=/tmp/mycelial-ticket33-evidence/received-green.xml
```

## Original observations retained

Logs are preserved byte-for-byte as gzip files. JUnit remains XML, except four
historical failures stored as `.xml.gz` to preserve pytest's trailing whitespace
without changing the evidence. Raw originals remain in the VM/archive too.
An error in teardown does not count as a second independently failing test.

| Phase | Observation and response |
| --- | --- |
| `reference-tracer` | Third agent used owner scopes for its network audience; setup refused authentication. Corrected the audience-specific fixture defaults. |
| `reference-tracer-2` | Third provider's default completion limit refused the checksum request. Provisioned the explicit same owner limits for both providers. |
| `reference-tracer-3` | Earlier exact-handler tracer passed, 147.44 s. This predates result-return/goal/fault coverage. |
| `reference-full-initial` | Requester worker catalog needed an explicit work-contract profile; supplied an empty profile for this requester-only role. Setup and teardown errors are one case. |
| `reference-full-2` | The fixture's legacy integer-derived owner UUID was invalid in a public activation listing. Provisioned a UUID4 before any reference-case records exist. |
| `reference-full-3` | Both outputs returned and validation pinned, but settled unsuccessful checks left the goal active. The installed evidence adapter now reports no established new planning path, producing `blocked`. |
| `source-identity-red` | Equal-content source test failed because `receive` lacked an explicit source identity. The new argument selects the declared artifact and commit rechecks that identity. The 36-case receiver cohort then passed. |
| `receipt-prior-method` | Replayed the actual `7538cb4` SDK `upload` method in a disposable process against the three current receipt tests: all failed `DID NOT RAISE`. Current upload rejects wrong owner, digest and extended retention. Initial test-fixture key/timestamp errors are not treated as product reds. |
| `reference-matrix` | HTTPS result faults and both returns/pins ran; validation ended `unverified / authority_or_evidence_changed`. A one-time five-second authority observation spanned worker execution. The installed harness now refreshes each result outside SQL transactions and checks fresh snapshots inside them. |
| `reference-matrix-2` | Background refreshes were installed; the no-validator check still ended `authority_or_evidence_changed`. Added fixed-code/age diagnostics and paced refresh to two seconds; the cause is not inferred solely from this observation. |
| `reference-matrix-3` | Diagnostics established stale observations aged 5.27–6.49 s, despite hundreds of seconds of remaining absolute authority. Scheduling now starts from observation time and readiness precedes check spending. |
| `reference-matrix-4` | No validation attempt was spent: readiness timed out because the repeated read+claim round trip did not satisfy the two-second readiness margin. Subsequent consumption now uses existing online `DisclosureRecipient.verify` for already claimed permissions; custody still claims before bytes and commit. The guard remains five seconds, with a three-second readiness margin outside SQL. |
| `reference-matrix-5` | Moving the independent standing monitor earlier exposed its unregistered open-style signal schema. Replaced it with the required finite constant object. |
| `reference-matrix-6` | Owner event publication used the control listener and was correctly refused with 404. Corrected the harness to the existing ordinary public event listener. |
| `input-faults-red` | First race test passed but did not establish receiver ordering. It paused the sender before confirming the initial receiver claim. It is not evidence of post-claim revocation protection. |
| `input-faults-ordered-red` | Waiting for the receiver's durable reservation exposed a real race: revoked input still committed (`DID NOT RAISE`). Added a fresh original claim before commit and a five-second local commit fence. |
| `native-quality` | Static gates passed; pytest 437 passed / 671 skipped / 6 failed in 159.51 s. All six fail at sandbox-denied loopback binds (`PermissionError`), including the unavailable-storage fixture's port selection. A separate ordinary-access broker diagnostic passed 5/5 in 7.99 s. |
| `native-quality-unrestricted` | All static gates pass; complete default pytest **443 passed / 671 explicitly skipped**, 173.46 s, with ordinary loopback access. |
| `upload-bounds-red` | Three real regressions: a 100 ms source deadline took about 2 s, a never-resuming ASGI body exceeded its deadline, and rejected executor admission left the transfer busy. |
| `upload-bounds-green` | Two cases passed; the saturation case exposed response-priority 409 instead of the underlying 429. The route now preserves the completed receiver/admission error. |
| `upload-final-focused` | **23 passed**, 2.28 s: five deadline/capacity/late-source regressions plus existing SDK and body-stream tests. |
| `result-clock-red` | Synthetic fixture declared 12 bytes for a 13-byte value; two cases stopped at size validation. This is a fixture mistake, not the retention regression. |
| `result-clock-red-2` | Corrected fixture: future peer collection time improperly extended recipient retention (one failure); pending request and withdrawn-before-commit denials passed. |
| `received-final` | **39 passed**, 20.08 s: all 36 artifact cases plus result local-clock/retry/restart and pending/withdrawn cases on real PostgreSQL. Source is the review-fix phase above. |
| `native-quality-final` | Reviewed transport/retention source: all static gates and **448 passed / 674 explicit skips**, 155.63 s. |
| `native-quality-verified` | Final existing-claim verification runtime: all gates and **448 passed / 674 explicit skips**, 172.68 s. Only the subsequently corrected, opt-in standing fixture differs from this native run. |
| `reference-matrix-7` | **1 passed**, 248.53 s: complete standing/finite flow, both exact handlers, result faults, pinned validators, real service restart and CLI/SDK parity. Background refresh correctly reports temporary unavailability during the deliberate restart, after terminal achievement; no new check or work consumes those failed observations. |
| `component-final` | **43 passed**, 315.25 s, zero skips/errors: four HTTPS input cases plus 36 input-store and three result-store cases on the final image/source. |
| `linux-quality` | Every static gate and complete default pytest **448 passed / 674 explicit skips**, 103.27 s. |

The two final component JUnit files contain **44 distinct case identities**;
the earlier 36/39-case cohorts overlap them and are not counted again.
[Qualification](qualification.json) and [acceptance mapping](acceptance-mapping.md)
record final source/configuration and contributing acceptance IDs. Both axes in
the [independent review](../../reviews/33-code-review.md) finish with zero findings.
All 280 installed package source/resource hashes match both hosts. Logs contain
synthetic data; no private-key or JWT blobs were found in archived logs.

## Final commands and primary evidence

The complete application command above uses
`--junitxml=/tmp/mycelial-ticket33-evidence/reference-matrix-7.xml` for the passing
run. [JUnit](linux/reference-matrix-7.xml),
[log](linux/reference-matrix-7.log.gz).

The final affected cohort uses the same image and toolchain environment:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket33-compat:local \
MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2 \
MYCELIAL_RECEIVED_INTEGRATION=1 MYCELIAL_ARTIFACT_TRANSFER_INTEGRATION=1 \
MYCELIAL_WORK_INTEGRATION=1 \
.venv/bin/python -m pytest \
  tests/integration/test_artifact_transfer_postgres.py \
  tests/integration/test_artifact_transfer_faults_postgres.py \
  tests/integration/test_received_artifacts_postgres.py \
  tests/integration/test_received_results_postgres.py \
  -q --tb=short --no-showlocals \
  --junitxml=/tmp/mycelial-ticket33-evidence/component-final.xml
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py
```

[Component JUnit](linux/component-final.xml),
[component log](linux/component-final.log.gz),
[Linux quality](linux/linux-quality.log.gz),
[native quality](native-quality-verified.log.gz),
[image/wheel manifest](linux/service-image-manifest.json),
[native package](installed-final-native.json) and
[Linux package](linux/installed-final-linux.json) are retained.

Earlier handler/ticket 58 snapshots in the original PR description remain
historical. This update keeps PR #42 in draft, targeting `develop`, unmerged.
No Actions or paid infrastructure were used.
