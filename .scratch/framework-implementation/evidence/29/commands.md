# Ticket 29 partial validation commands

Final runtime source: `cda6f66` (the twelve read-only checks ran at `00fe794`) on `codex/29-retention-cleanup`; review base `0272c38`.
This checkpoint implements metadata/read/denial/preview behavior only. No physical
cleanup or quota reclamation is implemented. This is local component validation,
not ticket completion or release qualification. No Actions were dispatched.

## Native

macOS ARM64, CPython 3.14.7, uv 0.13.7, frozen `uv.lock`.
`FRAMEWORK_UV_CACHE` denotes the existing shared repository `.runtime/uv-cache`
used by this managed worktree; set it to that cache before these commands:

```sh
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" .venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/private/tmp/29-native-last.xml' .venv/bin/python tools/check.py
UV_CACHE_DIR="$FRAMEWORK_UV_CACHE" .venv/bin/python -m uv build --no-build-isolation --offline
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py
.venv/bin/mycelial retention --help
.venv/bin/mycelial retention preview --help
```

`tools/check.py` checks offline lock, Ruff format/lint, strict mypy, import
boundaries, schemas/OpenAPI/examples/spec/documentation, then full pytest. The
full quality runs leave Linux integration opt-ins disabled; the explicit component
runners below separately enable their documented cohorts. Source modules are
installed non-editably and source/installed resource hashes are compared.

## Local Linux VM

Existing `mycelial-qualification`: Ubuntu 24.04 ARM64, Linux 6.8, 4 vCPU,
6 GiB RAM, 32 GiB disk, PostgreSQL 17.11 and Keycloak 26.8.1. No new paid host.
Mirror: `$HOME/mycelial-qualification/src/retention`. Copy source/tests/tools/docs,
contracts, frozen lock, deployment/integration resources, `.github` for link
checks, and referenced `.scratch` documentation/evidence runners using tar
`--no-xattrs --no-mac-metadata` (`COPYFILE_DISABLE=1`) to avoid macOS sidecars.

Inside VM:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-retention-compat:local")'
bash .scratch/framework-implementation/evidence/29/run-readonly-linux.sh
bash .scratch/framework-implementation/evidence/29/run-bindings-linux.sh
PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/tmp/29-linux-last.xml' .venv/bin/python tools/check.py
uv build --no-build-isolation --offline
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py
sha256sum dist/mycelial_maf-0.1.0.dev0-py3-none-any.whl
```

The committed runners contain exact flags, paths and selectors. `run-bindings-linux.sh`
is the complete broker/planning/consumer command before the final condition-race
variant was added. Twenty broker cases passed in the preserved planning-failure
run; the final `run-planning-consumers-linux.sh` reruns the complete affected
planning and consumer cohort after that fix. Four worker cases passed in the
preserved broker-fixture-failure run; `run-workers-linux.sh` reproduces that
cohort independently and was not rerun after the unrelated fixture correction. They use
isolated ephemeral DBus/keyring data and installed real PostgreSQL/HTTPS/OIDC
compatibility fixtures. Planner composite fixtures explicitly activate a
10-second owner planning window on this small VM; this does not qualify the
reference two-second performance gate. Standalone planner cases retain their
existing bounds.

Initial Linux quality stopped on a documentation link because `.github` was
missing from the mirror. Copying the owning repository files resolved that
mirror setup error. Earlier red logs intentionally preserve missing class support,
source-expiry propagation and history/validation behavior before fixes. Final
logs/XML and qualification JSON identify actual outcomes and skipped checks.

## Preserved failures and corrections

- The validated work handoff initially failed before task admission. The private
  handoff correction preserves direct generic-content denial and existing work
  retry/restart behavior.
- Broker fixture SQLSTATE `42501` came from an unnecessary runtime `FOR UPDATE`
  against a SELECT-only compatibility table. Removing that lock fixed the fixture
  without expanding privileges.
- The composite planning condition failed deterministically because its pins
  were lost on the second transaction reload. The fix preserves the original pins
  and current evidence recheck, with no deadline changes.
- One native `goal_check` typed-proposal case returned `error` during concurrent
  checks. Its original failure is retained; the exact isolated case passed, and
  the complete subsequent native suite passed. No cause is asserted and no
  runtime limit was relaxed. Final-source quality outcomes are in the JSON/XML.

Diagnostic runners report only SQL error metadata or bounded fault codes/caller
names from synthetic fixtures. They do not print query parameters, tokens,
credentials or private application values.

The planning/work composite needed a **512 MiB shared PostgreSQL fixture cap**:
its original 256 MiB cgroup killed a backend (matching current kernel/Docker OOM
events in `postgres-oom-evidence.log`). The final five consumers are rerun by
`run-last-consumers-linux.sh`; other fixture databases retain their existing
256 MiB cap. This does not alter agent/worker limits, reference capacity claims,
the existing 6 GiB VM, or authorize a paid host. Condition variants use distinct
handler identities to keep independent activation revision checks valid.

The final condition/consumer continuation is explicit in
`consumer-remaining-cases.txt` and `run-consumer-remaining-linux.sh`: it reruns both
condition variants after fixture identity isolation and continues unexecuted
cases. Successful cases are selected from their original XML in the qualification
record; failed run summaries remain visible and are not rewritten as green runs.

Captured failure artifacts normalize trailing whitespace only; testcase identities,
failed outcomes and run summaries remain unchanged.
