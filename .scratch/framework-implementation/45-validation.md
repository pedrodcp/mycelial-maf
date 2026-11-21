# Ticket 45 validation

The [action matrix](45-action-matrix.md) names the behavior under test. Test
through the installed SDK or documented compatibility boundary. The first
candidate is `c6e90e5fbd4594db0a1f46c24ff0a8f19ef83590`.

## First candidate

- The source archive SHA-256 is `0dd55080a0e9624d25ae850178d043b7f0d5ee84e83ed3ea8a76c649f4101377`.
- The VM and native wheel SHA-256 is `8cf4884bfba2029c81b1a46b68b3790d14a9c7f3919b65c5ec355312336079dc`.
- All 353 installed package files match the source and the compatible image.
  The package manifest SHA-256 is `e27eab10ae78d69d47475d0dc4750edd4e51209c1bd508274640ec3b9939e2a9`.
  The image ID is `sha256:0f2989b52b32cabaf863d66f74a8854dc670633d04b8bfecb15fcda62d17be11`.
- The frozen lock passes. The full native check stops at a formatter
  difference in `recovery.py`. Strict type checking passes 38 touched files.
- The first VM run collects 12 cases. Two approval tests fail in the body
  and one broker setup reaches `fixture_postgres_disk_pressure_80`.
  Stop that run with SIGINT in 105.17 seconds. Keep the partial results.
- The first approval test reads the record hash at the wrong envelope level.
  The source-loss test exposes a missing typed intent in restore prefix parsing.
  The follow-up corrects the assertion and admits the typed pair to the
  authenticated prefix. The new pair does not enable restored action authority.

The Linux compatibility VM has four ARM64 vCPUs and 6 GiB RAM. The selected
fixtures use 512 MiB per database and two CPUs per agent. The storage guard
stays at 80 percent. The first candidate starts at 79 percent after its image build.

Remove only four unused compatibility image tags after verifying each has no
containers. Retain prior source archives and all test logs. Disk use falls to
78 percent. Inspect four exact build-cache candidates and prune the ones that
still qualify as reclaimable and unshared. Only
`r149gxfol6m8ix145tiirt2n3` remains eligible. Disk use falls to 77 percent.

```sh
docker ps -aq --filter "ancestor=$image"
docker image rm mycelial-work-auth-debug:local mycelial-work-shared-debug:local \
  mycelial-work-debug:local mycelial-pr46-4549048:local
docker buildx du --filter id=r149gxfol6m8ix145tiirt2n3 --format=json
docker buildx prune --force --filter id=r149gxfol6m8ix145tiirt2n3
df -P /var/lib/docker
```

The first diagnostics retry keeps the same wheel and image. Five of seven
cases pass in 499.90 seconds. They cover the broker proposal, legacy receipt,
authoritative reconciliation, original disclosure claim, and disclosure send.
The broker source restarts after a committed reconciliation and publishes
the same receipt. The destination receives one effect.

The no-send case fails at policy registration with `journal_profile_required`.
The test uses an unconfigured writer after the source enrolls for capture.
The configuration claim returns `temporarily_unavailable` on its first SDK call.
Review identifies the missing narrow marker update grant.

The `087eebc` native run passes 525 tests with 831 opt-in skips in 182.06
seconds. The full quality check takes 209.43 seconds. The second review
identifies additional source corrections before the next VM run.

After the diagnostics run, remove only the unused `mycelial-ticket45-c6e90e5:local`
image and its verified unshared cache records
`wzxf2gktodqvcpstxistgrvul` and `lqybab8mabheqrfus5co1eybu`.
The source archive and logs stay available. VM disk use falls to 76 percent.

## Candidate `474c024`

The first native check rejects a machine-specific path in this evidence file.
Resolve the main checkout from Git. Reuse the unchanged installed wheel and
rerun the full quality check. It passes 525 tests with 831 opt-in skips in
177.72 seconds. The full retry takes 185.85 seconds.

The first installed group passes the owner approval and configuration claim
cases. The expiry and source-loss case reaches signed restore replay. Its
assertion incorrectly compares two challenges and signed checkpoint headers.
Retry with identical records and stable checkpoint head, completion and scope.
The group takes 137.39 seconds.

Before interrupting that run, the broker reconciliation, proposal and legacy
receipt cases pass. The next source includes the remaining review corrections.

## Candidate `1e59b94`

VM disk use reaches 80 percent after the new image build. Both approval tests
fail at `fixture_postgres_disk_pressure_80` in 65.39 seconds. Interrupt the
remaining cases. Keep the guard and fixture settings.

Verify each red or diagnostic image has no containers before removing its tag.
The six first tags and two eligible cache records reduce disk use to 78 percent.
The four additional tags reduce it to 75 percent.

```sh
docker ps -aq --filter "ancestor=$image"
docker image rm "$image"
docker buildx du --filter "id=$id" --format=json
docker buildx prune --force --filter "id=$id"
df -P /var/lib/docker
```

The first tags are `mycelial-ticket42-red:local`,
`mycelial-ticket41-available-red:local`, `mycelial-ticket41-received-red:local`,
`mycelial-ticket41-parent:local`, `mycelial-ticket43-b9ac054-writer:local`
and `mycelial-ticket43-b9ac054-writer-8e93f9c:local`.
The eligible cache IDs are `v64qc29xgniwvf6wf4atnmk2b` and
`tqba1bac9uctemshehh2gelgj`. The additional tags are
`mycelial-ticket43-d00086e:local`, `mycelial-ticket43-bd358fa:local`,
`mycelial-ticket41-received-fixed:local` and `mycelial-receipt-baseline-b9ac054:local`.
Keep containers, volumes, logs and source archives.

## Pinned native commands

Use the source commit in the results below. Install the wheel from a full
archive.

```sh
git archive --format=tar.gz -o "/tmp/mycelial-ticket45-$pin.tar.gz" "$pin"
project_git=$(git rev-parse --path-format=absolute --git-common-dir)
project=${project_git%/.git}
archive="/tmp/mycelial-ticket45-$pin.tar.gz"
candidate=$(mktemp -d "/tmp/mycelial-ticket45-$pin-native.XXXXXX")
shasum -a 256 "$archive"
tar -xzf "$archive" -C "$candidate"
cd "$candidate"
export UV_CACHE_DIR="$project/.runtime/uv-cache"
"$project/.venv/bin/uv" sync --quiet --frozen --all-groups --offline \
  --no-editable --no-build-isolation --python "$project/.venv/bin/python"
.venv/bin/uv build --wheel --offline --no-build-isolation
.venv/bin/uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py
shasum -a 256 dist/mycelial_maf-*.whl
PYTEST_ADDOPTS="--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-ticket45-$pin-native.xml" \
  /usr/bin/time -p .venv/bin/python tools/check.py
```

## Pinned compatibility VM commands

Copy the same archive and run inside the existing VM under its validation lock.

```sh
limactl copy "/tmp/mycelial-ticket45-$pin.tar.gz" \
  "mycelial-qualification:/tmp/mycelial-ticket45-$pin.tar.gz"
```

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
exec 9>"$HOME/mycelial-qualification/.ticket44-validation.lock"
flock -w 120 9
archive="/tmp/mycelial-ticket45-$pin.tar.gz"
candidate="$HOME/mycelial-qualification/src/ticket45-$pin"
export MYCELIAL_SERVICE_IMAGE="mycelial-ticket45-$pin:local"
sha256sum "$archive"
mkdir -p "$candidate"
tar -xzf "$archive" -C "$candidate"
ln -s "$HOME/mycelial-qualification/src/ticket44-db4428d/.venv" "$candidate/.venv"
cd "$candidate"
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation
.venv/bin/python -c 'from tools.service_image import prepare_image; import os; print(prepare_image(image=os.environ["MYCELIAL_SERVICE_IMAGE"]))'
uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"
sha256sum dist/mycelial_maf-*.whl
docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE"
df -P /var/lib/docker
```

The package verifier compares each tracked file to the wheel and service
container. The archive pins both the test code and the fixture settings.

### Serial Linux groups

```sh
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_ACTION_LIFECYCLE_INTEGRATION=1 MYCELIAL_RECOVERY_BROKER_CHANGES_INTEGRATION=1
export MYCELIAL_RECOVERY_ACTION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1
export MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION=1 MYCELIAL_RECOVERY_ACTION_OUTCOME_INTEGRATION=1
export MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1
export MYCELIAL_RECOVERY_APPROVED_ACCEPTANCE_INTEGRATION=1 MYCELIAL_BACKUP_EXPORT_INTEGRATION=1
result=0
run_group() {
    name=$1
    shift
    /usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals \
        -p no:cacheprovider --durations=20 \
        --junitxml="/tmp/mycelial-ticket45-$pin-$name-linux.xml" "$@" || result=1
}
run_group approval \
    tests/integration/test_recovery_action_approval_postgres.py \
    tests/integration/test_configuration_claims_postgres.py::test_copy_claim_waits_for_atomic_approval_terminal
run_group broker tests/integration/test_recovery_broker_changes_postgres.py
run_group disclosure tests/integration/test_recovery_disclosure_action_postgres.py
run_group requester \
    tests/integration/test_recovery_history_work_postgres.py::test_requester_republishes_exact_approval_and_spends_it_with_claim
run_group compatibility \
    tests/integration/test_recovery_action_postgres.py::test_action_claim_is_independently_durable_before_destination_effect \
    tests/integration/test_recovery_approved_action_postgres.py::test_owner_grant_consumption_and_claim_have_custody_before_effect \
    tests/integration/test_recovery_action_outcome_postgres.py::test_observed_action_receipt_has_independent_custody_before_acknowledgement \
    tests/integration/test_recovery_approved_acceptance_postgres.py::test_owner_approval_consumption_and_task_acceptance_share_independent_custody \
    tests/integration/test_control_backup_export_postgres.py::test_operator_export_streams_bound_configuration_and_denies_private_base_tables \
    tests/integration/test_control_backup_export_postgres.py::test_network_metadata_export_preserves_identity_pins_without_copying_capability_body
exit "$result"
```
