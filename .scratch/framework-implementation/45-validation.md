# Ticket 45 validation

The [action matrix](45-action-matrix.md) names the behavior under test. Test
through the installed SDK or documented compatibility boundary. Twenty selected
Linux cases pass across the pinned runs. Eight use the final runtime package.
Native quality, Standards and Spec pass the final fixture pin `87266fd`.

## First candidate

- The first candidate is `c6e90e5fbd4594db0a1f46c24ff0a8f19ef83590`.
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

The retry passes both approval cases. The configuration fixture times out
while starting its identity service. It reports `identity_fixture_start_failed`
after 185.73 seconds of setup. The approval group takes 271.62 seconds.
Stop this superseded run before starting the latest source.

The VM has five idle identity containers from the interrupted runs. Compare
their creation times with the archived logs. Stop those five containers with
`docker stop --time 8`. Available memory rises from about 2.2 GiB to
3.4 GiB. Keep their volumes. Remove the unused `mycelial-ticket45-1e59b94:local`
image and qualified unshared cache IDs `5xecd5liabtf6nn2dqktfaem5`,
`xymuv9tsdjr847ny3l337rqi8` and `ecvxgh81tvlx5786xgbzs3afs`.
Disk use is 76 percent before the next build.

## Runtime candidate `7298750`

The first complete native and Linux groups pin
`72987507021c84473a2fe7b1a9861401a6e956dc`. Both reviews pass its initial
matrix. A later Spec recheck adds the original consent case below.

| Item | Verified value |
| --- | --- |
| Source archive SHA-256 | `7ea70778fcdf57130e6477103868dcdf66fddcb681fda36be26ad6fa82f37f97` |
| Packages compared | 354 matching installed wheel and image files |
| Package manifest SHA-256 | `213ae68b6ce68ba0dd523c4b2d7b1a59622589f233aa07aca70e99f763a09991` |
| Wheel SHA-256 | `2eb7fc8c8631337d770f7532d031618f8af117724ec21550f2eeee9bd570bc0e` |
| Linux image ID | `sha256:3281981b65cb91ac27176a1a535addc021f672fe5b8254de9894565b32ded51c` |

The new image build starts the serial cases at 77 percent VM disk use.
The approval, broker and configuration fixtures use 16 MiB custody.
Disclosure and requester fixtures use 64 MiB custody. The expiry fixture
uses 12 seconds. The requester fixture uses a 60-second acceptance window.
The fixtures share one journal profile when a lifecycle event depends on an
existing captured claim.

| Final group | Result | Matrix |
| --- | --- | --- |
| Native | Frozen lock, format, lint, strict types, imports, and contracts pass. Pytest passes 525 with 831 opt-in skips in 169.78 seconds. Full check takes 197.19 seconds. | Source standards and contract compatibility |
| Linux approval and configuration | Three pass in 130.09 seconds. The retained grant, expiry rollback, exact command, copy claim, and source-loss rechecks pass. | A1, A8 |
| Linux broker | Five pass in 330.50 seconds. Pending proposal proof blocks HTTPS. The original retry produces one effect. Local denial during outage records both approval and broker gaps. The trusted adapter reconciles the original action without its worker session. | A2, A4, A5 |
| Linux disclosure | All three test bodies pass in 207.43 seconds. Goal teardown returns `journal_capture_pending` in the revocation case. See the isolated retry below. | A6, A7 |
| Linux requester | One passes in 110.45 seconds. The same proposal publishes after retry. The owner grants it. The exact requester claim and approval consumption precede acceptance. | A8 |
| Linux compatibility | The original broker claim and both backup export cases pass. Two other broker cases return `journal_forbidden` at the first retention bound. The approved provider case returns `temporarily_unavailable` on initial delivery. The group takes 311.03 seconds. | A3, A8, v78 backup export |

## Disclosure fixture retry

`63ff33276e39582a8f0ff84c27fab2fb09ec029d` changes one test file.
The original revocation assertions remain. The test cancels its isolated goal
through the installed captured source during the outage. It verifies the
committed cancellation and next revision even when acknowledgement is pending.
The shared allocation fixture then sees the completed local restriction.

Check that the source, tools and configuration match the reviewed runtime.

```sh
git diff --name-only 7298750 63ff332
git diff --exit-code 7298750 63ff332 -- src tools deploy pyproject.toml uv.lock
```

Under the same VM lock, extract the `63ff332` archive. Build and install the
wheel offline, then verify it and the unchanged service image. Use the same
fixture limits and opt-in flags.

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket45-7298750:local
.venv/bin/uv build --wheel --offline --no-build-isolation
uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"
run_group targeted \
    tests/integration/test_recovery_disclosure_action_postgres.py::test_unpublished_policy_revocation_closes_disclosure_during_custody_outage
```

The first retry command uses the full commit for the archive filename. The
copied archive uses the short commit and extraction finds no file. Use
`63ff332` as the filename pin. Its archive SHA-256 is
`b7cd1e37db7bf8edcef45245de60136533570f2e2cc05349124dc77db400193d`.
The case passes with clean teardown in 65.11 seconds. All 354 installed and
image files match. The wheel SHA-256 matches the final runtime wheel.
The full native check at `63ff332` passes in 200.53 seconds. Pytest passes 525
with 831 opt-in skips in 173.28 seconds.

## Legacy broker fixture retry

`189466075895afc0323f33569cb5099fc1566239` adds `deletion` to the two selected
broker fixtures. Both register the producer and reader. The existing profile
requires that scope to capture the broker body's first retention bound.
The approved case uses the installed broker to read the bound approval ID.
That broker has the same profile and session as the original proposal.

The source archive SHA-256 is
`0c4acb4a6dd7041fa21b4ebc4915850f086335da997a695bd2aa1f838b58acf6`.
There is no `src`, deployment, dependency or lock change after `7298750`.
The added actor inspection branch is in the test fixture tool only.

```sh
git diff --name-only 7298750 1894660
git diff --exit-code 7298750 1894660 -- src deploy pyproject.toml uv.lock
run_group targeted \
    tests/integration/test_recovery_approved_action_postgres.py::test_owner_grant_consumption_and_claim_have_custody_before_effect \
    tests/integration/test_recovery_action_outcome_postgres.py::test_observed_action_receipt_has_independent_custody_before_acknowledgement
```

The outcome case passes. The approval case reaches the real owner grant.
The original HTTP service returns `temporarily_unavailable` because it lacks
the first-bound command-result profile. The group takes 126.28 seconds.
Mount that profile on the same owner endpoint and retain its owner credentials.

## Approved provider fixture diagnosis

The public SDK reports `temporarily_unavailable` on the first delivery.
Run the same approved acceptance node against `7298750` with an isolated
test-only observer. The observer counts at most 12 refusals. It reports only
the boundary, an allowlisted code and status 503. Keep the wheel, image and
normal 16 MiB custody limit for diagnosis. Both receive and ingress report
`journal_capacity_exceeded`. The diagnosis reproduces the failure in 80.52
seconds. No proposal, owner grant or acceptance occurs in that attempt.

```sh
limactl copy /tmp/mycelial-ticket45-approved-provider-overlay.tar \
  mycelial-qualification:/tmp/mycelial-ticket45-approved-provider-overlay.tar
caffeinate -i limactl shell mycelial-qualification bash -s \
  < /tmp/mycelial-ticket45-approved-provider-diagnostic.sh
```

The temporary overlay wraps the installed provider's receive and HTTP fault
boundaries and selects the capped markers from fixture logs. The overlay
changes `tools/recovery_work_fixture.py` and the test only in scratch space.
The archived package and image still match all 354 files. Final evidence
comes from the uninstrumented test.

`86e759d8a5c0383e006983e949d83a427de4512c` sets the approved provider fixture
to 64 MiB and keeps the production limits. Its archive SHA-256 is
`baeb25dfed43748bd81fb6f7fcb9e0df0b81150d8dbdea3e9a1ae7ff99da34f7`.
Its paired legacy broker fixture also uses 64 MiB for the new captured owner
command result. The retry verifies the same package, wheel and image as `7298750`.
The provider case passes. The legacy broker body checks the joint claim,
consumed approval and one effect. Its teardown fails at `journal.close()`
because a stopped container still holds the named volumes. The group takes
175.72 seconds. Remove the exact disposable owner fixture before close.

## Original consent restriction

Spec finds that a pending private terminal can hide a committed owner consent
withdrawal from the local restriction path. `a9dc1716d3a95c6ebcefbae6741ca35f74619ae1`
checks the original artifact and consent revision under the existing storage
lock. Positive claims still require private and signed proof.

The installed regression stops custody after the disclosure's private SQL
commit. The installed owner withdraws consent while the policy stays active.
The exact recipient claim cannot proceed. The test verifies separate consent
and disclosure gaps, the next source revision and the absence of a claim.

The first consent image build starts the VM at 79 percent disk use. The first
case reports a fixture setup error. VM disk use reaches 81 percent during
setup. Interrupt the group with SIGINT before pytest prints the traceback.
After teardown, check the superseded `7298750` image has no containers.
Remove its tag and the three verified reclaimable, unshared build records.
Keep the source archives and run logs. Disk use falls to 78 percent.

```sh
image=mycelial-ticket45-7298750:local
test -f /tmp/mycelial-ticket45-7298750.tar.gz
test -z "$(docker ps -aq --filter "ancestor=$image")"
docker image rm "$image"
for id in jsx81tdv8b17izczv78moncpu 02dujl8i2wop3vs57em875v8y 3lcw2974uaai3gefonhrq4phn; do
    docker buildx du --filter "id=$id" --format=json
    docker buildx prune --force --filter "id=$id"
done
df -P /var/lib/docker
```

The `a9dc171` native run passes lock, format, lint, types, imports and
contracts. Pytest reports 524 passes, 832 opt-in skips and one failure.
`tests/test_workers.py::test_requested_stop_has_trusted_exit_evidence[True]`
raises `supervisor_stop_unknown`. The test and `trusted_process.py` match
`develop`. The full run takes 206.57 seconds.

## Final runtime and fixture pins

The final runtime pin is `a9dc1716d3a95c6ebcefbae6741ca35f74619ae1`.
The affected cohort pin is `28d067f0883f1288eb799aed8f4e0a2a07ef269f`.
Only the legacy approved broker cleanup changes between these pins.
The provider polling pin is `87266fdec371c0341ac6818539a5d6cf6cca1ded`.

The full native check passes at `28d067f` in 198.50 seconds. The lock,
format, lint, strict types, import boundaries and contracts pass. Pytest
passes 525 with 832 opt-in skips in 171.26 seconds. The unchanged supervisor
stop case passes in this run.

| Item | Verified value |
| --- | --- |
| Runtime archive SHA-256 | `f2a9203392c854ca672a9844daf3cbc93f5e37dffb227399e4403ad2a2e830a4` |
| Affected cohort archive SHA-256 | `747ba1c4127289d9489533ec85ca213a2a68df70adcb4a34c126590fe592e0ca` |
| Provider polling archive SHA-256 | `ef909710c0a6b4d2f33194836663596ab0cf43101d237555ef68f618761a51f8` |
| Files compared | 354 matching installed wheel and image files |
| Manifest SHA-256 | `4fe9240fd478ccf93bea331657f79bbae7ee95230e72fb7e1318eaf08d00e235` |
| Wheel SHA-256 | `cef75831b5c1b86a5378d4d02ad16925b5a351a9c60b2576ead633a4701cb67b` |
| VM image ID | `sha256:90aaf76466aa8577e981bc335c78666fbd37e666fa1f628abd0d211bd3dde3eb` |

The first `28d067f` Linux attempt reaches `fixture_postgres_disk_pressure_80`
while provisioning the network fixture. Pytest stops after one setup error
in 47.33 seconds. Confirm these four older compatibility images have no
containers and their source trees remain. Remove their tags to start the
same retry at 76 percent disk use.

```sh
for entry in mycelial-retention-compat:retention mycelial-ticket41-compat:ticket41 mycelial-ticket42-compat:ticket42 mycelial-ticket43-8e93f9c:ticket43-8e93f9c; do
    image=${entry%:*}:local
    source_dir=${entry#*:}
    test -f "$HOME/mycelial-qualification/src/$source_dir/pyproject.toml"
    test -z "$(docker ps -aq --filter "ancestor=$image")"
    docker image rm "$image"
done
df -P /var/lib/docker
```

The affected cases use the unchanged `a9dc171` image and the installed wheel
from the `28d067f` archive. Build the wheel with the earlier retry commands.
Use the same VM lock, limits and flags. Set the image to
`mycelial-ticket45-a9dc171:local`. Add the legacy disclosure opt-in.

```sh
git diff --name-only a9dc171 28d067f
git diff --exit-code a9dc171 28d067f -- src tools deploy pyproject.toml uv.lock
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket45-a9dc171:local
export MYCELIAL_DISCLOSURE_INTEGRATION=1
run_group targeted --maxfail=1 \
    tests/integration/test_recovery_disclosure_action_postgres.py::test_withdrawn_consent_closes_disclosure_when_private_history_is_pending \
    tests/integration/test_recovery_disclosure_action_postgres.py::test_unpublished_policy_revocation_closes_disclosure_during_custody_outage \
    tests/integration/test_recovery_disclosure_action_postgres.py::test_disclosure_claim_and_approval_are_spent_once_before_acknowledgement \
    tests/integration/test_recovery_disclosure_action_postgres.py::test_disclosure_send_needs_published_claim_and_never_replays_spent_transport \
    tests/integration/test_recovery_approved_action_postgres.py::test_owner_grant_consumption_and_claim_have_custody_before_effect \
    tests/integration/test_recovery_history_work_postgres.py::test_requester_republishes_exact_approval_and_spends_it_with_claim \
    tests/integration/test_recovery_approved_acceptance_postgres.py::test_owner_approval_consumption_and_task_acceptance_share_independent_custody \
    tests/integration/test_disclosure_postgres.py::test_sender_cannot_supply_consent_or_change_original_authority_identity
```

Six cases pass in the 76 percent retry. The provider reaches delivery and the
owner grant. Its first affected decision read returns `temporarily_unavailable`
at line 119. Pytest stops at six passes and one failure in 540.02 seconds.
The last case passes alone in 59.62 seconds on the same package.

```sh
run_group targeted --junitxml=/tmp/mycelial-ticket45-28d067f-legacy-consent-linux.xml \
    tests/integration/test_disclosure_postgres.py::test_sender_cannot_supply_consent_or_change_original_authority_identity
```

### Provider decision read retry

The installed provider can return 503 after acceptance SQL commits and
before its terminal proof is ready. Run a second isolated observer on
`28d067f` after the polling failure. Keep the service image, custody capacity
and fixture resources. The observer caps each of six boundaries at two fault
markers. It records only an allowlisted code, status and SQLSTATE.

```sh
limactl copy /tmp/mycelial-ticket45-approved-provider-get-28d067f-overlay.tar \
  mycelial-qualification:/tmp/mycelial-ticket45-approved-provider-get-28d067f-overlay.tar
caffeinate -i limactl shell mycelial-qualification bash -s \
  < /tmp/mycelial-ticket45-approved-provider-get-28d067f.sh
```

The observer run passes in 97.40 seconds and does not reproduce the GET
fault. Its result gives no internal code for the earlier response. The next
fixture retries only `temporarily_unavailable` with status 503. Its polling
cutoff stays at 12 seconds. It still requires the original unexpired grant,
exact accepted task, one signed combined capsule and restart replay.

```sh
git diff --name-only 28d067f 87266fd
git diff --exit-code 28d067f 87266fd -- src tools deploy pyproject.toml uv.lock
run_group targeted \
    tests/integration/test_recovery_approved_acceptance_postgres.py::test_owner_approval_consumption_and_task_acceptance_share_independent_custody
```

Use the `87266fd` archive and the same installed package procedure. The
uninstrumented case passes in 97.55 seconds. Its wheel and image match all
354 package files, with the same manifest and wheel hashes above.

Native quality also passes at `87266fd` in 198.73 seconds. Pytest passes 525
with 832 opt-in skips in 171.36 seconds. The PR evidence commit changes only
these tracker and review documents. Verify the final tree against the tested pin.

```sh
git diff --name-only 87266fd HEAD
git diff --exit-code 87266fd HEAD -- . ':(exclude).scratch/framework-implementation/**'
git diff --check origin/develop...HEAD
.venv/bin/python docs/contracts/v1/verify_spec.py
```

### Prior cohort evidence

Compare the earlier pinned run with the final fixture pin.

```sh
git diff --name-only 7298750 28d067f
git diff --name-only 7298750 28d067f -- src
```

Only `src/mycelial/services/disclosures.py` changes in the package. That
change and the affected requester and provider boundaries use the new wheel.
The approval, configuration, broker proposal, reconciliation, original claim
and backup export results use `7298750`. The legacy observation uses
`1894660`. The only shared test actor change adds the `inspect` operation.
The unchanged actor inputs exercise the earlier tested branches.

The installed race holds a broker claim while the owner changes policy.
The independent source-volume loss drill replays the exact approval prefix.
Reconciliation exercises the installed continuation ledger and the original
claim. The owner task-view variant and per-owner source-loss permutations
remain outside the selected fault cases.

### Verified matrix cases

| Matrix entry | Verified boundary |
| --- | --- |
| A1 | Owner proposal and grant publication, exact command replay, locally effective expiry and revocation, and replay after PostgreSQL source-volume loss. |
| A2 | No HTTPS effect while proposal proof is pending. One effect after the original action retries with published proof. |
| A3 | Earlier broker claim, atomic owner approval consumption, and independent transport observation before acknowledgement. |
| A4 | No-send when policy changes against a held claim. Separate broker and approval gaps during outage. Exact legacy receipt clock and no resend. |
| A5 | An installed adapter records the authoritative business effect. The continuation ledger blocks on pending proof and accepts the same signed receipt after restart. |
| A6 | Original approval consumption and recipient claim replay. Policy and consent withdrawal close the local decision with private proof pending. |
| A7 | Pending claim proof prevents the transport callback. A separately eligible dispatch proves its claim before the callback. Retry sends no additional data. |
| A8 | Configuration and requester claims consume the exact owner grant. The provider retains one signed combined acceptance and consumption with exact restart replay. |

Eleven cases pass at `7298750`, plus the transport observation at `1894660`.
Seven cases pass at `28d067f`, plus the approved provider at `87266fd`.
Both final runs use the same 354-file package and service image.

The native run skips the 832 opt-in cases. The VM enables the exact listed
case IDs, including two selected legacy broker cases. Other opt-in cases
include sibling fixtures that use the older broker scope list. Hosted Actions
stay skipped under `[skip ci]`. The recorded checks cover installed component
evidence for A55, A77 and A82. Tickets 49 and 50 own restore qualification and
positive use. Topology, Linux isolation, workload and release have their own gates.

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
