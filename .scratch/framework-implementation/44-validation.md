# Ticket 44 validation

## PR #46 blocker follow-up candidates

The follow-up removes transaction-based quota identities and stages mandatory
cleanup charges within the live storage cap. It uses the existing Linux VM
and exercises the installed wheel and compatible service image.

| Candidate | Archive SHA-256 | Native | Linux |
| --- | --- | --- | --- |
| `9ed867eb2ce505dbbd79558b852a1cc38ec106db` | `9f21faff07aec648f04134831cb0ac7cb9ce84d8eab375e9a8f18bb657649a75` | 525 pass, 813 opt-in skips in 201.83 s. Lock, format, lint, types, imports and contracts pass. | Original collection rollback passes in 24.53 s. Cleanup and refund publication pass in 36.44 s. Both installed network enrollments fail at `fixture_postgres_disk_pressure_80`. Interrupt the superseded cohort after four results at 231.08 s. |
| `6d72d1857b4adf018fbd05529e0ceb37a30d35dc` | `a0da99614a92f735062e1bba0e0cca1d39b0a8847f90eaeb5aba19b355d26ef2` | 525 pass, 817 opt-in skips in 195.67 s. Lock, format, lint, types, imports and contracts pass. | Eight quota cases pass in 285.94 s. This includes both enrollment retries. The broader cohort reports five passes and four failures in 678.78 s. |
| `469de282991c7f4e1d90f601507ae9f8ad86098f` | `3b2090f596d69b34581afc898a228bd3d324ac3f01612e5f5bd2d61f30b587f3` | 525 pass, 819 opt-in skips in 173.11 s. The complete native check takes 202.22 s. | Five focused cases pass in 123.34 s. These cover transient decision results, membership receipts, accounting-only owner content, received results and the due watch. |

The candidate VM starts at 78 percent disk use. Network provisioning reaches
the 80-percent guard before either enrollment request. A proposed cleanup that
included the interrupted run's PostgreSQL volume receives an automatic approval
rejection. The retry preserves fixture containers and volumes. It prunes only
verified unshared build cache and removes two unused compatibility image tags.
The full source archives remain available. Disk use falls to 75 percent before
the next image build and is 77 percent at the start of the retry.

`docker buildx history inspect` identifies the completed build contexts.
`docker buildx du --format=json` checks each cache record before
`docker buildx prune --force --filter "id=$id"`. After checking no containers
use either tag, run the following command on the VM.

```sh
docker image rm mycelial-pr46-9ed867e:local mycelial-ticket44-959a2f2:local
df -P /var/lib/docker
```

The cache records are `i607zur41wzfjvygsx3k3obi7`, `s3ulez8a5y3c57dc6svz3fw46`,
`1iawlb7xj7m04xvbfjg8370t6`, `ilha1hki0rmtfj9e9a0bc3wdv`,
`yo5f0fif9deffhfkcifzbh56h`, `oiufkig27ohsr57huvvb1oa0s`,
`cljle6t58omt9iaizm4awv0mm`, `2xwccdwkdgsnt6ddnegyjzn5e`,
`f4cei4ixu6tcuwtob8wbu4xqi`, `nt0v36x2k15p1lspr41e71ohk`,
`o0nwfu03j9xatytcvo3pnq9e9`, `u9e9h3lkp57ilw1ep5f6eu58r`,
`42a44ipfe1a76m1vftmd1qoab`, `gpjndb2cytqao5anrzlrh0g1q`,
`k15cpfwkgidckxx8b19gut7u8`, `ostb1z6lsjg8elmxg9486qiou`,
`2n4t0b9332by2llgh9bc5vnw0`, `omychlo41ooy47pvwvsivremi`,
`em5tef07pixj65vw8k7w33ely`, `uqkv5fzja998nn1ia9tfbacg9`,
`m4cp1s6dfxc2d0ve1qvnfb4n2`, `ncib534x51gxrqlku7akwj1vc` and
`5hq2qi25cl12v4rotnwyhwosx`.

| Candidate | Wheel SHA-256 | Image ID | Source package digest |
| --- | --- | --- | --- |
| `9ed867e` | `add430cda2922719c954787738652403d8e535294e203514ef39c267440180d5` | `sha256:7fc2845fcb03649e75200893d7827b5f05a7299ca596bad8811c934e5731093e` | `374f6c329ad2df7c739b1275b2cb325096b0816a5bea9e8acd4b690eb85fae2e` |
| `6d72d18` | `5e658067ea28a407c892390a1fde3336be3d33b3c200e51f2003f6aec4d1c328` | `sha256:990ba87739c5c4ecc298fbe9f0182d6ff93d432dd69665c4af62e372ffcc270e` | `6bd3e6a4324a33e402e59ade460f52b4426fca24a7a2ca96abbb31e79982d5bf` |
| `469de28` | `fe34073147a27007aac7151e92a91bf6634d7ea1985d7334ab271104cd902d70` | `sha256:5a1c5b300af8a4348d845a984a3b06cfb3e30cbc75c1b3fb74ff392e0bb80623` | `982a89ec327145243d4746f4b610097cf0a1aef2909183fa152ba48a0f54726c` |

Each candidate matches all 344 installed package files and image package files
to its tracked archive. The verification checks the wheel before pytest.

| `6d72d18` broader failure | Diagnosis and retry boundary |
| --- | --- |
| File completion with live and expired content | Both finish the owning restore and retry checks. The final checkpoint assertion expects `headSequence == completeThrough` and reports `14 == 1`. Three retained setup records hold pending removal intents. The retry verifies this prefix and the exact terminal for the file. |
| Received file collection | The fixture returns SDK HTTP 503 `temporarily_unavailable` while installing deferred task input. Collection intake stays unrun. A single-case run with redacted diagnostics confirms `journal_capacity_exceeded` in 93.90 s. Give that provider 64 MiB of custody instead of 16 MiB. Remove the observer before the pinned rerun. |
| Broker action claim | The fixture returns `journal_forbidden` before HTTPS. The action first-bound reservation needs `deletion` scope. Add it to the fixture producer and reader. Check custody of the exact quota and action before the destination effect. |

## Final blocker follow-up commands

Use source commit `4549048b45869387e9162929f02a0a3a99729bfd`. The archive SHA-256
is `02260ec0bf7412bb297794c658db2dbbb374c7886ed69ed7b8fd7d8b43bc27bd`.
Both independent source reviews pass at this commit. The user keeps decision
results transient. Loss of the holder retains unresolved quota.

```sh
pin=4549048
git archive --format=tar.gz -o "/tmp/mycelial-pr46-$pin.tar.gz" "$pin"
mycelial_repo=$(git rev-parse --show-toplevel)
native_case=$(mktemp -d "/tmp/mycelial-pr46-$pin-native.XXXXXX")
tar -xzf "/tmp/mycelial-pr46-$pin.tar.gz" -C "$native_case"
cd "$native_case"
export UV_CACHE_DIR="$mycelial_repo/.runtime/uv-cache"
"$mycelial_repo/.venv/bin/uv" sync --quiet --frozen --all-groups --offline \
  --no-editable --no-build-isolation --python "$mycelial_repo/.venv/bin/python"
.venv/bin/uv build --wheel --offline --no-build-isolation
.venv/bin/uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py
shasum -a 256 dist/mycelial_maf-*.whl
PYTEST_ADDOPTS="--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-pr46-$pin-native.xml" \
  /usr/bin/time -p .venv/bin/python tools/check.py
```

Copy the same archive to the Ubuntu ARM64 compatibility VM. Its four vCPUs and
6 GiB RAM use the existing toolchain. The 80-percent PostgreSQL guard stays active.

```sh
limactl copy /tmp/mycelial-pr46-4549048.tar.gz mycelial-qualification:/tmp/mycelial-pr46-4549048.tar.gz
```

Run inside the VM under the existing lock.

```sh
pin=4549048
source "$HOME/mycelial-qualification/toolchain-env.sh"
exec 9>"$HOME/mycelial-qualification/.ticket44-validation.lock"
flock -w 120 9
archive="/tmp/mycelial-pr46-$pin.tar.gz"
candidate="$HOME/mycelial-qualification/src/pr46-$pin"
mkdir -p "$candidate"
sha256sum "$archive"
tar -xzf "$archive" -C "$candidate"
ln -s "$HOME/mycelial-qualification/src/ticket44-db4428d/.venv" "$candidate/.venv"
cd "$candidate"
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation
export MYCELIAL_SERVICE_IMAGE="mycelial-pr46-$pin:local"
.venv/bin/python -c 'from tools.service_image import prepare_image; import os; print(prepare_image(image=os.environ["MYCELIAL_SERVICE_IMAGE"]))'
uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"
sha256sum dist/mycelial_maf-*.whl
docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE"
df -P /var/lib/docker
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_FILE_COLLECTION_INTEGRATION=1 MYCELIAL_RECOVERY_RECEIVED_INTEGRATION=1
export MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_RECOVERY_WORKER_RETURN_INTEGRATION=1
export MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION=1 MYCELIAL_RECOVERY_ACTION_INTEGRATION=1
export MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION=1
result=0
run_group() {
    label=$1
    shift
    /usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals \
        -p no:cacheprovider --durations=20 --junitxml="/tmp/mycelial-pr46-$pin-$label-linux.xml" "$@" || result=1
}
run_group reviews \
  tests/integration/test_recovery_payload_planning_postgres.py::test_live_planning_holder_retries_original_condition_before_dispatch \
  tests/integration/test_recovery_authority_quota_postgres.py \
  tests/integration/test_recovery_content_quota_postgres.py \
  tests/integration/test_recovery_reassessment_postgres.py \
  tests/integration/test_recovery_quota_accounting_postgres.py::test_policy_check_rollback_preserves_decision_invocation
run_group core \
  tests/integration/test_recovery_quota_accounting_postgres.py::test_pending_quota_blocks_competing_enrollment_and_exact_retry_reuses_charge \
  tests/integration/test_recovery_quota_accounting_postgres.py::test_enrollment_rollback_reuses_signed_quota_intents_with_a_fresh_proof \
  tests/integration/test_recovery_quota_accounting_postgres.py::test_original_collection_rollback_reuses_signed_quota_intent \
  tests/integration/test_recovery_retention_quota_postgres.py
run_group compat \
  tests/integration/test_recovery_file_collection_postgres.py::test_available_file_survives_custody_outage_and_publishes_retained_completion \
  tests/integration/test_recovery_received_postgres.py::test_received_collection_has_prior_intent_and_available_proof_before_acknowledgement \
  tests/integration/test_recovery_action_postgres.py::test_action_claim_is_independently_durable_before_destination_effect \
  tests/integration/test_live_authority.py::test_administrator_suspension_and_removal_survive_ordinary_storage_pressure
exit "$result"
```

The installed TLS enrollment and received-file custody fixtures use 64 MiB.
The original collection, mandatory cleanup, and authority SDK fixtures use
16 MiB. The planning fixture sets `plannerSeconds=20`. The due-watch test
changes its 600-second interval to 900 seconds after the first intent.

### Corrected fixtures and source identity

`4549048` passes four reviews-group cases. Two cases fail in 159.42 seconds.
The planning replacement receives `journal_capture_pending` while begin stays
unpublished. Check that denial and its unchanged attempt, jobs and claim. The
authority fixture passes a synthetic UUID without version 4 to the signed
policy plan. Register and use a UUIDv4 principal for that case.

`7957116a347ea449e2d4c9daa6da507479788c79` changes only those two test files.
Standards and Spec independently pass this fixture delta. The archive SHA-256
is `38efdaed796c74d07c12beea92df1db5b8e7b5602e763724168ef7dd1e20251b`.

```sh
git diff --name-only 4549048 7957116
git diff --exit-code 4549048 7957116 -- src tools deploy pyproject.toml uv.lock
limactl copy /tmp/mycelial-pr46-7957116.tar.gz mycelial-qualification:/tmp/mycelial-pr46-7957116.tar.gz
```

Run the native command above with `pin=7957116`. For the two Linux retries,
extract the `7957116` archive under the same VM lock. Build and install its wheel
with `uv` and the same frozen environment. Verify both installed package copies
against the new source archive. The original `4549048` image supplies the same
package because production files are identical.

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-pr46-4549048:local
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION=1 MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION=1
/usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
  --durations=20 --junitxml=/tmp/mycelial-pr46-7957116-retry-linux.xml \
  tests/integration/test_recovery_payload_planning_postgres.py::test_live_planning_holder_retries_original_condition_before_dispatch \
  tests/integration/test_recovery_authority_quota_postgres.py::test_stale_membership_event_retry_waits_for_its_quota_terminal
```

### Results and acceptance criteria

| Run | Result |
| --- | --- |
| `4549048` native | 525 pass and 819 opt-in skips in 171.27 seconds. Complete native checks take 196.18 seconds. |
| `7957116` native | 525 pass and 819 opt-in skips in 171.71 seconds. Complete native checks take 197.66 seconds. Frozen lock, format, lint, strict types, imports and contracts pass. |
| `4549048` Linux core | Four pass in 158.62 seconds. Both TLS enrollment cases, original collection rollback and cleanup use independent custody. |
| `4549048` Linux compatibility | Six pass in 330.68 seconds. All three file variants, the 64 MiB received-file fixture, the broker fixture and live authority pressure pass. |
| `4549048` Linux review cases | Four pass. The two fixture failures above occur in the same 159.42-second run. |
| `7957116` Linux fixture retries | Both pass in 69.11 seconds. The run takes 69.76 seconds and exits successfully. The VM starts the run at 78 percent disk use. |

All 16 selected Linux cases pass across these serial runs. Only the two
corrected test files change between the tested commits. The evidence commit
keeps the tested source, tools, configuration and tests intact.

The native wheel, VM wheel and service image match all 344 package files from
the verified sources. The common source manifest SHA-256 is
`84ad083578d31dd96fd9f13d9108705dddf2da379084ac41e595ff334160119d`.
The wheel SHA-256 is
`e1317742414d9f8be529762157995a09af55973819b255e0ddb82e9cef8f77b5`.
The image ID is
`sha256:74d4b1b16542622a34f8222ad916d288871e1cb50d5fe71b70d3649cc665ca84`.

Check the evidence commit before pushing the final PR head.

```sh
git diff --exit-code 7957116 HEAD -- . ':(exclude).scratch/framework-implementation/**'
git diff --check origin/develop...HEAD
.venv/bin/python docs/contracts/v1/verify_spec.py
```

| Matrix criterion | Verified boundary |
| --- | --- |
| Q1 | A fresh SQL transaction reuses the original storage intent after an installed SDK rollback. Pending proof withholds reads and acknowledgements. The exact eligible retry publishes once. The decision, authority, watch and planning cases check the related owning phases. |
| Q2 | Fresh DPoP preserves replay protection and permits the same eligible TLS enrollment. A competing enrollment leaves its membership and publisher usage absent while the original proofs stay pending. |
| Q3 | Cleanup physically removes expired content during custody outage and keeps its charge occupied. It stages 5,120 control bytes. The original business retry succeeds before that staged charge publishes. The signed release incorporates the metadata and gates dependent reuse. |
| Ticket 44 retention and privacy | Signed quota payloads carry numeric bounds and request digests. Synthetic payload bytes and classifications stay out of the journal. File recovery confirms removal and preserves incomplete prefix evidence. |

These runs cover the listed component slices of A55, A77 and A82. Hosted
Actions and other opt-in Linux cases remain skipped. Topology, workload, sandbox
and release qualification stay with their existing gates. Restore stays
quarantined. Apply `0077_retention_metadata` and refresh runtime grants.

## Earlier PR evidence

[PR #46](https://github.com/pedrodcp/mycelial-maf/pull/46) targets `develop`.
The branch starts at `9cc7867738512cf432450bcc23cfdf04e0627974`.
GitHub reports ticket 31 merged in PR #33 and ticket 43 merged in PR #45.
GitHub has no open feature PR when ticket 44 starts.

The [accounting matrix](44-accounting-matrix.md) maps each criterion to its
owning transaction and check. Scope coverage stays empty.

## Early runs and retries

| Source or fixture | Result and correction |
| --- | --- |
| Candidate 1, archive `0793c1f8ae1e59c74af0b6dc4de958ef8203c5b3ced7f4ad81d6968ccdfa1c42` | Linux reports 2 failures and 4 setup errors in 43.27 seconds. The macOS tar adds AppleDouble files that break Java compilation. The goal fixture also registers unsorted scopes. |
| Candidate 2, archive `9157c5ebc71c6f414e12db1c126b73d826a9a900f79e1c17e00b101969539f18` | A metadata-free archive and sorted scopes reach the installed cases. Both capacity cases pass. Two goal commands fail validation because their bodies lack `goalId`. Two allocation cases fail setup and teardown because the fixture omits its candidate default. The run takes 411.78 seconds. |
| Candidate 3, archive `a3446d545af17d71a87b347702fc19ed911457a04b2870e45a17c56e05d43074` | Four goal, planning and renewal cases pass. The quota case reaches enrollment, blocked reuse and exact acknowledgement. The independent restore reader fails. The run takes 176.66 seconds. |
| Candidate 3 quota retries | The disposable network database is dropped and verified absent. The intact journal remains unreachable through the reader in 57.41 seconds. A diagnostic retry identifies the signed page entity check in 50.93 seconds. Add `publication_usage` to the reader's permitted entity families. |
| `e910338` native, first check | Frozen lock, formatting, lint, strict types, imports and contract checks start. Document verification finds a missing local link to this record. Pytest stays unrun. The command takes 23.17 seconds. |
| `e910338` Linux | PostgreSQL's 80-percent disk guard refuses six calls and one setup. Stop this run at 122.77 seconds to preserve the failures and clear fixture disk space. No test reaches accounting behavior. |
| `8f4f761` native | Lock, format, lint, strict types, imports and contracts pass. Pytest reports 523 passes, 810 opt-in skips and one failure in 168.64 seconds. The receiver constructor reads a new store attribute before its existing recovery guard. A focused rerun reproduces the failure in 0.68 seconds. |

The VM retry removes only the candidate environments, the four candidate image
tags and the two disposable containers from the interrupted run.
`docker builder prune --all --force --filter until=1h` clears 211 MB.
`docker builder prune --all --force --filter until=5m` clears 1.058 GB.
Disk use drops to 74 percent. The PostgreSQL disk guard stays enabled.

Use `MYCELIAL_FIXTURE_DATABASE_MIB=512` and `MYCELIAL_FIXTURE_AGENT_CPUS=2` for
these Linux runs. Candidate 1 runs the capacity, allocation and goal modules in
one serial invocation with each module's opt-in. Candidate 2 reorders the same
three modules. Candidate 3 runs the goal and quota modules with their opt-ins.
The quota diagnostics use the same candidate 3 image and the quota module only.
The diagnostic helper reports only the fault code and application file and line.

## Pinned Linux run

Lima uses Ubuntu ARM64, four vCPUs and 6 GiB RAM. The toolchain provides CPython
3.14.7 and uv 0.13.7. The serial run takes the existing instance lock.
It uses independent source and custody roles, keys and storage.

`e9103389cd5a7da5a3e4fdcaab2ec1bb01f50494` supplies the full tracked archive.
Its SHA-256 is `6b1ae6c8d5a95ab6ed0861f8e995ca90856ab47865c2fadae2cd180037e9ac95`.
The compatibility wheel is `6fad41ed50b6bbe770c5fcb106cec2c9ab49fe2e637403e34ba416111b2aad83`.
The image is `sha256:93e98e90f23053d400cafd0cc47d6c6ebfcbb4f078bc21146faa192b97c107ce`.
All 337 installed and image package files match the tracked source.
The sorted file digest list has SHA-256
`5c7c52500fe599604e2456c0ed389aa3a9594814cfd45cab3277d07cb9ff86a7`.

```sh
git archive --format=tar.gz -o /tmp/mycelial-ticket44-e910338.tar.gz e910338
limactl copy /tmp/mycelial-ticket44-e910338.tar.gz mycelial-qualification:/tmp/mycelial-ticket44-e910338.tar.gz
```

Run inside the extracted `~/mycelial-qualification/src/ticket44-e910338` directory.

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
exec 9>"$HOME/mycelial-qualification/.ticket44-validation.lock"
flock -n 9
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-e910338:local
.venv/bin/python -c 'from tools.service_image import prepare_image; import os; print(prepare_image(image=os.environ["MYCELIAL_SERVICE_IMAGE"]))'
uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION=1 MYCELIAL_RECOVERY_WORKER_RETURN_INTEGRATION=1
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY="$HOME/mycelial-qualification/tools/age-v1.3.2-linux-arm64/bin/age"
/usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
  --durations=20 --junitxml=/tmp/ticket44-e910338-linux.xml \
  tests/integration/test_recovery_quota_accounting_postgres.py \
  tests/integration/test_recovery_goal_accounting_postgres.py \
  tests/integration/test_recovery_inherited_allocations_postgres.py \
  tests/integration/test_recovery_capacity_accounting_postgres.py \
  tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
  tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold \
  tests/integration/test_restore_disk_loss.py
```

The goal, capacity and publisher cases use a 64 MiB custody fixture. Capacity
uses the 120-second root offer, 150-second input bound and 210-second work
bound. The admission case uses a 60-second provider acceptance window.
The planning case uses a 20-second planner bound and 45-second acceptance
window. Renewal uses a 20-second fixture interval.

## Corrected checks

The corrected 15-case Linux invocation uses the commands above with
`8f4f761d174c5257c4c22b7c13f6fb0eea4666d9` and image
`mycelial-ticket44-8f4f761:local`. The archive SHA-256 is
`4997bca1788b0dd612f4e542beb71bd7605e59c4b068d8263f15ee3e170f70c7`.
The image is `sha256:afbe98a0be9ec73dc5183d83e7ea280060c744a6140613e4275ca1e4d8d8882e`.
The wheel SHA-256 is `9f87875d396fc49b65a3909b213d2ac482e5a73beba692356d8d9cb364ecd361`.
All 337 package files match the source, installed wheel and image.
The sorted file digest list has SHA-256
`070174c925c2e84155ec58b59ba9703924e12b9c3551fb28ac6e749c26413a7b`.

The serial run reports eight passes and seven failures in 837.98 seconds.
Total process time is 838.79 seconds.

| Cases | Result and next check |
| --- | --- |
| Network quota | Pass. A competing enrollment leaves its membership and publisher usage absent. Exact retry retains the first charge. The independent reader reads both publisher terminals after the test drops the network database. |
| Goal budget, custody loss, plan-step hold and release, renewal, mandatory expiry | All five pass through the captured service or installed SDK. The expiry retry gains a separate regression check at `2af4899`. |
| Inherited issue, stopped observation, narrowed claim | Three fail during source registration with `journal_profile_required`. The host fixture tries to use a source subject enrolled for capture. The retry registers through the installed source using its mounted profile. |
| Configured provider withdrawal | Public SDK returns `temporarily_unavailable` with 503 while the assertion expects `journal_unavailable`. The retry checks the SDK response and preserves the local pending-proof assertions. |
| Capacity admission | The expected denial, restart and original acknowledgement complete. The eligible competitor returns 503 on retry. The retry fixture waits for the original acceptance publication before issuing the competing request once. |
| Confirmed cancellation | Pass. Pending release proof blocks reuse until the original hold publishes. |
| Worker stop and return | Both fail with 503 at initial delivery. The retry uses 64 MiB of custody per captured worker fixture. |
| Restore disk loss | Pass. The installed restore keeps authority in quarantine after source loss. |

Native rerun uses the `16f548535a0ecbc983595019811875082d981b09` archive
on macOS ARM64 with CPython 3.14.7 and uv 0.13.7.
The archive SHA-256 is
`75298287ec3f2a2f3caed304ba6dfc9c8b3c20d6fc697b26cfe9001a5e4fa0ed`.
It preserves the receiver guard before any database or stream activity.
The focused receiver check passes in 4.95 seconds. Frozen lock, formatting,
lint, strict mypy, import boundaries and contract verification pass.
The default suite reports 524 passes and 810 opt-in skips in 167.13 seconds.
The complete check takes 191.33 seconds.
All 337 installed package files match source.
The sorted file digest list has SHA-256
`58de4cfde982777a51a301440121dd56a06775f4fdc1350db83b031fae7e1f1b`.

```sh
mycelial_repo=$(git rev-parse --show-toplevel)
export UV_CACHE_DIR="$mycelial_repo/.runtime/uv-cache"
candidate=$(mktemp -d /tmp/mycelial-ticket44-native.XXXXXX)
tar -xzf /tmp/mycelial-ticket44-16f5485.tar.gz -C "$candidate"
cd "$candidate"
"$mycelial_repo/.venv/bin/uv" sync --quiet --frozen --all-groups --offline \
  --no-editable --no-build-isolation --python "$mycelial_repo/.venv/bin/python"
.venv/bin/uv build --wheel --offline --no-build-isolation
.venv/bin/uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider tests/test_received_results.py
PYTEST_ADDOPTS="--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-ticket44-16f5485-native.xml" \
  /usr/bin/time -p .venv/bin/python tools/check.py
```

## Focused Linux retries

Use the same Linux setup for each archive. After installing the wheel, run
`.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"`.
The helper compares all tracked package and force-included files to the wheel
installation and a fresh service container. The container has network disabled.
Run `sha256sum dist/mycelial_maf-*.whl` and
`docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE"`.

| Source | Archive SHA-256 | Wheel SHA-256 | Service image ID |
| --- | --- | --- | --- |
| `1c494c162b20dae2153d33bb9b9c1c12c561a147` | `e1a220144f84d28bce5700657c8e307a52e2df642a7d99bbcb85875fb35a039b` | `3b8f4ead6ee79377a9d98a704aa723718f53ae1af19970a6db2d73dbd47d5439` | `sha256:bed300c657fbae9e7a02cd185a19497c18b731f815b776b90f740e7b32f1b5c8` |
| `e26d0347767c30958feb7ebbab98e4aed4fd574f` | `dd8aa4cc1e399cc9148ab04d992b561a7886ada345a2e9c91702917292d09d72` | `3b8f4ead6ee79377a9d98a704aa723718f53ae1af19970a6db2d73dbd47d5439` | `sha256:37c7d3e276e2ad034443c754f1fdf8dce5ce26ebd1be68d2172070fefaa9f30d` |

Both runs match all 337 installed and image files to the tracked source. The
sorted digest list is `58de4cfde982777a51a301440121dd56a06775f4fdc1350db83b031fae7e1f1b`.
Both use 512 MiB of fixture database memory and two CPUs per fixture agent.
The first retry starts with 75 percent VM disk use. The second starts at 77 percent.

The `1c494c1` retry passes all four cases in 353.96 seconds. Total process time
is 354.77 seconds. Both worker tests increase test custody from 16 to 64 MiB.
The withdrawal test checks the safe public 503 while proof stays pending. The
expiry test checks the runtime refuses an already-expired evaluation with a gap.

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-1c494c1:local
export MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION=1 MYCELIAL_RECOVERY_WORKER_RETURN_INTEGRATION=1
/usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
  --durations=20 --junitxml=/tmp/ticket44-1c494c1-linux.xml \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_mandatory_goal_expiry_commits_when_the_relay_cannot_fit \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_configured_provider_negative_decision_releases_unclaimed_reservation \
  tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
  tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold
```

The `e26d034` retry uses `flock -w 360 9` to queue behind the first retry.
The inherited fixtures use 64 MiB of custody and the installed requester as the
original-content owner. The capacity test waits for the original acceptance to
publish before its single competing retry.

The retry reports three failures and one setup error in 323.56 seconds. Total
process time is 324.40 seconds. Inherited issuance starts when PostgreSQL's disk
guard measures 80 percent. The stopped-task test sees the open task before
cancellation settles. The narrowing case fails on the policy activation list
before it calls the tightening API. Capacity reaches the original admission
receipt, then sees a provider decline before the capacity-only contender check.
The next run isolates asynchronous acceptance in the admission fixture.
Remove only finished ticket 44's generated VM checkouts and image tags.
Retain the test logs and archives. VM disk use drops to 75 percent with the
80-percent guard still enabled.

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-e26d034:local
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION=1
/usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
  --durations=20 --junitxml=/tmp/ticket44-e26d034-linux.xml \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_inherited_issue_requires_published_parent_and_gates_provider_until_publication \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_first_stopped_task_observation_keeps_continuation_closed_until_settlement \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_narrowed_claim_waits_for_own_proof_and_joins_observation_and_settlement \
  tests/integration/test_recovery_capacity_accounting_postgres.py::test_capacity_admission_waits_for_proof_before_acknowledgement_and_reuse
```

The native `7ff5eeb86df5cf6f4a3280e3d2ec21ff13f0a4a7` run repeats the frozen
installed wheel and `tools/check.py` commands. The archive SHA-256 is
`539648a198631253bafecbdc02c3ddd875989a8f449d248b8cbeea5953f287af`.
The digest list for all 337 installed files has SHA-256
`412dd833ddfe2106441addfddd0391e1defe7e08375039472d59fd7e9f34b840`.
The command passes all quality gates and 525 tests with 810 opt-in skips.
Pytest takes 175.72 seconds. Total check time is 201.45 seconds.
The exact JUnit output is `/tmp/mycelial-ticket44-7ff5eeb-native.xml`.

## Pinned 15-case cohort

`79e689d3fa01c42695a016408a1f0c05700e3f81` supplies the full tracked archive.
Its SHA-256 is `6e3af8ddcfc0b8a407fc411526282204f3e4fe68746b00e39fd32422769b0ca7`.
The Linux installed wheel has SHA-256
`44e647636fc4df513612afffab2b9dc3c87b92108024e9e86d3e0dae43b89c75`.
The image ID is `sha256:f96afba78b9bd3aef08f9760874b60aa0db688762c410049f044d370df91bb5d`.
The installed wheel and image both match all 337 source files. The sorted
digest list has SHA-256 `ebae49aa094829717ee5b0b73eaadee5b42f8b7db6b2e819f4044927de20f456`.
The VM starts this run at 75 percent disk use.

Use the frozen Linux setup and all opt-in flags from the pinned Linux section.
Set `MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-79e689d:local` and take the same
instance lock. The `retries` group uses the four explicit node IDs above.
Run the groups serially. The script retains a failure result and continues to
collect evidence for the other cases.

```bash
test_result=0
run_cases() {
    /usr/bin/time -p .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
        --durations=20 --junitxml="/tmp/ticket44-79e689d-$1-linux.xml" "${@:2}" || test_result=1
}
run_cases planning \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_plan_step_hold_and_release_wait_for_their_exact_terminals
run_cases retries \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_inherited_issue_requires_published_parent_and_gates_provider_until_publication \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_first_stopped_task_observation_keeps_continuation_closed_until_settlement \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_narrowed_claim_waits_for_own_proof_and_joins_observation_and_settlement \
  tests/integration/test_recovery_capacity_accounting_postgres.py::test_capacity_admission_waits_for_proof_before_acknowledgement_and_reuse
run_cases remaining \
  tests/integration/test_recovery_quota_accounting_postgres.py \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_pending_goal_budget_blocks_planner_until_exact_publication \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_custody_outage_preserves_budget_and_same_eligible_request_applies_once \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_standing_renewal_reuses_the_original_interval_after_publication \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_mandatory_goal_expiry_commits_when_the_relay_cannot_fit \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_configured_provider_negative_decision_releases_unclaimed_reservation \
  tests/integration/test_recovery_capacity_accounting_postgres.py::test_confirmed_cancellation_cannot_reuse_pending_capacity_until_publication \
  tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
  tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold \
  tests/integration/test_restore_disk_loss.py
exit "$test_result"
```

The retry fixture keeps both requests pending while the peer API tests capacity
admission. Its scheduler holds asynchronous acceptance and still runs proof
publication. Allocation cases allow the existing 25-second cancellation wait.
The narrowing case reads the installed active limits revision and still uses
the policy SDK for retrieval, registration and activation.

The plan fixture allows two pursued goals and one active step. It uses a
60-second acceptance bound and a 20-second planner bound. It then selects a
five-second acceptance bound for the second step. The test changes a local
receipt signature in the disposable database, restores the original signature,
and retries the same eligible operation.

The cohort passes 13 cases. The planning group passes one in 73.71 seconds.
The retry group passes two and fails two in 395.31 seconds. Capacity admission
and narrowed claim pass. The remaining group passes ten in 553.48 seconds.
The focused quota case verifies publication after source SQL commits.

Inherited issuance reaches the SQL gate. The one-second PostgreSQL lock timeout
releases it before the fixture can stop custody. The stopped-task test observes
confirmed cancellation and keeps the hold during the outage. Its first exact
retry after custody restart still returns public 503. Later checks record the
fault boundary and the remaining proof stages.

The full native suite passes at `79e689d` and `c4df155`. Each run reports 525
passes and 810 explicit opt-in skips. Pytest takes 170.51 and 172.37 seconds.
Total check times are 196.42 and 197.63 seconds. Both runs repeat the frozen
installed wheel command and write JUnit under their commit ID in `/tmp`.

## Replay quota and authenticated rollback

The owner selects separate measurement of transient DPoP replay bytes. The
existing live storage cap and four MiB safety reserve still include the bytes.
Migration `0075_proof_replay_quota` backfills the measurement from retained rows.
It does not change the combined usage. The signed storage quota captures the
business total. Existing backup records keep the combined usage and replay rows.

`730918a423b473ce0807a250271ef6ff1fe3048f` has archive SHA-256
`f2ffceed887f993c9cf4e782cc8087b7ac02162164850f4f3a6e0b9685f372bb`.
The Linux wheel is `83a12d595e34d3d50f5de7d21058b99625b7eb14db64e9fd2980bffd3f05d648`.
The image is `sha256:b28835c79675f77249e923a1804c15909695bd1ae18905592565210a5f8ee264`.
All 339 package files match. Their digest list is
`6060d4a5f9254dfb74755f3187c5c7e8aa6710165f1a914756452d477ea93e06`.
The native quality run passes 525 tests with 811 opt-in skips in 175.21 seconds.
Total check time is 201.01 seconds.

Use the frozen Linux setup and `run_cases` invocation above with this commit ID.
Set `MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION=1`,
`MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION=1`,
`MYCELIAL_AUTHORITY_INTEGRATION=1` and `MYCELIAL_BACKUP_EXPORT_INTEGRATION=1`.
Use the same age path, database memory and CPU settings.

```bash
run_cases quota tests/integration/test_recovery_quota_accounting_postgres.py
run_cases replay \
  tests/integration/test_live_authority.py::test_nonempty_legacy_upgrade_preserves_reason_and_rolls_back_without_payload_headroom \
  tests/integration/test_live_authority.py::test_administrator_suspension_and_removal_survive_ordinary_storage_pressure \
  tests/integration/test_control_backup_export_postgres.py::test_control_families_preserve_safety_state_without_private_json_values
run_cases planning tests/integration/test_recovery_goal_accounting_postgres.py::test_plan_step_hold_and_release_wait_for_their_exact_terminals
```

| Group | Result and diagnosis |
| --- | --- |
| Quota | One passes and one fails in 107.96 seconds. The TLS rollback fixture observes two signed intents and no business mutation. The assertion incorrectly includes the epoch opening record in the count of intents. |
| Replay | Backup compatibility passes. The two authority cases fail in a 124.57-second run. Existing retention migrations add 5,120 control bytes. The pressure case expects 429 when mandatory removal actually commits a restriction and returns 503 pending proof. The next fixture checks the previous migrations, captured gap, durable removal, and absence of a private reason and command acknowledgement. |
| Planning | Fails in 24.84 seconds. Expansion or activation returns the generic `planning_unavailable`. The next candidate enables a test-only diagnostic for the original fault category and line. |

The quota retest uses the `7693e62d80d921d23ae1a59f7eea55d04a3f906e` archive
with SHA-256 `e337db75b81dc7b290caf8a74050dfbe526fc0b158ae42505760c339d6cfe28b`.
`git diff --exit-code 730918a 7693e62 -- src pyproject.toml uv.lock deploy tools`
confirms the runtime and fixture package match. The new checkout uses the same
installed wheel and image. The package verifier confirms all 339 files again.
Wait for the existing VM lock with `flock -w 420 9`.

```sh
python_bin="$HOME/mycelial-qualification/src/ticket44-730918a/.venv/bin/python"
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-730918a:local
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2 MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION=1
/usr/bin/time -p "$python_bin" -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider \
  --durations=10 --junitxml=/tmp/ticket44-7693e62-linux.xml \
  tests/integration/test_recovery_quota_accounting_postgres.py::test_enrollment_rollback_reuses_signed_quota_intents_with_a_fresh_proof
```

The installed TLS case passes in 54.17 seconds. Total process time is 54.39
seconds. SQL rolls back after both reservations. The contender authenticates
with fresh DPoP and receives 503. Source membership, command and business quota
remain at the original values. Start the source again with the same profile.
An exact retry completes both original intents. The next repeat has the same
response and adds no business charge. The independent signed reader confirms
one terminal per intent and no raw request or replay-proof data.

## Cleanup and allocation follow-up

`db4428d73f91d8f0a56f7279bb2f1a3c309192b0` uses archive SHA-256
`0686e4de5fd194aad64779448bb4399e2958b74dd16443977949cd8e907a39e4`.
Its Linux wheel is `f192688966afc25de4332ab59f5cf6ce0bb8470c89f298851f73b8c303d00e51`.
The image is `sha256:a397f1dad56cbd3beb012a1840f6c7a2dad0f1a5339b5c8b03cc833fef4294f1`.
All 342 installed and image files match. The digest list is
`5d729d47b45af27416d146deb0c7cbd1e2012aa53cd790ffd95973cfa17e5cf2`.
The native quality run passes 525 tests with 812 opt-in skips in 171.60 seconds.
Total check time is 196.38 seconds.

The serial run uses the frozen setup above and all listed VM flags. It adds
`MYCELIAL_AUTHORITY_INTEGRATION=1`, `MYCELIAL_BACKUP_EXPORT_INTEGRATION=1` and
`MYCELIAL_PLAN_FAULT_DIAGNOSTIC=1`.
The diagnostic reports only the safe category, file and line when planning fails.

```bash
run_cases planning tests/integration/test_recovery_goal_accounting_postgres.py::test_plan_step_hold_and_release_wait_for_their_exact_terminals
run_cases cleanup tests/integration/test_recovery_retention_quota_postgres.py
run_cases replay \
  tests/integration/test_live_authority.py::test_nonempty_legacy_upgrade_preserves_reason_and_rolls_back_without_payload_headroom \
  tests/integration/test_live_authority.py::test_administrator_suspension_and_removal_survive_ordinary_storage_pressure \
  tests/integration/test_control_backup_export_postgres.py::test_control_families_preserve_safety_state_without_private_json_values
run_cases allocations tests/integration/test_recovery_inherited_allocations_postgres.py
run_cases remaining \
  tests/integration/test_recovery_quota_accounting_postgres.py \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_pending_goal_budget_blocks_planner_until_exact_publication \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_custody_outage_preserves_budget_and_same_eligible_request_applies_once \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_standing_renewal_reuses_the_original_interval_after_publication \
  tests/integration/test_recovery_goal_accounting_postgres.py::test_mandatory_goal_expiry_commits_when_the_relay_cannot_fit \
  tests/integration/test_recovery_capacity_accounting_postgres.py \
  tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
  tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold \
  tests/integration/test_restore_disk_loss.py
```

The planning and installed refund cases pass in 77.01 and 30.84 seconds.
The refund case deletes payload during outage, retains exact occupancy, and
blocks fresh registration during pending proof. Publication permits that same
registration. The independent reader verifies the numeric refund.

The replay group reports three setup errors in 94.06 seconds. PostgreSQL's
80-percent guard prevents those cases from starting. It also prevents two
allocation cases. Narrowed claim passes. The stopped-task fixture finds a
generic signed entry without a `kind` before it reaches reconciliation.
The last retry filters the typed entries and keeps the full sequence checks.
The allocation group finishes in 297.11 seconds. The remaining group passes
all 11 cases in 739.98 seconds. This includes the two quota cases, four goal
cases, two capacity cases, two worker cases and restore quarantine. The whole
cohort records 14 passes, one test failure and five setup errors.

Verify expired build ownership with `docker buildx history inspect` and
`docker buildx du --format=json`. Remove only the following completed build
cache entries. This clears about 988 MB and drops guest disk use to 76 percent.
The database guard stays enabled.

```sh
for cache_id in \
  nwx2rzofrpxrg37f4xyve2y5r hq5duwwfhtaazajvvsh75ggp1 c7sf56gl4up1moepu8y9blw11 \
  zgao4kvh9vy0864w6lw7n61le sbkg7oj66yalsuu94dzl0e0a7 4cekivavetjrko92q8r9abgpr
do
  docker buildx prune --force --filter "id=$cache_id"
done
```

## Pinned retry cohort

`f41d3a58ebd82d9b607480af853d811e52f81b4a` uses archive SHA-256
`774a52ca959517ceee7268a77e3b75d7d8b71b9e9b55e4dc60da5288b66a6919`.
Native `tools/check.py` passes all quality gates and 525 tests, with 812
opt-in skips. Pytest takes 178.51 seconds and the full check takes 204.08 seconds.
The native wheel is `577cadd610ad93def3c9732f1b1c2f4b4c6d9b3e65b88dfca30c9444a123c721`.
Its 342 installed files match source. The sorted digest list is
`c86ba0a732f685b886ca5bbd8f7388b860b623d9e39552eda13361fa30ac3cb9`.
Use the archived native command above with the last candidate ID and JUnit
path `/tmp/mycelial-ticket44-f41d3a5-native.xml`.

The Linux image is `sha256:99250e0c568a7677b00749d1f12189355538cf6fbfc8555368f5d4b34f1c6650`.
The Linux wheel has the same SHA-256 as the native wheel. All 342 installed
and image files match the tracked archive. The VM starts at 75 percent disk use.

Use `flock -w 1200 9`. After the previous runner releases the lock, extract the
new archive. Link the existing frozen dependency environment and reinstall the
fresh wheel. Replace the completed candidate's image tag.

```sh
root="$HOME/mycelial-qualification/src"
ln -s "$root/ticket44-db4428d/.venv" .venv
docker image rm mycelial-ticket44-db4428d:local
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-f41d3a5:local
```

Build, install and verify the new image and package with the earlier commands.
Use the same opt-ins, limits and lock. Set the `run_cases` JUnit prefix to
`/tmp/ticket44-f41d3a5-`. Run the `planning`, `replay`, and `allocations` groups
above, then run these two groups.

```bash
run_cases workers \
  tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
  tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold
run_cases storage \
  tests/integration/test_recovery_quota_accounting_postgres.py \
  tests/integration/test_recovery_retention_quota_postgres.py \
  tests/integration/test_restore_disk_loss.py
```

The planning case passes in 93.28 seconds. It verifies the exact activation
quota acknowledgement, cross-goal reuse, invalid and missing release proofs,
and the same eligible retry after publication. The replay group passes the
legacy migration and backup cases. The pressure test fails on its final
reopen assertion in the 122.77-second process. The removal and repeat checks
already pass. The pending retention gap returns 503 before approval can reopen
membership.

`80d93466c463fe9d9bdbd8372340c183c802c270` corrects only that assertion and
checks the removed membership again. Its archive SHA-256 is
`5a2b37670bf355e96beb5895d4b98603a1fe0686ce8d3d181c018cfeaae277ac`.
`git diff --exit-code f41d3a5 80d9346 -- . ':!tests/integration/test_live_authority.py'`
confirms the production sources and all other tests match. The pressure-only
runner stops while waiting for its lock. The final group below runs that case.

The allocation group passes issuance, withdrawal and narrowed claim in
479.04 seconds. The stopped-task case retains the signed observation intent
but returns internal `storage_unavailable` before any terminal. Migration
0044 requires accepted work to open continuation. Its trigger rejects the
valid held observation for an already stopped task. The source transaction
rolls back. The forward migration keeps the hold and accepts the closed state.
The revised trigger also checks Boolean fields and rejects missing decision
states. A fresh fixture applies the migration before the exact retry check.
Both worker cases pass in 294.58 seconds. The storage group passes all four
cases in 180.60 seconds. The full cohort records 12 passes and two failures.

## Final trigger and pressure retries

`959a2f29568ff217b4a1ea5bafdebfc33ba2d013` has archive SHA-256
`f62df15db415b8cf5c4cd75f0caf77c49a5e1db21720fd47e10afdf0e5024d8a`.
The native and Linux wheel SHA-256 is
`ca0eb20aa4707be25c2b6be2343b3430b4aa233e061d300ac8ec70b587ff200d`.
The Linux image is `sha256:11d2d7b4d774afc600eae854f8dc5daa1254507fa4e41cb91785abf46dbe8832`.
All 342 installed and image files match the final production source. The
digest list is `7bcb1019d32333498b02857f56b89e69013a8938500c2abf90b73ff128616a84`.
Native checks pass 525 tests with 812 opt-in skips. The test run takes 191.96
seconds. `tools/check.py` takes 223.36 seconds. Use the archived native command
with JUnit path `/tmp/mycelial-ticket44-959a2f2-native.xml`.

`git diff --name-only f41d3a5..959a2f2` identifies only the trigger migration
and the pressure assertion. The ordinary case set uses the prior exact pin.
This final group tests the changed acceptance and pressure cases.
Use a fresh source archive, the same frozen dependency directory and a newly
built wheel and service image. Compare the installed files and image to source.

```sh
flock -w 1000 9
root="$HOME/mycelial-qualification/src"
ln -s "$root/ticket44-db4428d/.venv" .venv
docker image rm mycelial-ticket44-f41d3a5:local
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket44-959a2f2:local
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1
```

Use the same build, install, file comparison and `run_cases` commands.
Set the JUnit path prefix to `/tmp/ticket44-959a2f2-`.

```bash
run_cases stopped \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_first_stopped_task_observation_keeps_continuation_closed_until_settlement
run_cases withdrawal \
  tests/integration/test_recovery_inherited_allocations_postgres.py::test_configured_provider_negative_decision_releases_unclaimed_reservation
run_cases pressure \
  tests/integration/test_live_authority.py::test_administrator_suspension_and_removal_survive_ordinary_storage_pressure
```

The stopped-task case passes in 115.58 seconds. Total process time is 116.11
seconds. Outage retains the reservation. After custody returns, the installed
allocation SDK verifies the original observation and settlement. The observed
terminal keeps continuation closed. The settlement releases the hold and
retains the spent request unit.
The withdrawal case passes in 102.39 seconds. Total process time is 103.13
seconds. The test confirms a negative provider outcome never opens continuation.
The pressure case passes in 72.15 seconds. Total process time is 72.77
seconds. Exact suspend retry succeeds at the payload ceiling. Mandatory
removal keeps the safe state and records pending proof. Reopening receives
503 and the installed API returns the same removed membership.

All 14 selected Linux cases pass across the `f41d3a5` cohort and the final
reruns. The final group passes both cases that fail in the earlier cohort and
repeats the successful withdrawal case. The pinned archive and installed
comparisons identify the exact tested sources for each group.

The evidence-only commit follows the tested source. Confirm the final PR keeps
the same production sources, tests and tools with this comparison.

```sh
git diff --exit-code 959a2f2 HEAD -- . ':!.scratch/framework-implementation/**'
```

## Fault matrix and lock time, 2026-12-29

These cases close the two parts that stayed open: the faults of the goal, plan, allocation and
capacity rows, and the time of the locked recheck. The product code did not change. The base is
`develop` after PR 105. The machine is a Linux x86-64 container with four CPUs, Python 3.14.11,
PostgreSQL 17.12 and Docker. Each case runs alone, with an image of the same source.

```sh
export MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION=1
export MYCELIAL_RECOVERY_ACCOUNTING_RECEIPTS_INTEGRATION=1
export MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION=1
python -m pytest \
  tests/integration/test_recovery_accounting_faults_postgres.py \
  tests/integration/test_recovery_allocation_faults_postgres.py \
  tests/integration/test_recovery_capacity_accounting_postgres.py
```

The nine cases of the first two files pass in one run of 788 seconds. After that run the stop case
gets its expired deadline, and the allocation case gets the loss of its source database. These
three cases pass in 207 seconds. The new capacity case passes in 117 seconds. The two older
capacity cases do not change here; full run 52556303862 on GitHub passes them.

The [fault coverage table](44-accounting-matrix.md#fault-coverage) names the case of each row.

### Time of the locked recheck

`test_full_capacity_recheck_stays_below_the_safety_lock_wait` fills the relay table to its limit
of 4,096. It copies a real signed relay, so each row has a real size. It then runs the installed
recheck five times under the storage lock. A second connection waits for the same lock, as a
safety change does. The limit of that wait is one second.

| Recheck | Rows | Largest row | Longest lock | Longest wait |
| --- | --- | --- | --- | --- |
| Released goals, with the count of pursued goals | 4,067 | 3,759 bytes | 0.22 s | 0.22 s |
| Released plan steps | 4,058 | 5,977 bytes | 0.40 s | 0.40 s |

Signature checks are not in these times, because they run before the lock. The copies have no
valid signature of their own; the test therefore takes the expected digest from the database. The
query planner has current statistics. A slower or busy database needs its own measurement.

## Evidence by exit criterion

| Criterion | Verified evidence and remaining scope |
| --- | --- |
| 1. Finite matrix | The matrix identifies every owner group and the existing ticket 31 slices. The later follow-up completes the quota owners. |
| 2. Ordering | Installed quota, planning, capacity and refund cases verify exact pending proof and blocked dependent use. Gap handling preserves mandatory expiry and deletion. The later follow-up completes cleanup metadata and quota owners. |
| 3. Behavior and source loss | TLS enrollment verifies a true SQL rollback, a competing denial and the same eligible fresh-proof retry. Capacity and quota source-loss cases remove disposable databases. The installed restore keeps authority in quarantine. The fault coverage table names each entry. |
| 4. Data and privilege | Signed custody reads confirm typed numeric facts and absence of private endpoint and body values. The source roles and restore readers use separate keys. The expired-data and aggregate cases enforce the tested limits. The locked recheck stays below its one-second limit. |
| 5. Checks and review | Native quality, serial Linux results and independent Standards and Spec reviews are recorded here. The review record has no open finding. |
| 6. Restore quarantine | The installed source-loss checks keep signed `coverageScopes` empty. The disk-loss case keeps restored work quarantined. |

## Coverage limits

Hosted Actions, workload, topology, isolation, soak and release qualification
stay outside this run. The ticket contributes producer evidence for portions of
A55, A77 and A82. Ticket 49 owns epoch linkage. Ticket 50 owns restored work.
