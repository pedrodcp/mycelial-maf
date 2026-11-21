# Ticket 44 validation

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

## Coverage limits

Hosted Actions, workload, topology, isolation, soak and release qualification
stay outside this run. The ticket contributes producer evidence for portions of
A55, A77 and A82. Ticket 49 owns epoch linkage. Ticket 50 owns restored work.
