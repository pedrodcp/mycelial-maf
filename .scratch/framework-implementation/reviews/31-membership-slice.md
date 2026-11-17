# Ticket 31: first network membership change capture

Status: four installed cases and affected legacy compatibility pass. No whole-scope coverage. Baseline `e6c9f84`.
Updated 2026-11-16. The protected network SDK and explicitly scoped installed
Linux compatibility harness exercise actual TLS PostgreSQL, runtime roles,
separate source/custodian/reader UIDs and real signed custody. The harness starts
no IdP, so this is not production OIDC qualification.

## Ownership and barriers

Membership management reserves an independently durable typed intent before
its owning SQL mutation. The exact safe before-state, expected revision,
management command digest and original registered identities are bound; the
private reason is excluded. The actual changed clock, safe after-record digest
and membership-event identity/digest are retained atomically with the membership
revision and command ledger. The deferred command foreign key matches the
existing ledger's callback ordering. Publication happens outside SQL locks;
terminal publication and current reauthentication precede acknowledgement.

Permanent enrollment pins the protected profile, actual network database role
and OS UID. Missing profiles fail closed. Agent runtime roles receive no new
network capture-table or helper permissions. Approved status, directory and
configuration-provider use require publication of the exact current revision.
Unchanged legacy approvals have no invented capture history and fail closed
after enrollment; notifications alone grant no authority. A suspended/removed
self-query remains an explicit denial. A publisher may advance one pending relay
without replaying a management command or granting authority.

## Evidence and review corrections

The first genuine missing-capture red takes 12.75s. Initial candidate failures
exposed existing custodian and reader entity restrictions; both now permit
membership references only under the registered network authority. The first
passing installed tracer takes 14.06s and verifies private reason exclusion,
exact before/after hashes, challenged full-prefix replay and restart/exact retry.

The first fault cohort has two passes and a fixture failure (59.38s): the outage
case passed pending-use denials then attempted to stop an already stopped daemon.
The corrected restart step produces three passes in 72.38s. Actual daemon loss
after SQL or actual process exit after independent terminal leave approval
unusable until exact publication recovery. Concurrent retries join one receipt;
later suspension/removal and historical command replay do not grant approval.

Initial Standards review has no hard breach, with one optional duplicated Python
lifecycle map heuristic. Initial Spec review finds historical evidence reuse:
the runtime SQL role can rewind suspended revision 3 to a published approval at
revision 2. The real SQL regression reproduces it in 24.50s. The corrected
owning constraint requires a forward lifecycle, immutable member identities,
scalar/record consistency and relay before-revision/state/clock bound to OLD.
The corrected three-case cohort passes in 76.21s. Fresh Standards again reports
no hard breach. A second Spec review identifies missing retained-receipt signature
verification. A source-local pending marker with copied intent fields and an
invalid terminal signature was accepted by live status (real red, 13.62s).
The correction exposes the existing custody receipt verifier and authenticates
both retained intent and terminal before trusting either. The independent journal,
its records and private keys are never changed by this corruption fixture.
The final four-case Linux cohort passes (92.45s). Fresh Standards and Spec reviews
report zero actionable defects; the optional lifecycle-map heuristic remains.
The separate Python validator and owning SQL lifecycle checks intentionally both
remain explicit; this slice makes no shared abstraction for future lifecycle edits.

The affected legacy network/reader cohort initially has six passes and one
native CLI credential-storage failure (301.31s). That invocation omitted the
documented D-Bus/Secret Service setup. A rerun of that one test with a fresh private
XDG_DATA_HOME and unlocked native Secret Service passes (1 case, 74.56s); no
production login code is changed. Exact commands are retained in
`run-membership-cli-compatibility-linux.sh` and the capture runner.

## Limits

This is a bounded membership change family, not complete revocation capture,
a source baseline, latest-state reconciliation or fresh restored work. Local
observation/conflict floors, the other seven scope families, the fenced baseline,
positive recovery and final disk-loss/whole-ticket validation remain pending.
Catalogue version 48 explicitly excludes local capture progress and preserves
older frozen catalogue pairs. Native catalogue pairing passes in 1.42s; Ruff,
format, strict mypy (369 files), import and contract checks pass at this stage.
Full suites run at the full ticket end; no hosted Actions are dispatched.


## Reproduction commands

On the existing local Linux VM, from its source checkout after syncing this tree:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
.venv/bin/uv sync --frozen --offline --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-backup-compat:local")'
bash .scratch/framework-implementation/evidence/31/run-membership-capture-green-linux.sh
bash .scratch/framework-implementation/evidence/31/run-membership-cli-compatibility-linux.sh
```

The initial legacy command uses `MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
MYCELIAL_DIRECTORY_INTEGRATION=1 MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_network_directory.py
tests/integration/test_recovery_journal_records.py -v --tb=short --no-showlocals
--junitxml=/tmp/31-membership-compatibility.xml`. Its native-store omission and
separate corrected rerun are recorded above; it is not reported as seven passes.

Native commands: `.venv/bin/ruff check .`, `.venv/bin/ruff format --check .`,
`.venv/bin/mypy`, `.venv/bin/python tools/check_imports.py`,
`.venv/bin/python docs/contracts/v1/verify_spec.py`, and
`.venv/bin/python -m pytest tests/test_restore_catalog_compatibility.py -v
--tb=short --no-showlocals --junitxml=/private/tmp/31-membership-native-final.xml`.

## Standards

Final fresh review: no hard documented breach or actionable defect. One optional
Duplicated Code heuristic is the matching Python lifecycle map in `network.py`
and `recovery_journal.py`. The current explicit checks remain; SQL independently
enforces the lifecycle. Tooling-only concerns were excluded from source review.

## Spec

Final fresh review: no actionable within-slice defect after the two independently
reproduced corrections above. Missing whole-ticket families remain explicit,
with no source completeness or restored authority inferred from these results.

Final counts: Standards 0 actionable (1 optional heuristic); Spec 0 actionable.

The two behavior-red XML reports contain pytest trailing spaces. Exact original
bytes are retained in their `.xml.raw.gz` companions (deterministic gzip); readable
XML copies have only trailing line whitespace normalized for repository checks.
