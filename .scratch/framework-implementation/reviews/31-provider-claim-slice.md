# Ticket 31: independently retained provider claim

Frozen fifteen-file candidate from `d85388e`, exported as
`/private/tmp/31-v41-index-candidate`. Derived-content work began only after this
coherent export and is excluded from its qualification.

## Standards

Independent fresh review reports zero documented-standard breaches and zero
material smell findings. Current provider/identity, membership, profile, typed
input, resource and restricted runtime-grant checks remain at their boundaries.

## Spec

Independent fresh review reports zero actionable findings. The first claim clock,
IDs, hashes, spent floor and policy/limits revisions are independently pinned.
The source atomically commits its claim and immutable relay, then obtains terminal
custody before returning authority. Pending claims block dependent consumers;
historical publication and current admission are separate checks. Exact retries
preserve spending, holds and metadata. Both reviewers performed read-only source
inspection without running tests or the VM.

## Evidence and limits

The actual behavior red (75.47s) observed a successful provider claim with zero
independent claim commits. The unchanged installed tracer passes (70.04s) after
implementation: one full first intent/terminal, matching claim clock/provider/
binding, held unknown reservation, and unchanged cumulative spending. Custodian
restart plus a new source process returns the exact same claimed record with no
additional quota charge or journal transaction. Its existing pre-publication
provider denial checks still pass in the same case.

The frozen candidate passes Ruff, formatting and strict mypy (337 files), plus
native frozen catalogue compatibility (one case, 1.40s). Raw logs/XML/build output
are in `evidence/31/`. The selected installed command was:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local \
MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 \
.venv/bin/python -m pytest tests/integration/test_recovery_accounting_postgres.py \
  -k committed_issuance -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-allocation-claim-capture-green.xml
```

This slice covers unchanged, captured initial goal-plan issuance. Other claim
variants, changed inherited restrictions, acceptance/continuation and broader
accounting/retention writers remain pending. Source coverage remains empty and
restored work remains quarantined. No full-ticket or reference-host release claim.
