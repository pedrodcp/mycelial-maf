# Ticket 31: expired unclaimed allocation and initial revocation enrollment

Closure candidate: fourteen-file index diff from `27169d6`, exported as
`/private/tmp/31-v40-index-candidate`. The independently reviewed three-file
revocation correction was added in `/private/tmp/31-v40-revocation-candidate`.
Both remain partial ticket work.

## Closure Standards and Spec

Independent fresh Standards and Spec reviewers each reported zero actionable
findings. They checked the initial captured issuance linkage, complete first
closure intent, exact current-primary state/hash/revision, atomic closure/relay,
no cumulative counter mutation, and terminal barriers on slot reuse and claims.
Current peer/membership, profile, authority, permission and resource checks remain.

The old conservative false-429 limitation is resolved for exactly captured,
unchanged revision-1 issued allocations whose acceptance window elapsed without
a claim. The immutable first issuance supplies the spent-unit floor. Claimed,
changed, legacy or uncaptured units gain no fabricated closure evidence. This is
not a rule releasing capacity from unknown effects or elapsed time alone.

## Revocation Standards and Spec

Separate fresh Standards and Spec reviews each reported zero actionable findings.
The source commits its profile enrollment before any custody RPC, under its actual
DB authority and issuer checks. Runtime DB credentials fail an explicit write
privilege check before operator-profile comparison. Enrollment costs 4,096 control
bytes once; each actual denial retains its existing 32,768-byte charge. There is
no denial or completeness grant from enrollment alone.

## Behavioral evidence

The closure red (77.91s) reached a real expired, unclaimed first unit and returned
429 for the second request despite its remaining cumulative allowance. The
implementation retains both spent identities, independently publishes the old
claim-window closure and then issues the second unit: cumulative usage is two,
and exactly the new outstanding slot is held.

The revocation red (14.26s) observed a durable intent and source interruption
before SQL, then an omitted-profile call succeeding with the same operator DB
credentials. Eager durable enrollment denies that call, preserves the original
pending intent and permits the unchanged authenticated retry/concurrent-duplicate
path.

The combined installed Linux candidate passes both cases (87.00s). The isolated
v40 snapshot passes Ruff, formatting and strict mypy (334 files), plus frozen
catalogue compatibility (one case, 1.58s). The combined enrollment candidate also
passes static checks across the same 334 files. Raw XML/log/build evidence is in
`evidence/31/`. The exact selected test command was:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local \
MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1 \
MYCELIAL_RECOVERY_REVOCATION_INTEGRATION=1 \
.venv/bin/python -m pytest \
  tests/integration/test_recovery_accounting_postgres.py \
  tests/integration/test_recovery_revocation_postgres.py \
  -k 'elapsed_unclaimed or operator_revocation_requires' -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-closure-and-revocation-enrollment-green.xml
```

No reviewer ran the VM. Other accounting/closure writers, first fencing enrollment,
complete source baselines, epoch procedures, broader retention and live recovery
remain pending. No nonempty completeness, full-ticket or release claim is made.
