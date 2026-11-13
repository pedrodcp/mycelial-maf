# Ticket 31: captured local-original derivation

Frozen sixteen-file candidate from `2430f4e`, exported as
`/private/tmp/31-v42-index-candidate`. A duplicate documentation heading is also
removed. This is a slice review and qualification record only.

## Standards

Zero documented-standard breaches. One material heuristic: possible duplicated
parent-binding predicates in custody and restore replay. Both independently
check producer/key, owner and classification around the shared clock/floor
validator. A shared pure binding validator is the review-stage follow-up; each
boundary must retain its own ledger traversal and error mapping.

## Spec

Independent fresh review reports zero actionable findings. Exact authenticated
captured local-original parents, first metadata and clock, inherited deadlines,
post-I/O source/policy checks, atomic payload/lineage/relay, terminal read barrier,
cross-kind target collision and replay joins were inspected. No raw classification
or bytes enter custody. Both reviewers performed read-only inspection without VM
or behavioral runs.

## Evidence and limits

The actual missing-plan red fails at the real precommit SQL gate (12.29s).
Implementation passes that tracer (17.08s): two captured originals with different
absolute bounds, a derived target requesting a longer deadline, independent first
plan before source interruption, actual rollback, and retry retaining the same
clock/hash/ancestry and earliest inherited bound before readable return.

The frozen candidate passes Ruff, formatting and strict mypy (341 files), plus
native frozen catalogue compatibility (one case, 1.35s). Raw logs/XML/build output
are in `evidence/31/`. Selected installed command:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local \
MYCELIAL_RECOVERY_DERIVED_COLLECTION_INTEGRATION=1 \
.venv/bin/python -m pytest tests/integration/test_recovery_derived_collection_postgres.py \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-derived-first-plan-green.xml
```

This covers inline derivation from committed captured local originals. Task, file,
transitive and other unbound provenance variants still need capture. Source
completeness, broader recovery reconciliation and final whole-ticket validation
remain pending; no reference-host or release qualification is claimed.

The review-stage shared pure parent-record validator closes the duplication
finding. Custody and restore retain separate traversal, commitment/removal checks
and fixed error mapping; serialized models are unchanged. Read-only re-review
reports no new findings. The expanded installed characterization passes (17.49s)
through both custody and public restore-prefix replay as the actual reader UID.
It verifies the exact seven signed records and challenged mechanical completeness,
while explicitly asserting empty coverage and absent baseline/state root. Static
checks pass across 341 files. This is existing-behavior/refactor verification,
not an invented feature red.
