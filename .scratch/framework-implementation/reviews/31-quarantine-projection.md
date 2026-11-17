# Ticket31 passive quarantine projection review

Fixed point: `f401b74`. Fresh-context read-only Standards and Spec reviewers
inspected the new projection SDK, source/target fixture and extended installed
archive/baseline/journal tracer. No reviewer edits, services or tests.

## Standards

No hard documented-standard breaches. One material duplication judgment:
projection credential sanitization duplicated effective archive inspection.
The review-stage correction extracts `restore_denials.revoke_restored_credentials`
and both callers retain their deep-copy ownership. Existing session expiry
clipping and PostgreSQL negative-infinity handling are preserved. Re-review
resolves this concern and finds no further material issue.

## Spec

No concrete defect or scope creep in this bounded change. Separate passive rows,
revoked local credentials, retained unknown obligations, deferred unsupported
terminals and false readiness/completeness preserve the specified quarantine
boundary. Accepted-prefix validation serializes writers; rows/root/provenance
publish together. Exact generation/holder already in the baseline avoids applying
the delayed terminal twice. Reader pages join root and rows in one SQL snapshot.

Re-review clears shared sanitization, the deferred PostgreSQL constraint-trigger
commit fault and root-bound pagination/denial oracle. The commit-fault assertions
compare prior projection status and coordinator rows. The failed attempt uses
the same business snapshot, so it does not qualify replacing a different root.
Concurrent publication and complete typed replay remain unqualified.

## Evidence boundary

The missing-age-environment setup failure, genuine missing-projection-SDK red,
first green and final/compatibility results are preserved separately in
`../evidence/31/qualification.json` under `quarantineProjection`. The first green
passes51.50s using real encrypted archive/source loss and reader-only inspection.
Final commit-fault/pagination passes60.24s on imaged14088a5; shared archived
worker/session denial compatibility passes84.361s. Full native239 passes/604
explicit skips (216.314s JUnit) with required loopback fixture permission.
Ruff/format/strict mypy416/imports/frozen111-package lock and contract/document
verification2202 files pass. Exact results/commands are in that metadata. Full ticket31 capture,
complete state projection, live safe activation and final PR remain pending.
Local Linux components do not establish reference-host or release qualification.
