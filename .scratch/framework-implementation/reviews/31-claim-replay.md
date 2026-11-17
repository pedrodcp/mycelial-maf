# Ticket31: recoverable claim controls review

Fixed point: `5a64abf`. Separate fresh-context reviewers inspected the working
diff in recovery_journal, recovery_allocation_claim, restore_allocation_projection,
test_restore_accounting_postgres and recovery_accounting_fixture. Neither reviewer
edited files or ran tests. This is a bounded component review.

## Standards

No actionable documented-standard violations or heuristic smells found. The
strict frozen numeric catalogue, compatibility unions, explicit source CAS and
replay branch follow existing repository patterns. Record the required
`MYCELIAL_RECOVERY_LEGACY_CLAIM_IMAGE` and pinned legacy image in validation
configuration. Runtime evidence is recorded separately.

## Spec

No actionable findings. The new variant retains exact numeric controls while
preserving immutable first claims, old signed shapes and retry identity. All
request/intent/receipt/terminal paths preserve the variant; source SQL repeats its
facts, and incomplete legacy history still preserves earlier accounting. The
tracers cover actual source exit after SQL before terminal, custody restart,
original-clock retry and genuine old-image/current-source compatibility.

## Result

Runtime follow-up corrected only the rollback test oracle: after a deliberate
intermediate publication, failed replacement must preserve that last view rather
than the initial view. No runtime implementation changed after review. The normal
and legacy cases pass; the corrected interrupted changed-limit case passes on the
same image. Original failure artifacts remain separately retained.

Standards:0 material findings. Spec:0 actionable findings. Consult
`../evidence/31/qualification.json` for actual commands, results and the explicit
source-fencing/SDK compatibility limits. No whole-ticket completeness, live
restored-work or release qualification is established by this review.
