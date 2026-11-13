# Ticket 31: first owner-original file collection

Frozen candidate from `98a7590`, exported as
`/private/tmp/31-v43-index-candidate`. This records one owning-boundary slice,
not whole-ticket completion.

## Standards

Fresh independent review reports zero hard standards breaches. One optional
duplication finding concerned reconstruction of the first manifest/metadata and
the same three hash checks. A focused `_verified_values(plan)` helper closes it;
policy, revision, expiry and local-floor checks remain at admission. Focused
read-only re-review reports no new issues.

## Spec

Fresh independent review reports zero actionable findings in this slice. It
inspected intent before staging and bytes, atomic staging relay, actual verified
file publication before availability/completion SQL, terminal acknowledgement
and read barriers, stable retry clocks, historical completion, schema catalogue
compatibility and custody-free mandatory cleanup.

## Evidence and limits

The genuine feature red reached an actual gated `payload.artifacts` insertion
before SQL commit or file copy and found no independent first plan (8.93s).
The frozen implementation passes that same installed Linux tracer (14.77s):
the first plan survives source interruption and SQL rollback; exact retry keeps
its first clocks, metadata/manifest/binding hashes, content identity and deadline
before returning a checksum-verified readable file. Source and independent
custody use separate volumes and genuine registered UIDs.

The frozen candidate passes Ruff, formatting and strict mypy across 346 files,
plus native frozen catalogue compatibility (one case, 1.46s). Exact installed
command is in `../evidence/31/run-file-first-plan-green-linux.sh`; raw red/green
logs, XML and image-build output are retained there.

The frozen review candidate passes all three installed cases together (79.21s),
including exact public restore-prefix replay, actual post-availability custody
outage with retained file/quota/completion and denied fresh reads, and real expiry
plus physical cleanup while custody is stopped. Historical publication then
retains the exact completion and returns current expiry without recreating bytes.
Expanded characterization re-review reports zero actionable findings. Ruff,
formatting and strict mypy pass across 346 files; frozen catalogue compatibility
passes (one case, 1.39s). Exact cohort command is
`../evidence/31/run-file-completion-outage-linux.sh`.
Only owner-original files are covered here. Broader source capture, completeness,
live reconciliation and final whole-ticket validation remain pending. These local
component checks do not establish reference-host or release qualification.
