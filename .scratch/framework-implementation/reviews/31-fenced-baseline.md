# Ticket 31 fenced baseline review

Fixed point: `d5eb4a1`; reviewed the staged baseline changes in the working tree.
Two fresh-context read-only reviewers assessed Standards and Spec separately.
Neither changed files, ran services or ran tests.

## Standards

One P2 was found: the custodian compared registered manifest and file size only
on a cache miss. A protected registry change could bypass those comparisons with
a warm cache. The actual Linux regression fails in13.415s. Both comparisons now
run on every lookup, before registry-floor advancement; corrected run passes
in16.256s. Final source review reports zero remaining actionable findings.

## Spec

Zero actionable findings within the explicit staged baseline scope. The final
test separately denies an all-scope producer by role and a limited reader by
scope, requires a baseline larger than the1024-byte test chunk, and reconstructs
actual bytes after destroying the source volume and deleting the source file.
The final oracle was separately reviewed and passes in23.092s on image67f48c1f.
Unknown intent remains reserved; coverageScopes stays empty and stateRoot null.

The baseline hash proves a registered historical artifact, not current owning
coverage or safe execution authority. Qualified epoch activation, complete
owning capture, verified suffix replay and current live reconciliation remain
required for full ticket31. Prepared-transaction rejection is implemented but
not separately fault-qualified here. No physical stopping proof is inferred
from fencing PostgreSQL connections.

## Verification

Full native239 passed/604 explicit skips. Actual Linux baseline1/1, journal
compatibility2/2 and normal export/private-table-denial1/1 pass. Earlier setup
errors, genuine reds and intermediate greens are preserved independently in
`../evidence/31/qualification.json`. The first export compatibility attempt hit
the fixture's existing80% disk-pressure gate; the unchanged test/image passed
after guarded build-cache cleanup, with images/containers/volumes unchanged.
These are local component results, not reference-host or release qualification.
