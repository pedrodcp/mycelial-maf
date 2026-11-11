# Ticket 26 independent review

Base: `d0026a49ffa63a1f28280b068da6c24f2a9e1c05`.
Final implementation reviewed: `e1f6b7d`.
Diff: `git diff d0026a49ffa63a1f28280b068da6c24f2a9e1c05...e1f6b7d`.

The implement skill invoked the code-review skill's independent parallel
Standards and Spec reviewers, each with a fresh context.

## Standards

Initial finding: default `ArtifactReader.read()` requested 65536 bytes even when
a valid installed profile tightened `chunk_bytes`. This broke default reads,
CLI downloads and exact-upload verification under those profiles. Fixed in
`e79bf5a`: an omitted size resolves to the installed limit. Regression coverage
uses two-byte chunks for reads, CLI get and identical retries.

Final reviewer report:

> Zero remaining Standards-axis findings at `e79bf5a` against `d0026a4`. The default-read correction resolves the tightened chunk-limit failure, with regression coverage for reads, CLI downloads, and exact upload retries.

Standards sources: AGENTS.md, CONTRIBUTING.md, docs/toolchain/README.md,
docs/agents/* and the skill's Fowler smell baseline. No additional documented
breaches or actionable smell findings.

## Spec

The independent Spec reviewer identified the same tightened-chunk issue and
checked the fix at the final implementation commit.

Final reviewer report:

> Zero remaining Spec findings at `e79bf5a` against `d0026a49ffa63a1f28280b068da6c24f2a9e1c05`. The correction resolves configured chunk limits, and the added cases cover default reads, CLI retrieval, identical retries, oversized objects and oversized actual chunks. No additional discrepancies found within the authorized installed compatibility scope.

Sources: ticket 26, approved D4/H2 requirements, Q5 artifact design, Q6 disclosure
protocol, versioned ArtifactManifest/data-profile contracts, and the explicit
installed compatibility boundary documented in docs/toolchain/artifacts.md.

## Final corrupted-chunk correction

A further Spec review confirmed a P2 byte-handoff reporting defect: the reader
advanced its position before final digest verification. A transport catching that
read failure could return normally and cause a false `delivered` receipt. The
real Linux regression reproduced `delivered != unknown` at `e79bf5a`; the original
failure is retained in `evidence/26/26-corruption-red.log`.

Commit `e1f6b7d` verifies the prospective final digest before advancing handoff
position. The existing complete-file regression now corrupts a same-length file,
catches the read failure in its target, and requires `unknown`, a false complete
flag and exclusion of the withheld final chunk from progress.

Both reviewers independently checked the additional delta:

- Standards: "Zero remaining Standards-axis findings at `e1f6b7d`. The new delta
  advances the handoff position only after final digest validation, and its
  regression test covers a transport catching the read failure."
- Spec: "Zero remaining Spec findings at `e1f6b7d` against `d0026a4`. The fix
  checks the prospective final digest before advancing `position`, so a withheld
  corrupt chunk cannot produce `complete=True`. The regression exercises a
  transport that catches the digest failure and verifies the broker records
  `unknown`, not `delivered`."

Final findings: Standards 0; Spec 0. This review is not deployment, sandbox,
workload or release qualification.
