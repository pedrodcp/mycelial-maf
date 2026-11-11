# Ticket 26 local observations

- The initial native tracer failed at import because the artifact module did not
  exist (`native-red.log`). No runtime functionality was inferred from contracts.
- The initial real Linux owner-upload test failed closed because the new artifact
  tables lacked runtime grants. The explicit operator grant list now includes
  only the required artifact journal/manifest DML and stream-slot operations.
  The original failure is retained in `26-components-first.log`.
- The first corrected component run passed nine artifact cases. The expanded run
  adds real SQL rollback, ENOSPC, abrupt process exit/restart, current owner-scope
  withdrawal and complete file disclosure. Original intermediate results remain
  distinct from final implementation verification.
- Independent Standards and Spec reviews found the same tightened-chunk default
  issue. `e79bf5a` fixes it and adds two-byte read/CLI/idempotent-retry and actual
  chunk/object bound cases. Both reviewers reconfirmed zero remaining findings.
- The completed 42-case component matrix and full quality originally passed at
  `e79bf5a`. Final review then identified the corrupt-final-chunk handoff defect:
  a handled read error could falsely produce a delivered sender receipt. The
  new real regression reproduced that failure. `e1f6b7d` advances position only
  after digest verification; its final-source fault check and native/Linux full
  quality/build reports are separate from the preserved 42-case matrix.
- The first native build used uv's default cache outside the writable roots and
  failed before building (`native-build-first.log`). Repeating with the documented
  writable `UV_CACHE_DIR=.runtime/uv-cache` succeeds. Archive inspection confirms
  no `.runtime` or `.venv` tree is included.
- Linux evidence uses the existing 4-vCPU/6-GiB/32-GiB local VM and pinned service
  fixtures. It is component compatibility evidence, not reference hardware,
  physical encryption, supported deployment, Linux isolation or release evidence.
- No hosted Actions run, paid infrastructure, merge or deployment is part of this
  ticket. The requested stop is creation of the feature PR into `develop`.

Readable failed-corruption reports trim trailing whitespace only. Exact original
bytes are preserved in `26-corruption-red.raw.log.gz` and
`26-corruption-red.raw.xml.gz`, with uncompressed SHA-256 in
`raw-red-sha256.json`.
