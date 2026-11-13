# Ticket 31: first available file expiry evidence

Status: existing runtime characterized; three normal/fault cases plus the separate
source-crash case pass. Baseline: `f0b56d6`. No production code, schema or
journal type is added by this slice.

## Corrected requirement and evidence

The first tracer incorrectly required a new `file_local_removed` type and direct
size/collection-hash fields. Its failure (28.49s,
`31-file-removal-protocol-assumption.xml`) is an unsupported protocol expectation,
not evidence of failed unlink or absent signed deletion. Independent Standards
and Spec reviews both identify this mistake and the incorrect comparison against
the artifact proof's accounting rather than the registered-content proof.

The approved design requires a prior bound/obligation and observed completion;
it does not require separate wire names for file storage. Existing
`content_expiry_obligated` and `content_local_removed` records suffice for this
bounded unchanged first-available-file family when joined to its already durable
first plan and availability terminal. The corrected test verifies content identity,
content/metadata hashes, ancestry, original collection/deletion clocks and the
obligation digest. It independently observes actual disappearance from the private
volume and both actual SQL proofs. The generic capsule's `payloadBytesReclaimed`
measures removed provenance metadata, not file length or secure physical erasure.

The first corrected normal case passes (31.62s,
`31-file-removal-first-green.xml`). Its installed source uses the existing owner
file/retention SDK, real runtime PostgreSQL role and TLS, protected custody profile
and a separate private mode-0700 file volume. Custodian/reader use distinct UIDs
and cannot read that private volume. No private bytes or storage paths enter
journal records. Public challenged replay and exact retry after custodian restart
preserve the same evidence without duplicate removal records.

## Real fault characterization

The three-case cohort passes (112.14s,
`31-file-removal-volume-custody-characterization.xml`):

- Normal expiry blocks reads, durably removes names and provenance, then reports
  pending independent evidence until publication.
- A kernel-enforced read-only source volume denies unlink. File/reservation and
  provenance remain, no SQL removal proof or independent removal is produced,
  and the owner status retains `cleanup_failed` even after a no-op publication.
  A later actual writable cleanup succeeds.
- A SIGSTOPped custodian cannot delay mandatory local cleanup. The source poll
  returns within four seconds (before the real journal client's five-second RPC
  timeout), while actual file removal and SQL finalization are observed. A real
  publication attempt fails pending; resume/retry publishes the same source facts.

The final case passes (35.30s, `31-file-removal-source-crash.xml`): hold a real
advisory fault gate at insertion of the
registered-content SQL proof, after actual unlink/directory fsync; kill the source
before the statement can return or COMMIT. Observe no committed proof and the
original reservation while names are already absent. Retry must perform actual
anchored directory fsync and SQL finalization before releasing that reservation.
No permission, clock, journal record or transaction result is fabricated.
The test observes actual reservation/proof behavior through retry; unconditional
retry directory fsync is established by inspecting `PrivateVolume.remove`, not a
separate injected fsync-I/O or power-loss test.

Fresh independent Standards and Spec reviews of the corrected test/harness report
zero actionable defects. Their review occurred before the final source-crash result;
that completed result is recorded above.

## Limits and commands

The fixture dispatch adds only existing public `RetentionStore.publish_recovery`
and owner `status` calls. Optional read-only mounting changes kernel access, not
authority assertions. Existing default mounts and SDK calls remain unchanged.
This trusted owner SDK compatibility seam does not qualify production OIDC,
encrypted-volume provisioning, power-loss durability, reference-host workload or
release behavior. No deletion-scope completeness, source baseline or fresh restored
work is claimed. File floor changes, failed staging, transitive/received lineage,
consent and other payload/configuration/history families remain pending.

Use `run-file-removal-green-linux.sh` for all current file cases, with the existing
installed `mycelial-backup-compat:local` image, local Linux toolchain, TLS PostgreSQL
and distinct-UID custody. The original protocol-assumption output is retained for
history, but its result is not a genuine product red. Source-crash uses the same
command scoped to the `[precommit-source-exit]` node and writes
`31-file-removal-source-crash.xml`. Full native/Linux suites and the final drill
remain ticket work; no hosted Actions run is dispatched.
