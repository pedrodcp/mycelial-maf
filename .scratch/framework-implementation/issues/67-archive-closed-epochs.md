# 67: Archive closed epochs

Type: task
Status: done
Blocked by: 49
Milestone: M5
Updated: 2026-12-30

**What to build:** Move each sealed epoch to a read-only archive with its own size
limit. The design is in the [ticket 49 matrix](../49-epoch-matrix.md), section 9.

## Acceptance criteria

- [x] After a signed seal and opening, the segments of the closed epoch move to the archive.
  A stop at any step continues safely.
- [x] An index keeps each transaction ID and record hash, so a spent ID stays spent and a
  parent in an old epoch is found.
- [x] An archived epoch no longer counts toward the live record limit.
- [x] The custodian refuses to start if the archive or the index is missing or changed.
- [x] A restore can still read and verify the full linked history.
- [x] No code deletes an archived epoch. Deletion needs a separate owner decision.

## Answer

PR: [#151](https://github.com/pedrodcp/mycelial-maf/pull/151) (archive)

PR: [#152](https://github.com/pedrodcp/mycelial-maf/pull/152) (longer history in a restore)

A closed epoch moves to a read-only archive with an index and a signed manifest. With 98,001
records, the custodian starts in 0.2 seconds in place of 170 seconds. A restore now reads 300,000
records in place of 100,000. The history of one agent stops at that limit. Design, results and
limits: [67-archive-matrix.md](../67-archive-matrix.md). Operator guide:
[recovery.md](../../../docs/recovery.md).

## Comments

- 2026-12-30: Split from ticket 49. The project coordinator chose this, not the owner. The
  owner can move the work back to ticket 49.
- 2026-12-30: Claimed. Design and results: [67-archive-matrix.md](../67-archive-matrix.md).
