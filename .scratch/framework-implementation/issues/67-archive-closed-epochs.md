# 67: Archive closed epochs

Type: task
Status: in-progress
Blocked by: 49
Milestone: M5
Updated: 2026-12-30

**Known limit until this ticket is done:** a restore reads at most 100,000 records of one
history, closed epochs included. So custody refuses a longer history. With an archive, closed
epochs use no memory and no start time, and they do not count toward the live limit.

**What to build:** Move each sealed epoch to a read-only archive with its own size
limit. The design is in the [ticket 49 matrix](../49-epoch-matrix.md), section 9.

## Acceptance criteria

- [x] After a signed seal and opening, the segments of the closed epoch move to the archive.
  A stop at any step continues safely.
- [x] An index keeps each transaction ID and record hash, so a spent ID stays spent and a
  parent in an old epoch is found.
- [x] An archived epoch no longer counts toward the live record limit.
- [x] The custodian refuses to start if the archive or the index is missing or changed.
- [ ] A restore can still read and verify the full linked history.
- [x] No code deletes an archived epoch. Deletion needs a separate owner decision.

## Comments

- 2026-12-30: Split from ticket 49. The project coordinator chose this, not the owner. The
  owner can move the work back to ticket 49.
- 2026-12-30: Claimed. Design and results: [67-archive-matrix.md](../67-archive-matrix.md).
  Packages 1 to 4 are built. Package 5 makes the restore read a longer history.
