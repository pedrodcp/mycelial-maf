# 67: Archive closed epochs

Type: task
Status: ready-for-agent
Blocked by: 49
Milestone: M5
Updated: 2026-12-30

**Known limit until this ticket is done:** one custodian holds at most 100,000 records
(`MAX_RECORDS`). The records of all its streams and all epochs count, closed ones too. At the
limit the custodian refuses new records (`journal_capacity_exceeded`). A planned stop does not
free space.

**What to build:** Move each sealed epoch to a read-only archive with its own size
limit. The design is in the [ticket 49 matrix](../49-epoch-matrix.md), section 9.

## Acceptance criteria

- [ ] After a signed seal and opening, the segments of the closed epoch move to the archive.
  A stop at any step continues safely.
- [ ] An index keeps each transaction ID and record hash, so a spent ID stays spent and a
  parent in an old epoch is found.
- [ ] An archived epoch no longer counts toward the live record limit.
- [ ] The custodian refuses to start if the archive or the index is missing or changed.
- [ ] A restore can still read and verify the full linked history.
- [ ] No code deletes an archived epoch. Deletion needs a separate owner decision.

## Comments

- 2026-12-30: Split from ticket 49. The project coordinator chose this, not the owner. The
  owner can move the work back to ticket 49.
