# 67: Archive closed epochs

Type: task
Status: ready-for-agent
Blocked by: 49
Milestone: M5
Updated: 2026-12-30

**What to build:** Closed epochs stay in the live files of the custodian and count toward its
limit of 100,000 records. Move each sealed epoch to a read-only archive with its own size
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

- 2026-12-30: Split from ticket 49 as the recommended option. The owner has the question and
  can still move this work back.
