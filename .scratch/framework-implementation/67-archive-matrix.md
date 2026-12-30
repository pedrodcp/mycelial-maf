# Ticket 67: archive of closed epochs

A closed epoch is a full record book. Today the custodian keeps each old book open on its desk.
This design puts a full book in a locked cabinet with a card index. The desk stays free, and the
custodian can still find each old line.

Status: complete.

## 1. Measured start point

Measured on 2026-12-30 with the smallest real records (fences), in one process:

| Item | Result |
| --- | --- |
| Memory for one record | About 6 KiB |
| Start time for one record | 1.5 ms: read, check the signature and check each rule |
| One append at 8,000 records | 3.6 ms |

With 98,001 of these records, one custodian needed 646 MiB and 170 seconds to start. Larger
records cost more.

**Result:** an archive that is loaded like the live records only moves the problem. The archive
must stay on disk. Memory and start time must depend on the live epoch only.

## 2. Parts

| Part | Content |
| --- | --- |
| Archive directory | New private folder with its own limit `archiveBytes`. Separate from the live segments, the anchors and the baselines. Files are read-only after the copy |
| Archived segments | The exact bytes of the sealed segments. No byte changes, so each signature stays valid |
| Index of one epoch | One read-only SQLite file: the place and hash of each record, each finished transaction ID, each identity that a transaction names, the open intents at the end of the epoch, and the size and SHA-256 of each segment |
| Manifest | Signed with the record key, in the anchor directory. It names the epoch, its first and last sequence, its head hash, its scopes, and the SHA-256 of its anchor and its index. A lost or changed archive is found with it |

## 3. What stays on the desk

- The present epoch.
- The last closed epoch until its opening is durable.
- Each old intent without an end. It keeps its space for its end record and counts toward the
  live limit. After its end, it is an ordinary record of the epoch that holds the end.

## 4. Lookups

The custodian has two kinds of lookup today:

1. By transaction ID. The live ledger answers first, then the index of each archived epoch.
2. A search through all transactions, for example "a stop of this job". Each such search compares
   one identity (job, checkpoint, allocation, content, session or task). The index lists the
   records that name an identity. The custodian reads only these records, checks their hash and
   then uses the present rule without a change.

The live ledger gets the same list of identities (`recovery_journal_ledger.py`). One function
serves both, and there is no function that walks over all transactions, so a rule can't forget
the archive. The list holds every UUID in the data of a record. Tests compare the answers with a
full search, and all tests of the rollover run with and without the archive.

## 5. Move of one epoch

It starts after the signed opening of the next epoch is durable. Each step can stop and continue.

| Step | Action | After a stop |
| --- | --- | --- |
| 1 | Remove an unfinished copy. Copy the segments, and compare each line with the verified record in memory. Read each copy again | The next start begins again at step 1 |
| 2 | Write the index, and sync all files to disk | As step 1 |
| 3 | Write the signed manifest to the anchors | Without the manifest, the live files are still the only authority |
| 4 | Load the archive as a new start would, then remove the live copies of this epoch | With the manifest, the next start checks the archive and removes the rest |

A test stops the move at each single file operation and starts again. If the archive is full, or
a disk error comes before step 3, the live files stay and the custodian continues to work.

## 6. Start and refusal

At its start the custodian checks the signature of each manifest, and the SHA-256 of each
archive file. If a file is missing, extra or changed, it does not start. This
reads the bytes, but it does not check each record again: step 1 did that, and the hash proves
that nothing changed since then.

## 7. Restore

A reader still gets each record page from sequence 1. The custodian reads old pages from the
archive. So a restore verifies the full linked history.

The restore has its own limits, because it holds the history in memory: 300,000 records, 512 MiB
and 30 minutes. It uses the same identity lookup as the custodian, so no rule searches through all
records. Custody refuses a record that makes the history of one agent longer than these limits
(`MAX_HISTORY_RECORDS`, `MAX_HISTORY_BYTES`), because a restore could not read it again.

Before this ticket, the limits were 100,000 records, 128 MiB and 120 seconds, but custody did not
apply them. One page of 64 records took 0.2 seconds, so a history of about 35,000 records already
takes all the time (calculated).

## 8. Limits and choices

| No. | Choice | Why |
| --- | --- | --- |
| D1 | No code deletes an archived epoch | The ticket asks for this. Deletion is a later decision of the owner |
| D2 | The archive is optional in the configuration. Without it, all works as today | An upgrade must not change an installed custodian |
| D3 | The archive stays with the custodian, not with the agent | The agent must not be able to change its own history |
| D4 | No command builds an index again. The operator restores the file from a copy | A repair could hide a changed archive |
| D5 | The custodian refuses a history that a restore cannot read | A record that cannot be restored gives false safety |

## 9. Result

One process, 98,001 of the smallest records:

| Item | Without archive | With archive |
| --- | --- | --- |
| Start | 170 seconds | 0.2 seconds |
| Memory of the records | 646 MiB | Only the present epoch |
| Find an archived ID, or add one record | 3 ms | 5 to 6 ms |

The first start with the archive also moves the epoch: 177 seconds in total. The archive has
148 MiB of segments and an index of 19 MiB.

A restore read of 280,015 records in 8 epochs (427 MiB): 9 minutes, 1.4 GiB of memory. The
database accepted 300,000 records of this size in 18 seconds.

## 10. Work packages

1. Done: one lookup for identities, with a comparison test.
2. Done: archive files, index, manifest and the move, with a stop at each step.
3. Done: start checks and record pages from the archive.
4. Done: operator guide, tests with real services, and the measurement.
5. Done: the restore reads a longer history.

## 11. Limits

- An agent stops at 300,000 records or 512 MiB in its complete history. A longer life needs a
  restore that does not hold all records in memory. That is a new design.
- The measurements use the smallest records on one Linux computer. The custodian and the reader ran
  in one process, so there is no network time.
- A separate person or program has not reviewed these packages.
