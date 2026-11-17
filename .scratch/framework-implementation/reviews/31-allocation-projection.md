# Ticket31: allocation projection and uncertainty review

Fixed point: `1bff5bb`. Reviewed the work-in-progress restore_projection and
restore_overlay_fixture diff plus the new restore_allocation_projection,
restore_uncertainty and test_restore_accounting_postgres modules. Reviewers used
separate fresh contexts and made no edits. The governing approved document is
`../31-design.md`. This is a bounded component review, not whole-ticket review.

## Standards

No documented hard violations or material heuristic smells found. The reducer
keeps reconstruction and per-goal validation together; extracting its branches
would obscure the accounting transaction. The reader SDK binds pagination to
an accepted head and reads its anti-join in one SQL snapshot. Existing pool
statement timeouts bound the query. Current journal types contain no abort phase;
future abort support must extend this reader as part of that protocol change.

The earlier broad cumulative-preservation conclusion was qualified after the
Spec finding below. Focused correction review confirms incomplete replay raises
before opening target write SQL, so a partial in-memory replacement cannot reach
DELETE/publication. The test checks retained pages, usage and stale-head status.
No further Standards finding in the correction; runtime validation is separate.

## Spec

Initial P2: a successfully projected post-baseline issuance could disappear on a
later publication. A changed-limit claim caused the reducer to discard its
prepared goal and use the immutable baseline, reducing known usage and dropping
known allocation/reservation rows. Deferring exact state cannot reset accounting;
this violated D6 and A82. A real successive-publication regression reproduces
usage3 becoming1 on the unchanged candidate (115s).

Correction: incomplete allocation history now raises
`restore_allocation_replay_incomplete` before projection SQL. Accepted evidence
remains durable; the prior root, confirmed charges and holds remain intact and
status exposes the stale projection head. The changed-limits source/provider
branch checks full retained goal/allocation pages and the explicit incomplete
error after a real earlier publication. Focused Spec re-review found no remaining
actionable issue. No tests were run by reviewers.

## Result

Standards:0 material findings. Spec:1 initial P2, corrected;0 remaining actionable
findings. Final runtime results and explicit source-fence/compatibility limits
are recorded in `../evidence/31/qualification.json`. No capture completeness,
positive restored-work, final integrated or release qualification is established.
