# Ticket31: file-parent provenance and file-control replay review

Fixed point: `36bb911`. Fresh-context reviewers independently inspected the working
diff in recovery_derived_collection, recovery_journal, recovery_journal_custodian,
restore_journal, restore_retention_projection, recovery_file_collection_fixture,
restore_overlay_fixture and the new test_restore_files_postgres tracer. Neither
reviewer edited files or ran tests. Bounded component review only.

## Standards

Zero documented violations and zero actionable heuristic smells. Repeated checks
across source, custody and restore serve distinct trust boundaries. The focused
follow-up confirms that the metadata-only `origins.describe` correction retains
publication/provenance/current-lifetime guards and keeps file bytes behind the
streaming API. Its comment and explicit original/file branches are clear.

## Spec

Zero actionable findings in the bounded source file-parent and passive replay
changes. The metadata-source correction preserves permission, origin, availability
and retention checks at both source parent reads. Signed size/digest/binding facts,
baseline preservation, nullable omitted local fields and conservative holds grant
no new payload use or current authority. Broader ticket scope remains unfinished.

## Result

Standards:0 documented/0 actionable heuristic findings. Spec:0 actionable findings.
Runtime final cohort passes3/3 in195.542s on imagec947aa09: actual file/DB-volume-loss
replay, existing derived-inline precommit-crash retry and broad baseline recovery
compatibility. Fixture source-resume failure, genuine missing file-parent
enrollment red and first candidate's inline-byte API denial are separately kept
in `../evidence/31/qualification.json`. No whole-ticket completeness, current
authority, fresh-work, reference-host or release qualification is established.
