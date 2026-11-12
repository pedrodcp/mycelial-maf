# Validation output paths

The first `run-network-job-green-work-red-linux.sh` cohort completed with one pass,
three failures and one fixture error in 244.48 seconds. Its original XML is retained
as `30-job-fixture-unset-event-network-work-red.xml`. A retry reused the original
stdout path before that baseline stdout was copied; do not treat the retry log as
the original failure transcript. The baseline XML preserves its complete outcomes.

During the retry, the open stdout file was moved to
`/tmp/30-job-none-work-green-retry.log`; the running process continued writing to
that same inode. Its JUnit argument remained the original path. The retry XML is retained as `30-job-none-work-green-retry.xml`
(five passes in 252.72 seconds). The separate
`run-job-none-work-green-linux.sh` reproduces the retry commands with unique paths.
No test input, source, expected outcome or runtime behavior was changed by this
output-path correction.
