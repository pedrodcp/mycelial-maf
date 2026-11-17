# Ticket31 evidence index

No evidence was deleted. This index routes current conservative closeout and the retained historical component/failure records. Older pending-work descriptions do not override the user-directed scope in ticket31 and follow-ups41–50.

## Current closeout

- [Qualification manifest](qualification.json), section `conservativeCloseout`: exact commands, image, source hashes, configuration, durations, failures/skips and partial acceptance mapping.
- [Final native report](31-closeout-final-native.xml) / [log](31-closeout-final-native.log):239passed,616explicit integration skips.
- [Disk-loss report](31-closeout-final-linux-restore_disk_loss.xml) / [measurements](31-closeout-final-linux-restore_disk_loss.log): control RPO2.987445s; read-only RTO13.594212s; each gate3600s; fresh work denied.
- [Final Linux configuration](31-closeout-final-linux-config.json) / [runner](31-closeout-final-linux.py):130cases/40modules on one pinned image, maximum2fixtureprocesses; full run in progress.
- [Deadline regression](31-closeout-deadline-final.xml) / [log](31-closeout-deadline-final.log); [genuine red](31-closeout-deadline-red.log), [wrong initial-head oracle plus compatibility passes](31-closeout-deadline-head-oracle.log) and [safe diagnostic](31-closeout-deadline-diagnostic.log).
- [Review](../../reviews/31-conservative-closeout.md): Standards1P2resolved, Spec0actionable, critical-path sampling limits explicit.

Native sandbox failures, permission-enabled rerun, pre-guard interrupted Linux logs and source/cache manifests are preserved in `conservativeCloseout.resultsSoFar` and its artifact inventory. Active final-run logs are retained only after their module exits; the finished full-run summary will be added here.

Current publication checkpoint: all9 conservative restore modules pass14/14. There are13 terminal modules/41distinct case identities overall;8identities have failures or errors (JUnit phase counts include a call/teardown duplicate). Broader capture regressions and PostgreSQL recovery-mode errors remain unresolved. The130-case run continues; separate serial diagnostics are queued. This is a draft checkpoint, never a whole-suite green or merge-readiness claim.

## Historical component sections

These are component statuses, never whole-scope or A55/A77/A82 acceptance claims. All original filenames, raw gzip records and hashes remain in qualification.json.

| Manifest section | Recorded component status |
| --- | --- |
| `firstTracer` | Recorded commands/results and limits in manifest. |
| `nativeAuthenticationRegression` | passed |
| `lateChecksumGuard` | passed existing guard; no runtime fix required |
| `journalCustody` | passed; mechanics only, no source capture coverage |
| `lostReplyStatus` | passed |
| `journalTerminalReservation` | passed existing guard; no runtime changes |
| `coordinatorCapture` | passed; coordinator acquisition only, no completeness coverage |
| `journalRollback` | passed existing guard; no runtime change |
| `diskLossDrill` | passed existing quarantine implementation; component only |
| `sourceTerminalFailure` | passed existing guard; no runtime change |
| `liveRegistry` | passed after minimal revision-floor correction |
| `catalogueCompatibility` | passed existing SDK guard |
| `v34QuarantineRegression` | passed after source snapshot fixture correction; no runtime change |
| `journalRecordPages` | passed; bounded signed records only, no capture coverage |
| `operatorRevocation` | Passed operator revocation slice and concurrency characterization; revocation scope still uncovered |
| `continuationAdoption` | Recorded commands/results and limits in manifest. |
| `localDiskPressure` | Recorded commands/results and limits in manifest. |
| `separatedDeletionPublication` | passed; partial observations only, no completeness coverage |
| `additionalOwningBoundarySlices` | Partial ticket31 evidence; no complete source coverage or proven-safe fresh work yet |
| `liveNegativeReconciliation` | Passed first unchanged captured root-claim withdrawal and expanded denial/restart cohort; partial source coverage only |
| `firstPolicyAllowedActionClaim` | Passed bounded policy-allowed claim capture, custody recovery/expiry/concurrency, and affected legacy broker/approval compatibility; no whole-ticket readiness |
| `firstApprovedActionClaim` | Passed bounded approved claim capture, concurrent publication recovery, grant withdrawal and affected legacy compatibility; no whole-ticket readiness |
| `firstClaimedActionObservation` | Passed four corrected observation/fault/race cases, approved-action compatibility and eleven legacy checks; no whole-ticket readiness |
| `firstAvailableFileRemoval` | Passed characterization of existing generic deletion protocol; no production runtime/schema/type change required |
| `networkMembershipChanges` | Four installed cases and affected legacy compatibility pass; no revocation-scope completeness |
| `coordinatorRetainedReceipts` | Six installed cases pass; retained evidence integrity only, no complete fencing scope |
| `membershipRetainedHistory` | Five installed cases and focused no-new-intent management assertion pass; no complete revocation scope |
| `originalCollectionRetainedReceipts` | Two collection cases and three affected expiry cases pass; no deletion-scope completeness |
| `derivedCollectionRetainedReceipts` | Four installed original/derived cases pass; no complete deletion scope |
| `fileCollectionRetainedReceipts` | Four installed file cases pass; no complete deletion scope |
| `actionClaimRetainedReceipts` | Malformed-marker claim acknowledgement denied; valid policy/approved claims pass; no complete action scope |
| `actionOutcomeRetainedReceipts` | Two claim/outcome boundary cases and valid outcome compatibility pass; no complete action scope |
| `currentSchemaDiskLossRefresh` | Recorded commands/results and limits in manifest. |
| `allocationObservationRetainedReceipts` | Two installed denial cases and two affected compatibility cases pass; no accounting completeness |
| `allocationClosureRetainedReceipts` | Four installed cases pass; no complete accounting capture |
| `firstLiveAcceptedObservation` | First normal accepted observation and expanded source-loss/cancellation/withdrawal cases pass; no complete capture or restored work |
| `firstCapturedTaskLifecycle` | Final five installed cases pass; final native/static checks pass; no scope completeness or restored authority |
| `firstProviderOwnedAcceptance` | Owning policy-allowed acceptance: earlier six boundary cases, six final affected compatibility cases, final three optimized warm/cold/authority cases and schema50 disk-loss/native/ |
| `approvedProviderAcceptance` | Recorded commands/results and limits in manifest. |
| `firstWorkerLaunchCapture` | Recorded commands/results and limits in manifest. |
| `workerSessionReplacementCapture` | Recorded commands/results and limits in manifest. |
| `workerStopCapture` | Bounded first-finish capture, corrected owner-command response barrier, normal/source-exit cases, affected legacy compatibility and schema54 disk loss pass; no full-ticket or compl |
| `workerReturnCapture` | Bounded return-to-pending capture and all seven new final-runtime cases pass across preserved runs; selected compatibility3/3 and schema55 disk-loss1/1 pass; no full-ticket or comp |
| `workerStopReconciliationCapture` | Source committeda8b81a0; final reconciliation7/7, selected compatibility3/3 and schema56 disk-loss1/1 pass; no full-ticket or complete-scope readiness |
| `workerCheckpointCapture` | Eight distinct checkpoint normal/concurrent/lost-reply/realcustody-outage/source-exit/livecancellation/originalexpiry scenarios pass across preserved runs; retained-state cleanup,  |
| `fencedBaseline` | Staged fenced baseline capture, independent protected registration and authenticated post-loss retrieval implemented; ticket31 remains incomplete |
| `baselineJournalJoin` | Authenticated baseline/full-prefix/suffix join implemented; latest quarantine state projection and whole31 remain incomplete |
| `quarantineProjection` | Passive safe-baseline projection and coordinator-fence replay implemented; remaining typed replay, qualified capture and safe live activation remain pending |
| `identityDenialProjection` | Identity-denial union materialized with truthful clocks and different-root failure/recovery qualification; ticket31 remains incomplete |
| `retentionReplay` | Existing retained-ledger obligations/floors/observed removal replay implemented; complete typed state/capture/live safe work still pending |
| `postBaselineInlineReplay` | Confirmed inline original/derived historical controls reconstructed; whole-ticket replay/capture/live reconciliation incomplete |
| `membershipProjection` | Baseline-anchored network membership revisions replayed; source completeness and live restored authority remain unqualified |
| `recoverableAllocationCapture` | Reconstructible root issuance plan/capsule inputs implemented; allocation projector, complete capture/epochs and live restored work remain pending |
| `allocationProjection` | Confirmed root allocation replay and reader-only pending-intent inspection implemented; incomplete replacement preserves prior accounting. Full ticket remains in progress. |
| `recoverableClaimReplay` | Recoverable changed-limit root claims captured and replayed; genuine legacy claims retain original signed shape and conservative incomplete-replay behavior. Full ticket remains in  |
| `fileControlProjection` | Confirmed file retention/lineage/control replay and authenticated completed-file parents for inline derivation implemented; full ticket remains in progress. |
| `actionControlProjection` | Confirmed broker claim/approval-consumption/receipt projection implemented; original receipts retain effect uncertainty and no operation is repeated. Full ticket remains in progres |
| `checkpointControlProjection` | Checkpoint metadata replay and conservative byte holds implemented; ticket31 remains incomplete. |
| `workerLaunchProjection` | Recoverable first worker launch capture and passive task/job/request/capacity replay implemented. Full ticket remains incomplete. |
