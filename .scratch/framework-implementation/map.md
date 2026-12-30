# Mycelial v0.1 implementation tickets

The approved breakdown has 40 implementation tickets. Recovery follow-ups 41–50
and later follow-ups 51 onward are listed below. Each ticket's `Status:` line is
the single source of truth for its state; the Status column in the tables below
mirrors it, and `tools/check_tracker.py` (run by `tools/check.py`) fails when
they disagree. Dated progress notes and per-ticket outcomes from earlier runs are
kept in [history.md](history.md). The GitHub workflows run on
pull requests since 2026-12-28.

## Source and working rules

Use the [approved specification](../framework/spec.md), its completed Q1–Q7
designs and [release gates](../framework/workload-and-release.md) as the
authority. These child tickets refine the existing seven
[milestone issues](../framework/map.md); those source issues remain unchanged.
The separate directory preserves the existing specification-verification baseline.

Each feature ticket covers its applicable API, SDK/CLI, persistence/execution
boundaries and meaningful security/behaviour tests. Build and identity
compatibility tickets establish the explicitly required foundation first.
Add tests with each slice; final qualification integrates and exercises those
tests against real supported deployments rather than postponing all testing.

`ready-for-agent` means fully specified, not unblocked or implemented. Work the
frontier: claim a ticket only once every listed blocker is complete. Initially
only [01](issues/01-locked-build-and-toolchain.md) is unblocked. After 01,
02 and 03 can proceed independently. Numbering orders blockers first but does
not add dependencies between otherwise independent tickets.

The published blocking edges are exactly those approved by the user. Milestone
labels provide traceability; passing a child does not declare the whole parent
milestone complete. Do not start deferred functionality through an incomplete
boundary: keep it unavailable/fail-closed until its owning ticket lands.

When implementing, follow repository branch/PR rules. Claim a ticket by setting
`Status: in-progress` here and in the ticket, and append progress under its
comments. Once its PR merges, record the outcome/evidence under `## Answer`,
add the `PR:` line and set `Status: done` in both places. Resolve new material uncertainty explicitly rather than
changing the approved scope or silently weakening security.

## Dependency map

| Ticket | Milestone | Blocked by | Status |
| --- | --- | --- | --- |
| [01: Lock the build and verification toolchain](issues/01-locked-build-and-toolchain.md) | M0 | None | done |
| [02: Prove service identity compatibility](issues/02-service-identity-compatibility.md) | M0 | [01](issues/01-locked-build-and-toolchain.md) | done |
| [03: Prove human management login](issues/03-human-management-login.md) | M0 | [01](issues/01-locked-build-and-toolchain.md) | done |
| [04: Start isolated, authenticated services](issues/04-isolated-authenticated-services.md) | M1 | [02](issues/02-service-identity-compatibility.md), [03](issues/03-human-management-login.md) | done |
| [05: Enroll agents and discover exact capabilities](issues/05-membership-and-directory.md) | M1 | [04](issues/04-isolated-authenticated-services.md) | done |
| [06: Deliver messages durably under bounded capacity](issues/06-durable-bounded-delivery.md) | M1 | [05](issues/05-membership-and-directory.md) | done |
| [07: Enforce live authority changes](issues/07-live-authority-changes.md) | M1 | [06](issues/06-durable-bounded-delivery.md) | done |
| [08: Activate and enforce owner policies](issues/08-owner-policy-activation.md) | M2 | [07](issues/07-live-authority-changes.md) | done |
| [09: Broker protected operations with durable intent](issues/09-protected-operation-broker.md) | M2 | [08](issues/08-owner-policy-activation.md) | done |
| [10: Grant and consume single-use approvals](issues/10-single-use-approvals.md) | M2 | [09](issues/09-protected-operation-broker.md) | done |
| [11: Manage root-goal budgets and request allocations](issues/11-root-goal-allocations.md) | M2 | [08](issues/08-owner-policy-activation.md) | done |
| [12: Authorise disclosure through original data authorities](issues/12-original-authority-disclosure.md) | M2 | [10](issues/10-single-use-approvals.md) | done |
| [13: Accept bounded asynchronous work](issues/13-asynchronous-work-acceptance.md) | M2 | [11](issues/11-root-goal-allocations.md), [12](issues/12-original-authority-disclosure.md) | done |
| [14: Execute capabilities in trusted-process workers](issues/14-trusted-process-workers.md) | M3 | [13](issues/13-asynchronous-work-acceptance.md) | done |
| [15: Execute jobs in restricted Linux workers](issues/15-restricted-linux-workers.md) | M3 | [14](issues/14-trusted-process-workers.md) | done |
| [16: Schedule work with safe capacity reservations](issues/16-capacity-and-readiness-scheduling.md) | M3 | [15](issues/15-restricted-linux-workers.md) | done |
| [17: Cancel and expire work with stopping evidence](issues/17-cancellation-and-expiry.md) | M3 | [16](issues/16-capacity-and-readiness-scheduling.md) | done |
| [18: Recover interrupted execution safely](issues/18-execution-reconciliation-and-checkpoints.md) | M3 | [17](issues/17-cancellation-and-expiry.md) | done |
| [19: Delegate accepted work under inherited constraints](issues/19-bounded-delegation.md) | M3 | [17](issues/17-cancellation-and-expiry.md) | done |
| [20: Run approved decision extensions safely](issues/20-bounded-decision-extensions.md) | M3 | [15](issues/15-restricted-linux-workers.md) | done |
| [21: Plan structured goals through approved methods](issues/21-structured-goal-planning.md) | M4 | [18](issues/18-execution-reconciliation-and-checkpoints.md), [19](issues/19-bounded-delegation.md), [20](issues/20-bounded-decision-extensions.md) | done |
| [22: Reassess goals from durable events](issues/22-event-driven-reassessment.md) | M4 | [21](issues/21-structured-goal-planning.md) | done |
| [23: Apply goal outcomes and owner controls](issues/23-goal-outcomes-and-controls.md) | M4 | [22](issues/22-event-driven-reassessment.md) | done |
| [24: Operate standing goals with explicit renewal](issues/24-standing-goals-and-renewal.md) | M4 | [23](issues/23-goal-outcomes-and-controls.md) | done |
| [25: Use observations with provenance and freshness](issues/25-observation-provenance-and-freshness.md) | M5 | [24](issues/24-standing-goals-and-renewal.md) | done |
| [26: Transfer retained artifacts within quotas](issues/26-bounded-artifact-streaming.md) | M5 | [24](issues/24-standing-goals-and-renewal.md) | done |
| [27: Validate results with pinned requester checks](issues/27-requester-controlled-validation.md) | M5 | [25](issues/25-observation-provenance-and-freshness.md), [26](issues/26-bounded-artifact-streaming.md) | done |
| [28: Select collaborators using local performance evidence](issues/28-local-performance-selection.md) | M5 | [27](issues/27-requester-controlled-validation.md) | done |
| [29: Enforce retention and report cleanup accurately](issues/29-retention-and-cleanup.md) | M5 | [25](issues/25-observation-provenance-and-freshness.md), [26](issues/26-bounded-artifact-streaming.md) | done |
| [30: Create authenticated control-only backups](issues/30-authenticated-control-backups.md) | M5 | [29](issues/29-retention-and-cleanup.md) | done |
| [31: Restore verified control records into conservative quarantine](issues/31-quarantined-control-restore.md) | M5 | [30](issues/30-authenticated-control-backups.md) | done |
| [32: Upgrade capabilities and recover administration safely](issues/32-controlled-upgrades-and-admin-recovery.md) | M6 | [28](issues/28-local-performance-selection.md), [31](issues/31-quarantined-control-restore.md) | done |
| [33: Ship both reference applications through public interfaces](issues/33-reference-application-examples.md) | M6 | [28](issues/28-local-performance-selection.md), [31](issues/31-quarantined-control-restore.md), [54](issues/54-received-artifact-ingress.md), [55](issues/55-worker-artifact-input.md), [58](issues/58-peer-artifact-transfer.md), [59](issues/59-peer-result-return.md) | done |
| [34: Qualify supported deployment topologies](issues/34-supported-topology-qualification.md) | M6 | [32](issues/32-controlled-upgrades-and-admin-recovery.md), [33](issues/33-reference-application-examples.md) | in-progress |
| [35: Verify identity, policy, and disclosure security](issues/35-identity-policy-disclosure-security.md) | M6 | [34](issues/34-supported-topology-qualification.md) | ready-for-agent |
| [36: Verify concurrency, outages, and recovery](issues/36-concurrency-outage-recovery-qualification.md) | M6 | [34](issues/34-supported-topology-qualification.md) | ready-for-agent |
| [37: Verify hostile-input and Linux isolation boundaries](issues/37-hostile-input-and-isolation-qualification.md) | M6 | [34](issues/34-supported-topology-qualification.md), [62](issues/62-capture-relay-storage-reclaim.md) | ready-for-agent |
| [38: Measure the three 50-agent workload runs](issues/38-fifty-agent-measurements.md) | M6 | [35](issues/35-identity-policy-disclosure-security.md), [36](issues/36-concurrency-outage-recovery-qualification.md), [37](issues/37-hostile-input-and-isolation-qualification.md), [62](issues/62-capture-relay-storage-reclaim.md) | ready-for-agent |
| [39: Complete the two-hour soak](issues/39-two-hour-soak.md) | M6 | [38](issues/38-fifty-agent-measurements.md), [62](issues/62-capture-relay-storage-reclaim.md) | ready-for-agent |
| [40: Assemble private-preview release evidence](issues/40-private-preview-evidence.md) | M6 | [39](issues/39-two-hour-soak.md) | ready-for-agent |

## Recovery follow-ups authorized2026-11-17

Ticket31 closes on the conservative boundary in its rewritten acceptance table.
Finished guards remain enabled; uncovered scopes keep fresh restored work denied.
The eight producer matrices can be implemented independently after31. Ticket49
integrates their qualified epoch/baseline/latest/live closure; ticket50 owns
positive enablement. No follow-up starts in the31 closeout run.

| Ticket | Milestone | Blocked by | Status |
| --- | --- | --- | --- |
| [41: Complete the remaining deletion capture](issues/41-recovery-deletion-capture.md) | M5 |31 | done |
| [42: Complete the remaining revocation capture](issues/42-recovery-revocation-capture.md) | M5 |31 | done |
| [43: Complete the remaining fencing capture](issues/43-recovery-fencing-capture.md) | M5 |31 | done |
| [44: Complete the remaining accounting capture](issues/44-recovery-accounting-capture.md) | M5 |31 | done |
| [45: Complete the remaining action capture](issues/45-recovery-action-capture.md) | M5 |31 | done |
| [46: Complete the remaining child-task capture](issues/46-recovery-child-capture.md) | M5 |31 | done |
| [47: Complete the remaining session capture](issues/47-recovery-session-capture.md) | M5 |31 | done |
| [48: Complete delivery recovery capture](issues/48-recovery-delivery-capture.md) | M5 |31 | done |
| [49: Link capture epochs and reconcile restored state](issues/49-recovery-epoch-linkage-and-reconciliation.md) | M5 |31,41–48 | in-progress |
| [50: Enable proven-safe fresh work after restore](issues/50-proven-safe-restore-reenablement.md) | M5 |31,41–49 | ready-for-agent |
| [51: Run locked expand/backfill/contract schema migrations](issues/51-locked-schema-migrations.md) | M6 | 32 | ready-for-agent |
| [52: Exercise image rollback, forward repair and drain/migration faults](issues/52-image-rollback-and-forward-repair.md) | M6 | 32, 51 | ready-for-agent |
| [53: Recover sole-administrator access offline](issues/53-sole-admin-recovery.md) | M6 | 32 | ready-for-agent |
| [54: Commit received artifacts as task-bound provider inputs](issues/54-received-artifact-ingress.md) | M5 | 26, 29 | done |
| [55: Stage received artifacts as read-only worker input](issues/55-worker-artifact-input.md) | M5 | 54 | done |
| [56: Stage received artifacts into restricted worker /input](issues/56-restricted-artifact-input.md) | M5 | 55 | ready-for-agent |
| [57: Keep schema-check subprocesses within their limit on slower hosts](issues/57-schema-check-startup-cost.md) | M6 | None | done |
| [58: Transfer disclosed artifacts between agent services](issues/58-peer-artifact-transfer.md) | M5 | [54](issues/54-received-artifact-ingress.md), [55](issues/55-worker-artifact-input.md) | done |
| [59: Return bounded task results with original-authority provenance](issues/59-peer-result-return.md) | M6 | [55](issues/55-worker-artifact-input.md), [58](issues/58-peer-artifact-transfer.md) | done |
| [60: Bound children_state lock work during child confirmation](issues/60-bound-child-confirmation-lock-work.md) | M5 | None | done |
| [61: Capture the retention changes to saved checkpoints](issues/61-checkpoint-retention-capture.md) | M5 | [47](issues/47-recovery-session-capture.md) | done |
| [62: Reclaim the control storage held by published capture relays](issues/62-capture-relay-storage-reclaim.md) | M5 | [48](issues/48-recovery-delivery-capture.md) | done |
| [63: Add the installed delivery proofs that are unit only](issues/63-delivery-installed-fault-proofs.md) | M5 | [48](issues/48-recovery-delivery-capture.md) | ready-for-agent |
| [64: Give every unattended task expiry an owned storage charge](issues/64-unowned-safety-charge-gap.md) | M5 | None | done |
| [65: Reserve ordinary quota changes last](issues/65-reserve-quota-changes-last.md) | M5 | None | done |
| [66: Close open quota reservations](issues/66-close-open-quota-reservations.md) | M5 | [62](issues/62-capture-relay-storage-reclaim.md) | done |
| [67: Archive closed epochs](issues/67-archive-closed-epochs.md) | M5 | [49](issues/49-recovery-epoch-linkage-and-reconciliation.md) | ready-for-agent |

The recovery split adds no dependency edges to original32–40; the explicitly
approved artifact/application blockers 54, 55, 58 and 59 are listed above.
Downstream tickets do not inherit complete
scope coverage or positive restore from31: any downstream acceptance/release
claim requiring the deferred behavior remains gated on41–50 and its own required
qualification. No A55/A77/A82 or later gate is marked passed by this split.

## Source milestone grouping

| Milestone | Child tickets | Source issue |
| --- | --- | --- |
| M0 | 01–03 | [Build/toolchain and contracts](../framework/issues/01-toolchain-and-contracts.md) |
| M1 | 04–07 | [Persistence and identity](../framework/issues/02-persistence-and-identity.md) |
| M2 | 08–13 | [Collaboration and approvals](../framework/issues/03-collaboration-and-approvals.md) |
| M3 | 14–20 | [Isolated execution](../framework/issues/04-isolated-execution.md) |
| M4 | 21–24 | [Goals and events](../framework/issues/05-goals-and-events.md) |
| M5 | 25–31,41–50 | [Knowledge and artifacts](../framework/issues/06-knowledge-and-artifacts.md) |
| M6 | 32–40 | [API/CLI examples and qualification](../framework/issues/07-qualification-and-private-preview.md) |

## Planned acceptance coverage

Every one of the 85 acceptance IDs has at least one responsible child ticket.
These are planned verification responsibilities, not passing test evidence.
The existing [traceability matrix](../framework/traceability.json) maps all
107 requirements to these IDs and the nine release-test families. Each ticket
must implement and report its own applicable cases; integrated gates retain
the full specification requirements even where several tickets share an ID.

| Acceptance ID | Contributing tickets |
| --- | --- |
| A01 | [05](issues/05-membership-and-directory.md), [13](issues/13-asynchronous-work-acceptance.md), [14](issues/14-trusted-process-workers.md), [33](issues/33-reference-application-examples.md), [34](issues/34-supported-topology-qualification.md) |
| A02 | [05](issues/05-membership-and-directory.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A03 | [13](issues/13-asynchronous-work-acceptance.md), [28](issues/28-local-performance-selection.md), [33](issues/33-reference-application-examples.md) |
| A04 | [06](issues/06-durable-bounded-delivery.md), [14](issues/14-trusted-process-workers.md), [18](issues/18-execution-reconciliation-and-checkpoints.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A05 | [32](issues/32-controlled-upgrades-and-admin-recovery.md) |
| A06 | [09](issues/09-protected-operation-broker.md), [18](issues/18-execution-reconciliation-and-checkpoints.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A07 | [17](issues/17-cancellation-and-expiry.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A08 | [10](issues/10-single-use-approvals.md), [33](issues/33-reference-application-examples.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A09 | [12](issues/12-original-authority-disclosure.md), [19](issues/19-bounded-delegation.md), [33](issues/33-reference-application-examples.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A10 | [23](issues/23-goal-outcomes-and-controls.md), [24](issues/24-standing-goals-and-renewal.md), [33](issues/33-reference-application-examples.md) |
| A11 | [21](issues/21-structured-goal-planning.md) |
| A12 | [07](issues/07-live-authority-changes.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A13 | [06](issues/06-durable-bounded-delivery.md), [07](issues/07-live-authority-changes.md), [18](issues/18-execution-reconciliation-and-checkpoints.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A14 | [14](issues/14-trusted-process-workers.md), [27](issues/27-requester-controlled-validation.md), [33](issues/33-reference-application-examples.md) |
| A15 | [25](issues/25-observation-provenance-and-freshness.md), [28](issues/28-local-performance-selection.md) |
| A16 | [33](issues/33-reference-application-examples.md) |
| A17 | [03](issues/03-human-management-login.md), [04](issues/04-isolated-authenticated-services.md), [05](issues/05-membership-and-directory.md), [34](issues/34-supported-topology-qualification.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A18 | [08](issues/08-owner-policy-activation.md), [10](issues/10-single-use-approvals.md), [20](issues/20-bounded-decision-extensions.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A19 | [12](issues/12-original-authority-disclosure.md), [26](issues/26-bounded-artifact-streaming.md), [29](issues/29-retention-and-cleanup.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A20 | [38](issues/38-fifty-agent-measurements.md) |
| A21 | [06](issues/06-durable-bounded-delivery.md), [22](issues/22-event-driven-reassessment.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A22 | [21](issues/21-structured-goal-planning.md), [22](issues/22-event-driven-reassessment.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A23 | [21](issues/21-structured-goal-planning.md) |
| A24 | [05](issues/05-membership-and-directory.md), [34](issues/34-supported-topology-qualification.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A25 | [04](issues/04-isolated-authenticated-services.md), [14](issues/14-trusted-process-workers.md), [15](issues/15-restricted-linux-workers.md), [34](issues/34-supported-topology-qualification.md) |
| A26 | [22](issues/22-event-driven-reassessment.md), [23](issues/23-goal-outcomes-and-controls.md) |
| A27 | [22](issues/22-event-driven-reassessment.md), [23](issues/23-goal-outcomes-and-controls.md) |
| A28 | [17](issues/17-cancellation-and-expiry.md), [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A29 | [11](issues/11-root-goal-allocations.md), [19](issues/19-bounded-delegation.md), [21](issues/21-structured-goal-planning.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A30 | [08](issues/08-owner-policy-activation.md), [10](issues/10-single-use-approvals.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A31 | [24](issues/24-standing-goals-and-renewal.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A32 | [23](issues/23-goal-outcomes-and-controls.md) |
| A33 | [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A34 | [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A35 | [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A36 | [13](issues/13-asynchronous-work-acceptance.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A37 | [27](issues/27-requester-controlled-validation.md) |
| A38 | [27](issues/27-requester-controlled-validation.md) |
| A39 | [32](issues/32-controlled-upgrades-and-admin-recovery.md) |
| A40 | [05](issues/05-membership-and-directory.md), [13](issues/13-asynchronous-work-acceptance.md), [32](issues/32-controlled-upgrades-and-admin-recovery.md) |
| A41 | [12](issues/12-original-authority-disclosure.md), [13](issues/13-asynchronous-work-acceptance.md) |
| A42 | [13](issues/13-asynchronous-work-acceptance.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A43 | [13](issues/13-asynchronous-work-acceptance.md), [17](issues/17-cancellation-and-expiry.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A44 | [13](issues/13-asynchronous-work-acceptance.md), [16](issues/16-capacity-and-readiness-scheduling.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A45 | [16](issues/16-capacity-and-readiness-scheduling.md) |
| A46 | [11](issues/11-root-goal-allocations.md), [21](issues/21-structured-goal-planning.md), [22](issues/22-event-driven-reassessment.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A47 | [11](issues/11-root-goal-allocations.md), [24](issues/24-standing-goals-and-renewal.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A48 | [11](issues/11-root-goal-allocations.md), [19](issues/19-bounded-delegation.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A49 | [13](issues/13-asynchronous-work-acceptance.md), [28](issues/28-local-performance-selection.md) |
| A50 | [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A51 | [23](issues/23-goal-outcomes-and-controls.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A52 | [14](issues/14-trusted-process-workers.md), [15](issues/15-restricted-linux-workers.md), [20](issues/20-bounded-decision-extensions.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A53 | [09](issues/09-protected-operation-broker.md), [14](issues/14-trusted-process-workers.md), [20](issues/20-bounded-decision-extensions.md), [35](issues/35-identity-policy-disclosure-security.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A54 | [17](issues/17-cancellation-and-expiry.md), [19](issues/19-bounded-delegation.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A55 | [18](issues/18-execution-reconciliation-and-checkpoints.md), [31](issues/31-quarantined-control-restore.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A56 | [11](issues/11-root-goal-allocations.md), [19](issues/19-bounded-delegation.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A57 | [16](issues/16-capacity-and-readiness-scheduling.md), [17](issues/17-cancellation-and-expiry.md), [19](issues/19-bounded-delegation.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A58 | [02](issues/02-service-identity-compatibility.md), [04](issues/04-isolated-authenticated-services.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A59 | [02](issues/02-service-identity-compatibility.md), [06](issues/06-durable-bounded-delivery.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A60 | [03](issues/03-human-management-login.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A61 | [07](issues/07-live-authority-changes.md), [32](issues/32-controlled-upgrades-and-admin-recovery.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A62 | [14](issues/14-trusted-process-workers.md), [15](issues/15-restricted-linux-workers.md), [20](issues/20-bounded-decision-extensions.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A63 | [02](issues/02-service-identity-compatibility.md), [07](issues/07-live-authority-changes.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A64 | [08](issues/08-owner-policy-activation.md), [20](issues/20-bounded-decision-extensions.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A65 | [08](issues/08-owner-policy-activation.md), [20](issues/20-bounded-decision-extensions.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A66 | [09](issues/09-protected-operation-broker.md), [10](issues/10-single-use-approvals.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A67 | [08](issues/08-owner-policy-activation.md), [09](issues/09-protected-operation-broker.md), [11](issues/11-root-goal-allocations.md), [18](issues/18-execution-reconciliation-and-checkpoints.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A68 | [16](issues/16-capacity-and-readiness-scheduling.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A69 | [24](issues/24-standing-goals-and-renewal.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A70 | [06](issues/06-durable-bounded-delivery.md), [08](issues/08-owner-policy-activation.md), [16](issues/16-capacity-and-readiness-scheduling.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A71 | [25](issues/25-observation-provenance-and-freshness.md), [29](issues/29-retention-and-cleanup.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A72 | [26](issues/26-bounded-artifact-streaming.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A73 | [12](issues/12-original-authority-disclosure.md), [19](issues/19-bounded-delegation.md), [26](issues/26-bounded-artifact-streaming.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A74 | [20](issues/20-bounded-decision-extensions.md), [27](issues/27-requester-controlled-validation.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A75 | [20](issues/20-bounded-decision-extensions.md), [28](issues/28-local-performance-selection.md) |
| A76 | [29](issues/29-retention-and-cleanup.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A77 | [29](issues/29-retention-and-cleanup.md), [30](issues/30-authenticated-control-backups.md), [31](issues/31-quarantined-control-restore.md), [36](issues/36-concurrency-outage-recovery-qualification.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A78 | [04](issues/04-isolated-authenticated-services.md), [06](issues/06-durable-bounded-delivery.md), [34](issues/34-supported-topology-qualification.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A79 | [15](issues/15-restricted-linux-workers.md), [34](issues/34-supported-topology-qualification.md), [37](issues/37-hostile-input-and-isolation-qualification.md) |
| A80 | [04](issues/04-isolated-authenticated-services.md), [05](issues/05-membership-and-directory.md), [06](issues/06-durable-bounded-delivery.md), [08](issues/08-owner-policy-activation.md), [10](issues/10-single-use-approvals.md), [11](issues/11-root-goal-allocations.md), [13](issues/13-asynchronous-work-acceptance.md), [14](issues/14-trusted-process-workers.md), [17](issues/17-cancellation-and-expiry.md), [26](issues/26-bounded-artifact-streaming.md), [34](issues/34-supported-topology-qualification.md) |
| A81 | [01](issues/01-locked-build-and-toolchain.md), [02](issues/02-service-identity-compatibility.md), [03](issues/03-human-management-login.md), [34](issues/34-supported-topology-qualification.md), [35](issues/35-identity-policy-disclosure-security.md) |
| A82 | [30](issues/30-authenticated-control-backups.md), [31](issues/31-quarantined-control-restore.md), [32](issues/32-controlled-upgrades-and-admin-recovery.md), [36](issues/36-concurrency-outage-recovery-qualification.md) |
| A83 | [33](issues/33-reference-application-examples.md), [34](issues/34-supported-topology-qualification.md) |
| A84 | [38](issues/38-fifty-agent-measurements.md), [39](issues/39-two-hour-soak.md) |
| A85 | [01](issues/01-locked-build-and-toolchain.md), [40](issues/40-private-preview-evidence.md) |

## Current execution authorization (2026-11-06)

The user authorized progressing all remaining tickets at their dependency frontier,
using separate branches/worktrees for independent tickets, and squash merging each
feature PR only after required checks and independent reviews. There is no
reference workload hardware available: tickets 38 and 39 remain pending, and
40 remains blocked by them. No paid infrastructure is authorized.

- Owner-approved 2026-11-06 ticket 07 correction: reserve 4 MiB for bounded
  administrative safety event/result content inside the existing 256 MiB payload
  total; ordinary payload admission is 252 MiB. Raw content remains in payload
  storage/accounting; control metadata retains its independent 124/128 MiB limits.
