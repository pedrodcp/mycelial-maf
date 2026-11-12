# Ticket 29: approved expiry-only cleanup scope

Updated: 2026-11-12. User explicitly approved implementing and testing this exact
scope with “yes” after reviewing draft PR #30 and this record. The previous
automatic-review blocker is lifted for this fixed scope only. This preserves the historical implementation blocker and the subsequent
approval. The rejected batches installed no routines or broad deletion grants.
The approved implementation and its local evidence are now complete.

## Automatic approval review

Automatic review rejected a batch that would grant the runtime DELETE on multiple
payload tables. It classified this as broad destructive privilege escalation.
A safer design was then prepared: runtime EXECUTE only on fixed, bounded,
expiry-checking functions owned by the separate migrator, with no table/path/SQL
selectors or caller-selected expiry. Automatic review also rejected authoring that
migration because irreversible deletion across the listed payload tables was not
explicitly authorized in the trusted user request. Both commands were rejected
before execution; neither batch changed the checkout or database.

The second rejection explicitly prohibited an indirect workaround or retry.
The user has now authorised the fixed expiry-only implementation below. No broad
DELETE grants are authorised. The historical pause ended with that approval. Commit `d3b2622` implements the
fixed expiry-only functions, anchored file cleanup, monotonic retention ceilings
and proof-based owner reports. Final installed component validation is recorded in
[qualification](../evidence/29/approved/qualification.json). No physical-media or
external erasure is claimed.

## Exact approved expiry-only operations

The user approval covers implementing and testing the following fixed
operations against framework-owned storage, not unrelated databases or files:

| Storage | Approved removal/update | Required proof before action |
| --- | --- | --- |
| `payload.origin_contents` | Remove expired raw bytes and private provenance payload. | Immutable registered-content ledger, first collection, current operator profile, every local ancestor bound. |
| Private artifact volume and `payload.artifacts` | Remove generated UUID `.partial`/`.blob` objects, then metadata and physical quota reservation. | Explicit operator-selected private volume; no peer paths; fixed transfer/retention deadline; durable observed unlink before quota release. |
| `payload.work_requests` | Remove raw request body. | Trusted request receipt and original disclosure expiry; current input policy can only shorten. |
| `payload.work_tasks.input` | Clear expired input value, retaining contract/provenance/control identity needed for safe stopping. | Trusted first input receipt, original source bound and current input policy. |
| `payload.worker_results` / `payload.worker_checkpoints` | Remove raw result/checkpoint bytes. | Independent first result/checkpoint creation record, task source limits, registered broker-result/input sources and current result/knowledge policy. |
| `payload.work_attempts` | Remove raw message and private contract copy when its registered request content expires. | The exact search artifact ledger bound; retain attempt/request/unit and uncertain outcome controls. |
| `payload.broker_actions` / `payload.plan_bodies` | Remove private parameters/results or plan values. | New registered-content journal bindings and every source bound. Unbound legacy rows remain quarantined, never assigned a new clock. |
| `payload.result_validations` | Remove private criteria, evidence/error details and check payloads. | Minimum pinned evidence expiry and live registered result/evidence source bounds. Preserve validation identity/binding and spent invocation fences. |
| `payload.disclosure_sends`, `payload.disclosure_offers`, `payload.disclosure_decisions` | Remove private retained transfer/decision bodies. | Original content bounds or immutable receipt/authority expiry. Preserve original-owner consent, claim and action markers. |
| `payload.deliveries.body` | Clear expired finite signal/control content while preserving FK-backed receipt/intent rows. | Trusted first receipt/collection plus earlier event expiry and current history policy; unknown legacy bodies stay quarantined. |
| `payload.command_results.body`, `payload.safety_command_results.body`, `payload.membership_reasons.reason`, `payload.membership_change_events.body` | Remove settled private response/error/reason content. | Existing authenticated first timestamps and permitted history lifetime; otherwise quarantine. |
| `control.performance_samples.record` | Clear expired outcome metadata only. | Original sample deletion bound and settled/requested clock under current history policy. Keep sample ID, lineage, binding digest and expiry tombstone so retries cannot recreate history. |

Every operation must hard-code its eligible storage/columns, bound each batch to
at most 64 objects, verify expiry internally against operator-owned policy and
registered provenance, and fail closed on missing proof. Runtime credentials must
receive no broad DELETE grants. There is no arbitrary SQL/table/path/deadline API.

Task/goal/request/operation IDs, allocation consumption, broker dispatch claims,
worker generations, stopping evidence, unknown reservations, deletion records and
necessary no-replay markers must survive cleanup. Deletion must not imply that
unaccepted work never existed, reset usage, free uncertain execution capacity,
reopen a terminal goal, or erase external effects. Local cleanup, backup copies
and remote copies remain separately reported; no physical or external erasure is
claimed from SQL removal or a peer acknowledgement.

## Completed local validation

The approved fixed operations passed source-bound local component checks for
known expiry, truthful failure reporting, file durability, quota release, races,
restart and preserved safety/accounting state. Full native/Linux quality passed
and both review axes reported no remaining findings. See
[exact evidence](../evidence/29/approved/qualification.json). Backup/restore,
reference-host workload and release qualification remain separate gates.

## Additional approved control-reason boundary

The user separately approved fixed control-reason codes and legacy cleanup on
2026-11-11. Cancellation cannot copy free-form peer text into durable task
controls or treat a peer-provided reason as proof of provider expiry. Explanations
use opaque authorised-content references; references grant no access or action
authority. Legacy text without a provable original lifetime moves to private
quarantine with no new clock; control state, IDs, stopping evidence and usage
remain intact. Unknown provenance is not an excuse to invent a new retention
period or include raw values in default control-only backups.
