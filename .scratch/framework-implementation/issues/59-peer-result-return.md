# 59: Return bounded task results with original-authority provenance

Type: task
Status: ready-for-agent
Blocked by: 55, 58
Milestone: M6
Execution: Implemented and component-verified on codex/33-reference-applications (draft PR 42), with preserved original authorities, bounded local custody and requester validation.
Updated: 2026-11-19

**What to build:** A provider exports an actual retained task result through an
installed owner-authorised adapter, discloses it to the recorded requester over
the existing peer artifact routes, and the requester retains bounded JSON with
all original-authority references for its own pinned validation.

## Acceptance criteria

- [x] Export the exact retained result identity and bytes, preserving every actual
  worker input source and the earliest source/result expiry; require owner read
  and artifact authority and explicit retention consent.
- [x] Reuse `declareArtifactPeer` / `uploadArtifactPeer` and
  `peer:artifact:transfer`, with purpose `task.result`. Accept at most 64 KiB of
  JSON. Add no peer result-read shortcut or bearer credentials.
- [x] Bind receipt to the requester's locally recorded accepted request, provider,
  task, operation, root goal, completion deadline and result digest. Claim every
  original authority online before bytes and again before commit. Refuse unknown
  or merely pending requests and unrelated senders.
- [x] Preserve origin references and absolute earlier expiry, use a deterministic
  local custody identity, and return the same receipt on exact retry. Default
  requester control-retention consent to false; only an explicit owner action
  enables validation. Receipt grants no application correctness or goal outcome.
- [x] Verify genuine cross-service return and requester validation, denial,
  interrupted/mismatched content, duplicate/restart and withdrawn-authority cases
  at the confirmed HTTPS/SDK/compatibility seams. Record exact evidence.

## Design basis

- User explicitly chose to define and implement this blocker on 2026-11-19.
- Existing v1 API artifact routes and scope; spec D5, A09, A14, A19, A76, A83.
- Existing `OriginStore.register_task_derivation`, `DisclosureBroker`,
  `DisclosureRecipient`, `ValidationStore` and ticket 58 transfer bounds.
- The installed exporter initiates disclosure; no HTTP caller supplies executable
  adapters, trusted result facts or provider owner credentials to the requester.
- Receiving is an opt-in alongside the existing artifact/staging service wiring.
  Restored capture-enabled stores remain denied until their owning recovery slices.
- Large results, restricted staging, separate-issuer/two-host qualification and
  production automatic orchestration remain with their existing owning tickets.

## Comments

- 2026-11-19: Discovered while continuing ticket 33: the only result-byte route is
  provider-owner inspection, and re-registering those bytes as requester originals
  would lose provider and inherited original-authority provenance. User approved
  implementing the bounded return blocker before closing ticket 33.

## Answer

Implemented at runtime source `0a81405` in draft PR #42, using existing artifact
routes and scope, without a migration. Provider-owner export checks the exact
retained completed result and actual worker input provenance. The requester
receives at most 64 KiB of strict JSON, bound to its recorded accepted attempt,
provider, task, root, operation and deadline. Every original is claimed before
bytes and again before atomic publication. The first matching authenticated
inbox time (or an earlier sender time) bounds local retention across actions;
future peer clocks cannot defeat a tighter local rule.

Deterministic custody identities preserve origins and immutable retry receipts
and default control consent to false. Explicit owner consent and fresh online
verification of existing claims precede pinned validation. The five-second
transaction guard remains enforced. Custody grants no completion/correctness;
capture-enabled/enrolled stores remain fail-closed.

Both actual reference results return over HTTPS and pass independently pinned
requester validators. Denial, interruption, corruption, in-flight withdrawal,
duplicate/fresh action and restart cases pass, alongside real PostgreSQL pending
attempt, post-claim withdrawal, future-clock and receiver-reconstruction cases.
Final totals: **44 distinct Linux component cases**, native/default Linux quality
**448 passed / 674 explicit skips** each, zero remaining findings on both axes.
[Evidence/commands](../evidence/33/INDEX.md),
[qualification](../evidence/33/qualification.json),
[mapping](../evidence/33/acceptance-mapping.md) and
[guide](../../../docs/toolchain/artifacts.md#returning-bounded-task-results) retain
scope. Larger/delegated returns, restricted staging and deployment/recovery/
workload/release qualification remain separate.
