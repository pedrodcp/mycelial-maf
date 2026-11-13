# Ticket 31: exact owner-approved action consumption

Scope: pending source relative to `a2802bd`; first approved claim/consumption only.
No approval-proposal/grant lifecycle completeness, full action ledger or fresh
restored work is claimed.

## First real tracer

The existing owner API records a real explicit grant. The fixture replaces the
older shared owner assertion key with a separately registered RSA key before any
owner token is obtained; neither that private key nor the owner's token enters the
source producer. Source membership uses its own protected credentials, TLS and
sender-bound tokens, and custody uses its separately registered producer UID/key.

The first actual resume red returns `action_capture_approval_required` after the
real grant exists (76.23s, `31-approved-action-capture-red.xml`). The first green
passes (88.65s, `31-approved-action-capture-first-green.xml`). At the HTTPS
destination before the effect, public authenticated reads observe both the signed
claim/consumption terminal and the source's consumed grant. Before/after record
hashes match the actual owner API records; source claim and consumed-claim IDs
match. Custodian restart/duplicate resume does not consume or send again.

## Reservation and observation boundary

The source-only `ApprovedActionClaimPlan` seals immutable source/action identity,
the grant's exact before-record hash, binding/policy, original effective grant
lifetime and one permitted revision increment before SQL. It is not a journal
commit type. `ApprovalStore.consume` keeps its existing clock and mutation
semantics. Its actual `consumedAt` and after-record hash are generated in the
owning SQL transaction, and the full typed terminal signature retains them.

Only those two post-SQL observation fields are outside the reservation digest;
they are inside the complete signed journal record/hash. Source publication
validates the immutable relay and actual consumed row, including its exact hash,
clock, binding, revision and claim. Source claim, consumption and relay insert
commit atomically. The schema46 trigger also requires the linked consumed SQL
row before accepting an approved relay. Current lifetime and authority are
rechecked at claim and send; a journal record is never an owner grant.

Native Ruff/format/strict mypy pass 360 files. Frozen catalogue compatibility
passes one case (2.22s, `31-v46-native-catalog.xml`). No new runtime database grant
or archived control DTO field is introduced; source-local capture remains excluded.

## Standards

Independent read-only review found one P2 in the newly supported resume flow:
`resume_approval` gates on an unpublished terminal but never calls the existing
publisher. A consumed claim therefore cannot recover through the explicit resume
API after a transient custody failure. The actual daemon-stop tracer reproduces
`journal_capture_pending` after SQL committed consumption (101.11s,
`31-approved-resume-retry-red.xml`). The correction publishes outside SQL, then
reauthenticates and gates its read. It never consumes or sends again. Fresh
independent Standards and Spec reviewers find zero actionable defects in the
corrected pending source. No other documented-standard/security defect found.

## Spec

Independent read-only review found no actionable source defect in the first
claim/consumption slice. A lightweight reviewer model probe also confirmed nested
observations survive both capsule unions and full serialization; it is not counted
as installed integration evidence. Recommended remaining cases include postcommit
custody/retry, concurrent approved resumes and revocation/expiry between intent
reservation and claim. The four-case installed cohort now exercises those paths;
the destination-boundary and concurrent-retry cases pass (112.328s and 112.331s)
in `31-approved-action-characterization-initial.xml`. The two withdrawal cases
stopped at a fixture assertion counting the mandatory epoch-opening record as an
intent; that assertion is corrected, and their actual withdrawal behavior is being
rerun separately. Both corrected real withdrawal cases pass (204.74s,
`31-approved-grant-withdrawal.xml`): exact owner revoke or real grant expiry
between intent and SQL blocks consumption, claim and effect; the unresolved intent
survives restart. The mixed cohort is not reported as a four-case pass.

Earlier publication retry reached and passed the recovery behavior but failed a
later quota comparison because an authenticated owner read adds its own exact
proof-replay charge (`31-approved-resume-retry-accounting-assertion.xml`). The
corrected comparison excludes the actual retained replay bytes on both sides,
without forgiving action charges or payload changes. A subsequent fixture failed
authentication during enrollment (`31-approved-resume-retry-auth-setup.xml`), before
behavioral assertions; neither output counts as a passing case.

Affected legacy broker/approval checks pass eleven cases (197.68s,
`31-approved-action-legacy-regressions.xml`), including lost reply, overlap, five
withdrawals, effect-crash unknown, actual grant/consumption, concurrent resume and
lost response. The runner is `run-action-legacy-regressions-linux.sh`; its VM XML
output is copied under the approved-action filename to preserve the prior
schema45 evidence.

Whole-ticket capture/completeness, live recovery reconciliation, updated final
disk-loss drill, complete validation and final review remain pending.

The exact original accounting-assertion XML is retained as `.xml.gz`; only
trailing whitespace is normalized in its readable XML for repository hygiene.
