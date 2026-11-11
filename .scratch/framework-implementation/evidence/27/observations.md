# Ticket 27 observations

- Native red tracer: importing the new validation module failed before it existed;
  after installing the built wheel both classifier behavior cases pass.
- First Linux component run failed closed with `policy_unavailable`: the synthetic
  fixture lacked an activated owner policy. The fixture now explicitly activates
  one. This changed no policy enforcement.
- The next fixture observation rejected an incomplete `ContractRef`; the synthetic
  test reference was corrected to include `providerAgentId`. Production pinning
  additionally rejects a contract provider different from the task agent.
- The 15-case intermediate Linux matrix passed 14 cases, then its owner API denial
  case failed because the test withdrew the direct harness human principal's scope
  while its SDK authenticated as the automation owner. The final test withdraws
  the actual authenticated principal's read scope. No authentication/authorization
  enforcement was relaxed. `pre-final-linux.log` retains that intermediate result.
- Native sandbox full checks could not bind the existing loopback HTTPS broker
  fixture (`PermissionError: Operation not permitted`). A focused reproduction
  confirmed the denied socket bind; the complete checks require the normal local
  network permission. This is distinct from the Linux component checks.
- Two independent reviewers found zero Standards and zero Spec issues, including
  the provider/task identity and restricted fixture increments. Review does not
  establish runtime qualification.
- Existing local VM: Ubuntu 24.04.5 ARM64, 4 vCPU, 6 GiB RAM, 32 GiB disk. Its
  pinned PostgreSQL/Keycloak and rootless launcher tests establish component
  compatibility only. No hosted Actions, paid host, deployment or merge is used.
- The first expanded rootless check returned unverified/execution_error with
  confirmed stopping. A focused repeat reproduced it. The fixture had omitted
  the launcher's explicit image/kernel readiness probes and ran all probes in
  the short launch window. It now invokes `launcher.ready()` before creating the
  bounded attempt, following the existing decision harness. No timer or resource
  ceiling was widened. `rootless-cold-readiness.log` preserves the focused result.

Readable log copies remove trailing whitespace only. Where necessary, exact raw
bytes are retained as `.raw.log.gz` / `.raw.xml.gz`; `raw-observations.json` records their SHA-256.
The completed native rerun passes 231 tests with 359 explicit opt-in skips. The
final Linux component matrix passes 30 cases, including all 18 new validation
cases and 12 existing decision-runtime regressions. The rootless fixture image's
wheel hash matches the native wheel; final Linux package parity is checked
separately by `summarize.py`.

Final Linux full quality passes 231 tests / 359 explicit skips. The final package
summary confirms all 140 installed source/resource entries and wheel hashes
match across native/Linux and the restricted fixture image. These results remain
component compatibility, not deployment, isolation or release qualification.
