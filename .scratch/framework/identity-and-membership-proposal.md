# Q3 approved design: identity and membership

Review: Approved on 2026-11-05. Closed at the design level.
Updated: 2026-11-05

Q1 and Q2 are approved and [formalised](../../docs/contracts/v1/README.md).
This is the approved Q3 package under the [product specification](spec.md).
The choices below use OAuth/OIDC and existing
proof standards; Mycelial does not invent its own authentication/signature scheme.

## Decision package

| Choice | Recommendation | Cost or consequence |
| --- | --- | --- |
| I1: Owner and network authority | Use a network identity realm for peer participation and independently controlled owner identity realms for private management. The network administrator has membership authority, not owner-management authority or automatic identity-provider administration. | More identity setup; owners can host their management identity service independently. |
| I2: Agent identity | Each agent uses its own service account and private-key client authentication. Require short-lived, key-bound access tokens using DPoP for agent network/peer API calls. | The runtime signs a fresh proof for each HTTP request; receivers keep bounded replay records. |
| I3: Human and automation access | Owner/admin CLI sign-in uses the browser authorization-code flow with PKCE and MFA. Unattended owner automation uses separately provisioned, narrowly scoped service identities. | Browser/MFA setup for human access; an agent token cannot become an owner/admin token. |
| I4: Validation and worker access | Validate the configured token profile and map issuer/subject/client to registered identities. Give workers local job-scoped sessions rather than agent tokens. | More explicit identity mappings and local session checks; worker compromise does not itself reveal agent credentials. |
| I5: Membership and revocation | Keep requested, approved, suspended and removed states with revisions. Check live membership before protected peer actions; deliver suspension events and periodically reconcile active work. | Membership service availability remains necessary for fresh protected exchanges, as already agreed. |
| I6: Rotation and outages | Rotate keys explicitly, validate unexpired tokens with bounded-age trusted public-key data, and pause new actions when required identity/membership authority is unavailable. | No silent identity replacement, cached membership permission, or downgrade to weaker token handling. |

## Trust and administration

The network identity service is a trusted authority for agent identities in that
network. Compromise of that authority can undermine peer identity. This design
does not claim trustless identity or protection from every compromised identity
operator. Owners choose whether to trust that configured network issuer.

Each owner's private management API trusts its independently configured owner
issuer. A network-issued token cannot edit that owner's policies, approve actions,
raise its goal allowance or control its agents merely by claiming an owner role.
Owner-to-agent and network-administrator bindings are checked against stored
records, not email addresses or untrusted message fields.

Reference setup: one Keycloak realm for the network; separate owner-management
realms under each owner's control. One owner may use one management realm for
several agents. A single developer can run these realms on one local Keycloak
instance. Separate owners can run their management issuers on their own systems.
The network realm operator is a trusted infrastructure role; framework network
administration does not automatically grant Keycloak realm/server administration.

Keep one current network administrator identity per network, as agreed. Normal
replacement requires that administrator's authorised action; recovery from a lost
administrator identity is an explicit operator recovery procedure, documented in
Q6 and audited. It does not add a second permanent network administrator.

## Agent credentials and request proofs

Agents use the OAuth client-credentials flow, authenticating with a signed private
key assertion (`private_key_jwt`) under the configured Keycloak client profile
using the [JWT client-authentication standard](https://www.rfc-editor.org/rfc/rfc7523.html).
Generate private keys under the local owner's control and register public keys.
Keep keys out of worker inputs, model context, business records and logs.

Require DPoP-bound tokens for network and peer APIs. The agent's runtime proves
possession of the bound key on each request using
[RFC 9449](https://www.rfc-editor.org/rfc/rfc9449.html). The receiver checks
the proof signature/key binding, HTTP method, target URI, issued time, access-token
hash and proof ID, plus a server nonce when required. Reject a reused proof ID
within the accepted proof window, missing/mismatched proof, or bearer downgrade.
TLS remains required across separate infrastructure.

DPoP proof identities are separate from Mycelial work-request identities. A
legitimate transport retry uses a fresh proof but the same original business
request/operation identity, preserving Q1/Q2 deduplication and allowance accounting.
DPoP does not replace task permissions, business-content fingerprints, or current
network membership checks.

Use maintained JWT/JWK/OAuth implementations and explicit algorithm allowlists,
following the [JWT BCP](https://www.rfc-editor.org/rfc/rfc8725.html).
The reference profile can use RS256 for issuer/client-assertion signatures and
ES256 for DPoP proofs; exact supported library/provider versions are Q6 work.
Never accept algorithm `none`, allow symmetric/asymmetric algorithm confusion,
or fetch verification keys from a token-supplied URL. Resolve discovery/JWKS only
through the owner's configured trusted issuer endpoints.

The trusted token profile identifies an access token and its client class. Use
configured access-token-only claims/mappers if necessary for the reference
provider. Never infer API authority merely from a valid generic JWT or ID token.
Unknown issuers, client mappings, token purposes, audiences, algorithms or required
claims are rejected. Pinned public-key refresh is bounded; an unknown key does
not trigger arbitrary URL retrieval or an unlimited refresh loop.

## Identity mappings and permissions

Map `(issuer, subject, client identity)` to the local registered principal. Map
agent principals to one stable agent ID, owner reference and network ID. Bind all
body sender/provider/requester fields to that principal or an explicitly permitted
record relationship. A token for one network grants no participation in another.
Creating an identity or holding a token does not constitute approved membership.

Configure separate audiences for the network API, that network's peer-work API
family, and each owner's management API. Define narrow operation scopes for
discovery, membership verification, work requests, task reads/cancellation,
allocation and events. Scope presence is only one check; record ownership, current
membership, original-owner disclosure permission and local policy remain required.

When several agents share an ingress, distinguish their resource endpoints in
trusted host/path routing and verify `recipientAgentId` against the addressed
runtime. Do not use an untrusted forwarded host or a query parameter as the sole
security identity of the resource. DPoP target-URI checks use the configured
external resource identity, not arbitrary proxy headers.

The original goal agent authenticates allocation requesters and claiming providers
through these same protected channels. Verify the exact stored allocation binding
online; there is no portable unsigned grant that another service can treat as
authority. The network administrator cannot mint or expand an owner's goal units.

Local worker sessions are limited to one agent/job/generation and approved action
interface, expire within that job's authority, and are revoked when the job is
closed or replaced. Decision-only extensions have no protected work-action scope.
The launcher/supervisor has its own local trusted identity and narrow control
interface. Neither receives a general-purpose owner or network-admin credential.
The exact local channel implementation is Q6 work; job/session bindings and
revocation rules are mandatory regardless of transport.

## Human owner and administrator access

Interactive CLI sign-in uses the system browser, authorization code with PKCE
S256, state/issuer checks, and an explicitly registered loopback redirect as
appropriate for a native application under
[RFC 8252](https://www.rfc-editor.org/rfc/rfc8252.html). Require MFA at the identity
provider. The reference Keycloak profile requires DPoP-bound management tokens as
well; do not silently downgrade a configured bound-token profile. Additional
issuer profiles require explicit review.

Do not collect the user's identity-provider password in the CLI, use password
grant/implicit flow, or forward an agent's token as owner authority. Store human
refresh credentials and bound keys through protected local credential storage;
configure refresh rotation/reuse handling under the issuer's supported profile.
Unattended automation uses an explicitly registered owner-service principal with
limited management scopes and no automatic right to approve arbitrary operations.

## Membership changes and outages

Admission starts requested and requires the single network administrator's
explicit approval. Suspension/ removal increments the membership revision and
blocks affected operations despite unexpired identity tokens. Resumption does not
restore expired approvals, reopen terminal goals, or resume an explicitly
suspended goal. Removed identities are not silently reassigned to another owner.

Before a protected peer exchange, check current status for the affected peers
using the network service. An authenticated identity can query permitted own/status
facts needed for enrolment and enforcement without obtaining work authority;
membership-verification endpoints do not recursively require an already-approved
work exchange. They disclose only the permitted status information.

Use authenticated membership-change events and bounded periodic checks for active
collaborations. Once suspension is known, block new affected broker actions and
invoke Q2 safe stopping. A trusted suspension event may cause a safe pause while
fresh verification is pending. Reinstatement requires live status and current
owner controls before fresh work. Events do not themselves grant permission.

Already issued, unexpired tokens may be checked using trusted locally held
public keys within a configured freshness bound. This is not cached membership
authorisation: peer membership is still checked online. If keys/issuer/client
mapping cannot be trusted, a token expires without renewal, or required membership
or allocation verification is unavailable, pause new affected operations.
Already-authorised local work may continue only under its still-valid constraints,
as in O2. Never fabricate successful cancellation or fresh authority during outage.

Rotate issuer/client/proof keys through explicit authorised procedures. Preserve
stable principal identity; never accept a new owner/key binding solely because a
directory entry changed. Revoke affected sessions and deny fresh operations when
compromise is known. Define grace/freshness/polling intervals in Q4. Token clock
leeway does not extend task, input, approval or allocation deadlines.

## Concrete design and completion boundary

[Identity and membership records](../../docs/contracts/v1/identity-and-membership.md)
define the token/trust profile, principal and membership records, job-session
bindings, role/scope matrix, key lifecycle and revocation traces.
The [offline checker](../../docs/contracts/v1/verify_identity.py) checks synthetic
profile/record examples and declared guards. These include wrong issuer/audience,
actor separation, stale worker bindings, replay retention and denied authority.
Actual Keycloak integration, cryptographic-library conformance and deployed TLS
verification remain Q6/Q7 implementation evidence, not claims from JSON fixtures.

## Primary references

- [Keycloak service accounts and administration](https://www.keycloak.org/docs/latest/server_admin/index.html#_service_accounts).
- [Keycloak DPoP guide](https://www.keycloak.org/securing-apps/dpop).
- [OAuth Security BCP, RFC 9700](https://www.rfc-editor.org/rfc/rfc9700.html).
- [JWT BCP, RFC 8725](https://www.rfc-editor.org/rfc/rfc8725.html).
- [DPoP, RFC 9449](https://www.rfc-editor.org/rfc/rfc9449.html).
- [OAuth for Native Apps, RFC 8252](https://www.rfc-editor.org/rfc/rfc8252.html).
- [JWT client authentication, RFC 7523](https://www.rfc-editor.org/rfc/rfc7523.html).
