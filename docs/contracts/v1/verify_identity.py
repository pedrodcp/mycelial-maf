"""Check Q3 design shapes, identity bindings and declared guards offline.

All tokens are synthetic decoded claim projections. This is not a JWT verifier,
OAuth client, membership service, or substitute for cryptographic integration
tests. Never use these fixture checks to authenticate production requests.
"""

from __future__ import annotations

from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry

from verify import load, reject_retrieval, timestamp


def principal_errors(record: dict[str, Any], profile: dict[str, Any]) -> list[str]:
    """Check stored mapping consistency, independent of credential validity."""
    errors = []
    if record['profileId'] != profile['profileId'] or record['issuer'] != profile['issuer']:
        errors.append('principal_profile_mismatch')
    expected_realm = 'owner' if record['kind'].startswith('owner_') else 'network'
    if profile['realmKind'] != expected_realm:
        errors.append('principal_realm_mismatch')
    binding_field = 'ownerId' if expected_realm == 'owner' else 'networkId'
    if record.get(binding_field) != profile.get(binding_field):
        errors.append('principal_realm_binding_mismatch')
    return errors


def claim_profile_errors(
    claims: dict[str, Any], profile: dict[str, Any], principal: dict[str, Any],
    *, now: int, expected_audience: str, required_scope: str,
) -> list[str]:
    """Evaluate claim relationships only, assuming signature/proof checks elsewhere.

    The boundary fixture uses zero clock leeway. Q4 specifies the runtime's numeric
    reference limits. A shaped projection never establishes a valid signed token.
"""
    errors = principal_errors(principal, profile)
    if principal['status'] != 'active':
        errors.append('principal_disabled')
    if claims['iss'] != profile['issuer']:
        errors.append('issuer_mismatch')
    if claims['sub'] != principal['subject'] or claims['azp'] != principal['clientId']:
        errors.append('principal_mapping_mismatch')
    audiences = [claims['aud']] if isinstance(claims['aud'], str) else claims['aud']
    if expected_audience not in audiences or not set(audiences) <= set(profile['audiences']):
        errors.append('audience_mismatch')
    scopes = claims['scope'].split(' ')
    if required_scope not in scopes or required_scope not in principal['allowedScopes']:
        errors.append('scope_missing')
    if claims['iat'] >= claims['exp']:
        errors.append('token_time_order')
    if now >= claims['exp']:
        errors.append('token_expired')
    if claims['iat'] > now or claims.get('nbf', 0) > now:
        errors.append('token_not_yet_valid')
    if principal['kind'] in ('owner_human', 'network_admin'):
        if claims.get('acr') != profile['requiredHumanAcr']:
            errors.append('human_mfa_missing')
    return errors


def record_errors(name: str, record: dict[str, Any], fixtures: dict[str, Any]) -> list[str]:
    errors = []
    principal = fixtures['principal']
    if name == 'PrincipalBinding':
        errors.extend(principal_errors(record, fixtures['profile']))
    elif name == 'MembershipRecord':
        for field in ('networkId', 'agentId', 'ownerId', 'principalId'):
            if record[field] != principal[field]:
                errors.append('membership_binding_mismatch')
    elif name == 'AccessTokenClaims':
        errors.extend(claim_profile_errors(
            record, fixtures['profile'], principal, now=1793880010,
            expected_audience=fixtures.get('expectedAudience', 'mycelial:peers:example'),
            required_scope=fixtures.get('requiredScope', 'peer:work:request'),
        ))
    elif name == 'JobSessionRecord':
        job = fixtures['job']
        for field in ('agentId', 'jobId', 'generation', 'context', 'role'):
            if record[field] != job[field]:
                errors.append('job_binding_mismatch')
        if record['role'] != 'capability' and 'job:action:request' in record['scopes']:
            errors.append('decision_worker_action_scope')
        if timestamp(record['issuedAt']) >= timestamp(record['expiresAt']):
            errors.append('session_time_order')
        if timestamp(record['expiresAt']) > timestamp(job['completeBy']):
            errors.append('session_extends_job')
    elif name == 'ProofReplayRecord':
        if timestamp(record['retainUntil']) < timestamp(record['proofValidUntil']):
            errors.append('replay_retention_too_short')
        if timestamp(record['seenAt']) >= timestamp(record['proofValidUntil']):
            errors.append('proof_already_outside_window')
    return errors


def verify_identity() -> None:
    bundle = load('protocol.schema.json')
    examples = load('identity-examples.json')
    registry = Registry(retrieve=reject_retrieval)
    for category in ('valid', 'invalid'):
        for case in examples[category]:
            selected = {'$schema': bundle['$schema'], '$defs': bundle['$defs'],
                        '$ref': f"#/$defs/{case['schema']}"}
            validator = Draft202012Validator(
                selected, format_checker=FormatChecker(), registry=registry,
            )
            shape_errors = list(validator.iter_errors(case['data']))
            fixtures = dict(examples['fixtures'], **case.get('fixtureOverrides', {}))
            errors = ['shape'] if shape_errors else record_errors(
                case['schema'], case['data'], fixtures,
            )
            if category == 'valid' and errors:
                details = [error.message for error in shape_errors]
                raise ValueError(f"Q3 valid example failed: {case['name']}: {errors}: {details}")
            if category == 'invalid' and case['expectedError'] not in errors:
                raise ValueError(f"Q3 invalid example did not fail: {case['name']}: {errors}")
    for case in examples['guardExamples']:
        if set(case['guards']) != set(examples['requiredPeerGuards']):
            raise ValueError(f"Q3 guard set incomplete: {case['name']}")
        if not all(isinstance(value, bool) for value in case['guards'].values()):
            raise ValueError(f"Q3 guards must be declared booleans: {case['name']}")
        if all(case['guards'].values()) != case['allowed']:
            raise ValueError(f"Q3 guard outcome disagrees: {case['name']}")
    print(
        f"Q3 design verified: {len(examples['valid'])} valid records, "
        f"{len(examples['invalid'])} invalid records, "
        f"{len(examples['guardExamples'])} declared guard examples."
    )


if __name__ == '__main__':
    verify_identity()
