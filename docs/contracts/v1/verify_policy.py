"""Check Q4 specification records and illustrative arithmetic offline.

This verifies documentary fixtures. It is not the runtime policy evaluator,
approval ledger, scheduler, or proof of transactional/concurrent enforcement.
"""

from __future__ import annotations

from pathlib import Path
import tomllib
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry

from verify import digest, load, reject_retrieval, timestamp


ROOT = Path(__file__).resolve().parent


def condition_errors(condition: dict[str, Any]) -> list[str]:
    """Check declared operand types without resolving facts or executing policy."""
    if 'not' in condition:
        return condition_errors(condition['not'])
    for group in ('all', 'any'):
        if group in condition:
            return [error for child in condition[group] for error in condition_errors(child)]
    errors = []
    kind = condition['valueType']
    value = condition['value']
    values = value if condition['op'] == 'in' and isinstance(value, list) else [value]
    if condition['op'] == 'in' and (not isinstance(value, list) or not value):
        errors.append('condition_value_type')
    for item in values:
        valid = False
        if kind == 'string':
            valid = isinstance(item, str)
        elif kind == 'boolean':
            valid = isinstance(item, bool)
        elif kind == 'number':
            valid = type(item) in (int, float)
        elif kind == 'time':
            try:
                valid = isinstance(item, str) and item.endswith('Z') and bool(timestamp(item))
            except ValueError:
                valid = False
        if not valid:
            errors.append('condition_value_type')
    if condition['op'] in ('lt', 'lte', 'gt', 'gte') and kind not in ('number', 'time'):
        errors.append('condition_operator_type')
    return errors


def policy_record_errors(name: str, record: dict[str, Any]) -> list[str]:
    errors = []
    if name == 'PolicyCondition':
        return condition_errors(record)
    if name == 'PolicyRule':
        return condition_errors(record['when'])
    if name == 'PolicyDefinition':
        ids = [rule['ruleId'] for rule in record['rules']]
        if len(ids) != len(set(ids)):
            errors.append('duplicate_rule_id')
        for rule in record['rules']:
            errors.extend(condition_errors(rule['when']))
    elif name == 'DefinitionActivation':
        if timestamp(record['changedAt']) < timestamp(record['activatedAt']):
            errors.append('activation_time_order')
    elif name in ('ApprovalBinding', 'ApprovalRecord'):
        binding = record if name == 'ApprovalBinding' else record['binding']
        context = binding['context']
        local_ref = context.get('taskRef') or context.get('goalRef') or context.get('rootGoalRef')
        remote_allowed = binding['operationKind'] == 'share.input' or (
            binding['operationKind'] == 'work.accept' and context['kind'] == 'request')
        if local_ref and local_ref['agentId'] != binding['agentId'] and not remote_allowed:
            errors.append('approval_context_agent_mismatch')
        if context['kind'] == 'task':
            if timestamp(binding['authorityEndsAt']) > timestamp(context['completeBy']):
                errors.append('approval_extends_task')
        if name == 'ApprovalRecord':
            if 'expiresAt' in record:
                if timestamp(record['expiresAt']) > timestamp(binding['authorityEndsAt']):
                    errors.append('approval_extends_authority')
            if 'grantedAt' in record:
                if not (timestamp(record['createdAt']) <= timestamp(record['grantedAt'])
                        < timestamp(record['expiresAt'])):
                    errors.append('approval_grant_time_order')
            if record['state'] == 'consumed':
                if not (timestamp(record['grantedAt']) <= timestamp(record['consumedAt'])
                        < timestamp(record['expiresAt'])):
                    errors.append('approval_consumed_too_late')
                if record['actionIntentId'] != binding['actionId']:
                    errors.append('approval_action_mismatch')
    elif name == 'LimitsProfile':
        if record['priorityDefault'] > record['priorityCeiling']:
            errors.append('default_priority_exceeds_ceiling')
        if record['runningTaskLimit'] > record['pendingTaskLimit']:
            errors.append('running_exceeds_pending')
        if not (record['acceptanceSeconds'] <= record['inputDeliverySeconds']
                <= record['completionSeconds']):
            errors.append('default_deadline_order')
        if record['replayRetentionSeconds'] < record['proofMaxAgeSeconds'] + 2 * record['clockLeewaySeconds']:
            errors.append('replay_window_short')
        if record['jwksRefreshSeconds'] > record['jwksMaxAgeSeconds']:
            errors.append('jwks_refresh_too_late')
        if record['retryBaseSeconds'] > record['retryCapSeconds']:
            errors.append('backoff_order')
        for field in ('metadataBytes', 'schemaBytes', 'eventBytes'):
            if record[field] > record['controlJsonBytes']:
                errors.append('nested_payload_limit_exceeds_envelope')
    elif name == 'RenewalPolicy':
        if record['agentId'] != record['goalRef']['agentId']:
            errors.append('renewal_root_owner_mismatch')
    elif name == 'RenewalRecord':
        for prefix, target in (('requests', 'targetRequestRemaining'), ('revisions', 'targetRevisionRemaining')):
            before = record[prefix + 'Before']
            after = record[prefix + 'After']
            if after['used'] != before['used']:
                errors.append('renewal_usage_changed')
            expected = max(before['ceiling'], before['used'] + record[target])
            if after['ceiling'] != expected:
                errors.append('renewal_ceiling_mismatch')
    elif name == 'SchedulingSnapshot':
        expected = min(3, record['basePriority'] + record['eligibleReadySeconds'] // 60)
        if record['effectivePriority'] != expected:
            errors.append('priority_arithmetic')
        if record.get('readyAt') and timestamp(record['readyAt']) > timestamp(record['observedAt']):
            errors.append('readiness_time_order')
    return errors


def declared_decision(case: dict[str, Any]) -> str:
    """Evaluate already-declared matching effects, not actual policy conditions."""
    effects = case['effects']
    if case['failed'] or not effects or 'deny' in effects:
        return 'deny'
    if 'require_approval' in effects and not case['approval']:
        return 'require_approval'
    return 'allow'


def verify_policy() -> None:
    bundle = load('protocol.schema.json')
    examples = load('policy-examples.json')
    policy_body = next(case['data'] for case in examples['valid'] if case['schema'] == 'PolicyDefinition')
    registry = Registry(retrieve=reject_retrieval)
    for category in ('valid', 'invalid'):
        for case in examples[category]:
            selected = {'$schema': bundle['$schema'], '$defs': bundle['$defs'],
                        '$ref': f"#/$defs/{case['schema']}"}
            validator = Draft202012Validator(selected, format_checker=FormatChecker(), registry=registry)
            shape_errors = list(validator.iter_errors(case['data']))
            errors = ['shape'] if shape_errors else policy_record_errors(case['schema'], case['data'])
            if not shape_errors and case['schema'] == 'DefinitionActivation':
                reference = case['data']['definitionRef']
                if case['data']['kind'] == 'policy' and reference['sha256'] != digest(policy_body):
                    errors.append('definition_digest_mismatch')
            if category == 'valid' and errors:
                details = [error.message for error in shape_errors]
                raise ValueError(f"Q4 valid example failed: {case['name']}: {errors}: {details}")
            if category == 'invalid' and case['expectedError'] not in errors:
                raise ValueError(f"Q4 invalid example did not fail: {case['name']}: {errors}")
    for case in examples['policyDecisions']:
        if declared_decision(case) != case['expected']:
            raise ValueError(f"Q4 declared policy precedence mismatch: {case['name']}")
    for case in examples['dispatchExamples']:
        if set(case['guards']) != set(examples['dispatchGuards']):
            raise ValueError(f"Incomplete dispatch guards: {case['name']}")
        if not all(isinstance(value, bool) for value in case['guards'].values()):
            raise ValueError(f"Nonboolean dispatch guard: {case['name']}")
        if all(case['guards'].values()) != case['allowed']:
            raise ValueError(f"Dispatch guard example disagrees: {case['name']}")
    for case in examples['prioritySelectionExamples']:
        ready = [item for item in case['candidates'] if item['ready']]
        ordered = sorted(ready, key=lambda item: (
            -item['effectivePriority'], timestamp(item['readyAt']), item['taskId'],
        ))
        if [item['taskId'] for item in ordered] != case['expectedOrder']:
            raise ValueError(f"Priority selection example disagrees: {case['name']}")
    for case in examples['renewalScheduleExamples']:
        latest = (case['nowEpoch'] - case['anchorEpoch']) // case['intervalSeconds']
        latest = latest if latest >= 1 else None
        if latest != case['latestInterval']:
            raise ValueError(f"Renewal interval example disagrees: {case['name']}")
    transition_text = (ROOT / 'policy-and-limits.md').read_text()
    rows = []
    for line in transition_text.splitlines():
        if line.startswith(('| pending |', '| granted |')):
            rows.append([cell.strip() for cell in line.strip('|').split('|')])
    if rows != examples['approvalTransitions']:
        raise ValueError('Approval transition documentation diverged from structured examples')
    reference = load('reference-limits.json')
    expected = next(case['data'] for case in examples['valid'] if case['schema'] == 'LimitsProfile')
    if reference != expected:
        raise ValueError('Reference limits diverged from approved fixture')
    policy_text = (ROOT / 'policy-example.toml').read_text()
    policy = tomllib.loads(policy_text)
    expected = next(case['data'] for case in examples['valid'] if case['schema'] == 'PolicyDefinition')
    if policy != expected or digest(policy) != digest(tomllib.loads('# Comment only\n' + policy_text)):
        raise ValueError('TOML normalisation or cosmetic-digest example disagrees')
    try:
        tomllib.loads('name = "first"\nname = "second"\n')
    except tomllib.TOMLDecodeError:
        pass
    else:
        raise ValueError('Duplicate TOML key was accepted')
    print(
        f"Q4 design verified: {len(examples['valid'])} valid records, "
        f"{len(examples['invalid'])} invalid records, "
        f"{len(examples['policyDecisions'])} precedence examples, "
        f"{len(examples['dispatchExamples'])} declared dispatch examples; "
        'reference limits and TOML examples checked.'
    )


if __name__ == '__main__':
    verify_policy()
