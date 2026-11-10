"""Share fixed channel bounds without importing application code into the supervisor."""

FRAME_BYTES = 1048576
OUTPUT_BYTES = 16777216


def decision_seconds(role: str) -> int:
    """Share reference role bounds while each supervisor enforces its own timer."""
    return 1 if role in {"policy_check", "planning_condition", "goal_check"} else 2
