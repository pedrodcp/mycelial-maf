"""Check requester-established validation facts for the two reference capabilities.

The installed evidence adapter supplies these booleans only after consuming both
exact pinned validation bindings. Provider task completion is never an input to
this check. A missing or unverified validation cannot satisfy the goal.
"""

from __future__ import annotations

from mycelial.worker_channel import JobChannel


def main() -> None:
    """Require an explicit passing fact for each independently checked result."""
    channel = JobChannel.connect()
    facts = channel.input
    matched = isinstance(facts, dict) and all(
        facts.get(name) is True for name in ("profile.csv", "checksum.bytes")
    )
    channel.result(
        {
            "outcome": "matched" if matched else "not_matched",
            "reasonCode": "reference_validations",
        }
    )


if __name__ == "__main__":
    main()
