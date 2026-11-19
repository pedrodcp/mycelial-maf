"""Check a registered synthetic health observation for the standing-goal example.

An installed owner-controlled observer supplies this fact. An event is only a
wake-up hint; event payloads cannot grant authority or assert current health.
"""

from mycelial.worker_channel import JobChannel


def main() -> None:
    """Require an explicit healthy boolean; unknown observations remain unsatisfied."""
    channel = JobChannel.connect()
    facts = channel.input
    healthy = isinstance(facts, dict) and facts.get("healthy") is True
    channel.result(
        {"outcome": "matched" if healthy else "not_matched", "reasonCode": "synthetic_health"}
    )


if __name__ == "__main__":
    main()
