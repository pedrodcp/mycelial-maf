"""Consume DPoP proofs in a pre-provisioned PostgreSQL control table."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import IdentityDenied, ProofUse


class PostgresReplayStore:
    """Share durable replay uniqueness across processes without implicit DDL or fallback."""

    def __init__(self, engine: Engine) -> None:
        """Use the caller's bounded, least-privilege PostgreSQL engine/pool."""
        if engine.dialect.name != "postgresql":
            raise ValueError("postgresql_replay_storage_required")
        self.engine = engine

    def consume(self, use: ProofUse) -> None:
        """Commit unique consumption before returning; DB/commit failures deny access."""
        if use.retain_until < max(use.seen_at + 120, use.valid_until):
            raise IdentityDenied("replay_retention_too_short")
        try:
            with self.engine.begin() as connection:
                accepted = connection.execute(
                    text(
                        "INSERT INTO control.proof_replay "
                        "(receiver_id, key_thumbprint, proof_id, "
                        "seen_at, valid_until, retain_until) "
                        "VALUES (:receiver, :thumbprint, :proof, :seen, :valid, :retain) "
                        "ON CONFLICT (receiver_id, key_thumbprint, proof_id) DO NOTHING "
                        "RETURNING 1"
                    ),
                    {
                        "receiver": use.receiver_id,
                        "thumbprint": use.thumbprint,
                        "proof": use.proof_id,
                        "seen": datetime.fromtimestamp(use.seen_at, UTC),
                        "valid": datetime.fromtimestamp(use.valid_until, UTC),
                        "retain": datetime.fromtimestamp(use.retain_until, UTC),
                    },
                ).scalar_one_or_none()
            if accepted is None:
                raise IdentityDenied("proof_replay")
        except SQLAlchemyError:
            raise IdentityDenied("replay_store_unavailable") from None
