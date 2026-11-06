-- Operator-only compatibility fixture schema. Runtime consumers never execute DDL.
CREATE SCHEMA control;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA control FROM PUBLIC;

CREATE TABLE control.proof_replay (
    receiver_id uuid NOT NULL,
    key_thumbprint varchar(43) NOT NULL,
    proof_id varchar(256) NOT NULL CHECK (length(proof_id) > 0),
    seen_at timestamptz NOT NULL,
    valid_until timestamptz NOT NULL,
    retain_until timestamptz NOT NULL,
    PRIMARY KEY (receiver_id, key_thumbprint, proof_id),
    CHECK (retain_until >= valid_until),
    CHECK (retain_until >= seen_at + interval '120 seconds')
);
