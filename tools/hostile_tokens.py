"""Change one valid sign-in in every known way that a token library can get wrong.

The same attacks run against the verifier alone and against a real service with a
real issuer. The caller supplies only material that an attacker can also have: one
issued token, its own proof key, and the issuer's public key.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from collections.abc import Callable
from typing import Any

from joserfc import jwt
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import create_dpop_proof

Headers = list[tuple[str, str]]


def encode(value: Any) -> str:
    """Encode one compact part without padding."""
    content = value if isinstance(value, bytes) else json.dumps(value).encode()
    return base64.urlsafe_b64encode(content).rstrip(b"=").decode()


def decode(part: str) -> Any:
    """Read one compact JSON part without checking anything."""
    return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))


def _hmac(header: dict[str, Any], claims: dict[str, Any], secret: bytes) -> str:
    content = encode(header) + "." + encode(claims)
    return content + "." + encode(hmac.new(secret, content.encode(), hashlib.sha256).digest())


def _signed(header: dict[str, Any], claims: dict[str, Any], key: Any) -> str:
    """Sign with a library that is allowed to write any header."""
    algorithm = header["alg"]
    simple = {name: header[name] for name in ("alg", "kid", "typ") if name in header}
    if simple == header:
        return jwt.encode(header, claims, key, algorithms=[algorithm])
    # The library refuses unusual headers, so sign the exact bytes with its own key object.
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding

    content = encode(header) + "." + encode(claims)
    signature = key.private_key.sign(content.encode(), padding.PKCS1v15(), hashes.SHA256())
    return content + "." + encode(signature)


def changed_proof(proof: str, key: ECKey, changes: dict[str, Any], **claim_changes: Any) -> str:
    """Write a proof that the normal client refuses to write; ``None`` removes a claim."""
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, utils

    parts = proof.split(".")
    head = {**decode(parts[0]), **changes}
    body = {**decode(parts[1]), **claim_changes}
    body = {name: value for name, value in body.items() if value is not None}
    if head["alg"] == "HS256":
        return _hmac(head, body, json.dumps(head["jwk"]).encode())
    content = encode(head) + "." + encode(body)
    if head["alg"] != "ES256" or key.private_key is None:
        return content + "."
    signature = key.private_key.sign(content.encode(), ec.ECDSA(hashes.SHA256()))
    first, second = utils.decode_dss_signature(signature)
    return content + "." + encode(first.to_bytes(32, "big") + second.to_bytes(32, "big"))


def attacks(
    token: str,
    key: ECKey,
    issuer_key: RSAKey,
    method: str,
    uri: str,
    *,
    other_uri: str,
    now: int,
    nonce: str | None = None,
) -> dict[str, Callable[[], Headers]]:
    """Return each attack as headers that are built again for each send."""
    header_part, claims_part, signature = token.split(".")
    header, claims = decode(header_part), decode(claims_part)
    attacker = RSAKey.generate_key(2048, parameters={"kid": header["kid"]})
    public = attacker.as_dict(private=False)

    def proof(
        value: str = token,
        *,
        proof_key: ECKey = key,
        used_method: str = method,
        used_uri: str = uri,
        moment: int = now,
    ) -> str:
        return create_dpop_proof(
            proof_key, used_method, used_uri, access_token=value, nonce=nonce, now=moment
        )

    def send(value: str) -> Callable[[], Headers]:
        # Each forged token gets a correct proof, so only the token itself is wrong.
        return lambda: [("Authorization", "DPoP " + value), ("DPoP", proof(value))]

    def prove(build: Callable[[], str]) -> Callable[[], Headers]:
        return lambda: [("Authorization", "DPoP " + token), ("DPoP", build())]

    def custom(changes: dict[str, Any], **claim_changes: Any) -> str:
        return changed_proof(proof(), key, changes, **claim_changes)

    wide = {**claims, "scope": claims["scope"] + " owner:policy:manage"}
    late = {**claims, "exp": claims["exp"] + 280, "iat": claims["iat"] + 280}
    pem = issuer_key.as_pem(private=False)
    unsigned = encode(claims)
    return {
        "token without algorithm": send(encode({**header, "alg": "none"}) + f".{unsigned}."),
        "token without algorithm, with a signature": send(
            encode({**header, "alg": "none"}) + f".{unsigned}.{signature}"
        ),
        "token without algorithm, mixed case": send(
            encode({**header, "alg": "nOnE"}) + f".{unsigned}.{encode(b'x')}"
        ),
        "token signed with the public key as a secret": send(
            _hmac({**header, "alg": "HS256"}, claims, pem)
        ),
        "token signed with the public modulus as a secret": send(
            _hmac(
                {**header, "alg": "HS256"},
                claims,
                str(issuer_key.as_dict(private=False)["n"]).encode(),
            )
        ),
        "token signed by another key with the issuer's key name": send(
            _signed(header, claims, attacker)
        ),
        "token with its own key inside": send(_signed({**header, "jwk": public}, claims, attacker)),
        "token with an outside key address": send(
            _signed({**header, "jku": "https://attacker.example/certs"}, claims, attacker)
        ),
        "token with an outside certificate address": send(
            _signed({**header, "x5u": "https://attacker.example/cert"}, claims, attacker)
        ),
        "token with a critical extension": send(
            _signed({**header, "crit": ["b64"], "b64": False}, claims, attacker)
        ),
        "token with an unknown key name": send(
            _signed({**header, "kid": "../../attacker"}, claims, attacker)
        ),
        "token with more scopes and the old signature": send(
            f"{header_part}.{encode(wide)}.{signature}"
        ),
        "token with a later end and the old signature": send(
            f"{header_part}.{encode(late)}.{signature}"
        ),
        "token with a cut signature": send(token[:-8]),
        "token with no signature": send(f"{header_part}.{claims_part}."),
        "token with an extra part": send(token + "." + signature),
        "token signed by the proof key": send(
            jwt.encode({"alg": "ES256", "kid": header["kid"]}, claims, key, algorithms=["ES256"])
        ),
        "bearer": lambda: [("Authorization", "Bearer " + token), ("DPoP", proof())],
        "no proof": lambda: [("Authorization", "DPoP " + token)],
        "no token": lambda: [("DPoP", proof())],
        "proof used as the token": lambda: [
            ("Authorization", "DPoP " + proof()),
            ("DPoP", proof()),
        ],
        "proof by another key": prove(lambda: proof(proof_key=ECKey.generate_key("P-256"))),
        "proof for another method": prove(
            lambda: proof(used_method="DELETE" if method != "DELETE" else "PUT")
        ),
        "proof for another receiver": prove(lambda: proof(used_uri=other_uri)),
        "proof for another path": prove(lambda: proof(used_uri=uri + "/other")),
        "proof for another token": prove(
            lambda: proof(token[:-1] + ("A" if token[-1] != "A" else "B"))
        ),
        "proof without a token hash": prove(lambda: custom({}, ath=None)),
        "proof without an identity": prove(lambda: custom({}, jti=None)),
        "proof without a time": prove(lambda: custom({}, iat=None)),
        "proof with a text time": prove(lambda: custom({}, iat=str(now))),
        "old proof": prove(lambda: proof(moment=now - 120)),
        "future proof": prove(lambda: proof(moment=now + 120)),
        "proof with a private key inside": prove(
            lambda: custom({"jwk": key.as_dict(private=True)})
        ),
        "proof without algorithm": prove(lambda: custom({"alg": "none"})),
        "proof signed with its public key as a secret": prove(lambda: custom({"alg": "HS256"})),
        "proof with a secret key inside": prove(
            lambda: custom({"alg": "HS256", "jwk": {"kty": "oct", "k": encode(b"secret")}})
        ),
        "proof of another type": prove(lambda: custom({"typ": "JWT"})),
        "proof with an outside key address": prove(
            lambda: custom({"jku": "https://attacker.example/certs"})
        ),
    }


def valid(token: str, key: ECKey, method: str, uri: str) -> Headers:
    """Build the correct headers that every attack above changes in one place."""
    return [
        ("Authorization", "DPoP " + token),
        ("DPoP", create_dpop_proof(key, method, uri, access_token=token)),
    ]
