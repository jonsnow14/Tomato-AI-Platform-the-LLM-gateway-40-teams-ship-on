"""Team API keys. Postgres and Redis store the hash. The plaintext is returned once."""

from __future__ import annotations

import hashlib
import secrets

KEY_PREFIX = "tomato_"


def generate_key() -> str:
    """Mint a new team key: the prefix tomato_ plus 32 URL-safe random bytes. The plaintext
    is shown once.

    Used by: control.hooks._insert_team when POST /api/eval/team creates a team.
    Changing this: changes the prefix or the amount of entropy. The contract test requires the prefix
    tomato_, and a shorter token is easier to guess.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_key(plaintext: str) -> str:
    """Return the SHA-256 hex digest of a plaintext team key. Postgres and Redis store this
    digest, never the key.

    Used by: shared.auth.authenticate, gateway.chat._route_bundle, control.hooks.create_eval_team,
    and tests/test_routing.py::_key when it rewrites a snapshot.
    Changing this: makes every existing key look unknown. authenticate then returns invalid_api_key,
    and a Redis snapshot written with the old digest is never read.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected tests/test_routing.py`.
    """
    return hashlib.sha256(plaintext.encode()).hexdigest()


def parse_bearer(header: str | None) -> str | None:
    """Take the token from an Authorization header. Missing, non-Bearer, and blank tokens
    return None.

    Used by: shared.auth.authenticate and gateway.chat._route_bundle. None becomes the error code
    missing_api_key, which is a different 401 from an unknown key.
    Changing this: changes which requests are treated as missing a key. Accepting another scheme, or
    treating a bad scheme as an invalid key, breaks the two 401 codes.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
    if not header:
        return None
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()
