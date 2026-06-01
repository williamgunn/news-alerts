"""Shared helpers for the personalization layer.

Used by both the email sender (off-pipeline scripts that build digests)
and the redirector service (function_redirector/main.py). The story_id
derivation and HMAC token format MUST stay byte-identical between the
two callers, which is why they live in one module.

Public API:
    story_id_for_url(url) -> str
        Stable 12-hex-char identifier for a story.
    make_token(secret, user_id, story_id, digest_id, action, value) -> str
        24-hex-char HMAC tying all five fields together. Used in rating
        link URLs.
    verify_token(secret, user_id, story_id, digest_id, action, value, token) -> bool
        Constant-time comparison of make_token output to a candidate token.
"""

from __future__ import annotations

import hashlib
import hmac

# 48 bits of story_id space — birthday-collision-safe up to ~16M URLs,
# which is plenty for a single newsletter's history. Sender and analytics
# both compute hash(url_as_stored_in_article_log); URL normalization is
# intentionally NOT applied so the two sides agree without coordination.
_STORY_ID_HEX_LEN = 12

# 96-bit HMAC truncation. Strong enough to prevent rating forgery from
# someone who guesses the URL pattern; not designed to defeat a
# state-level adversary. Full SHA-256 is overkill for link tokens.
_TOKEN_HEX_LEN = 24

# Rating vocabulary shared by the digest sender (builds the links) and the
# redirector (validates them). The two sides MUST agree on these values, so
# they live in the one module both already import.
RATING_VALUES = ("positive", "neutral", "negative")
RATING_EMOJI = {"positive": "👍", "neutral": "😐", "negative": "👎"}


def story_id_for_url(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:_STORY_ID_HEX_LEN]


def _payload(
    user_id: str, story_id: str, digest_id: str, action: str, value: str
) -> bytes:
    # `|` is a safe delimiter — UUIDs, hex IDs, action/value vocabulary,
    # and digest_ids (e.g. "training-2026-04-27") never contain it.
    return f"{user_id}|{story_id}|{digest_id}|{action}|{value}".encode("utf-8")


def make_token(
    secret: str | bytes,
    user_id: str,
    story_id: str,
    digest_id: str,
    action: str,
    value: str,
) -> str:
    if isinstance(secret, str):
        secret = secret.encode("utf-8")
    digest = hmac.new(
        secret,
        _payload(user_id, story_id, digest_id, action, value),
        hashlib.sha256,
    ).hexdigest()
    return digest[:_TOKEN_HEX_LEN]


def verify_token(
    secret: str | bytes,
    user_id: str,
    story_id: str,
    digest_id: str,
    action: str,
    value: str,
    token: str,
) -> bool:
    expected = make_token(secret, user_id, story_id, digest_id, action, value)
    return hmac.compare_digest(expected, token)
