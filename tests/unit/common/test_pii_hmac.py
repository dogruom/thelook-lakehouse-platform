"""``hmac_hex``: generic HMAC-SHA256 hex (W6.D31, privacy-erasure runbook section 2.1).

Known-answer vector from RFC 4231 (test case 2) plus the stdlib as an independent oracle, so the
test does not mirror the implementation. Keys are obvious test values.
"""

from __future__ import annotations

import hashlib
import hmac
import re

from lakehouse.common.pii import hmac_hex


RFC4231_TC2_KEY = b"Jefe"
RFC4231_TC2_MSG = "what do ya want for nothing?"
RFC4231_TC2_MAC = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
KEY = b"test-key-" * 4
OTHER_KEY = b"other-test-key-" * 3


def test_rfc4231_known_answer_vector() -> None:
    assert hmac_hex(RFC4231_TC2_KEY, RFC4231_TC2_MSG) == RFC4231_TC2_MAC


def test_matches_stdlib_hmac_sha256_for_unicode_text() -> None:
    message = "erasure|brand_alpha|Müller-ß-日本"
    expected = hmac.new(KEY, message.encode("utf-8"), hashlib.sha256).hexdigest()
    assert hmac_hex(KEY, message) == expected


def test_output_is_64_lowercase_hex_characters() -> None:
    assert re.fullmatch(r"[0-9a-f]{64}", hmac_hex(KEY, "x"))


def test_it_is_keyed_not_a_plain_hash() -> None:
    plain = hashlib.sha256(b"subject").hexdigest()
    assert hmac_hex(KEY, "subject") != plain
    assert hmac_hex(KEY, "subject") != hmac_hex(OTHER_KEY, "subject")


def test_message_is_not_normalised() -> None:
    """Unlike ``email_token`` (lower/trim): a generic HMAC must distinguish case and spaces."""
    assert hmac_hex(KEY, "Ab") != hmac_hex(KEY, "ab")
    assert hmac_hex(KEY, " ab") != hmac_hex(KEY, "ab")


def test_is_deterministic() -> None:
    assert hmac_hex(KEY, "m") == hmac_hex(KEY, "m")
