from logstream.core.security import (
    KEY_PREFIX,
    generate_api_key,
    hash_api_key,
    key_display_prefix,
    parse_bearer,
    tokens_equal,
)


def test_generated_keys_are_unique_and_long_enough() -> None:
    keys = {generate_api_key() for _ in range(100)}
    assert len(keys) == 100
    for key in keys:
        assert key.startswith(KEY_PREFIX)
        assert len(key) - len(KEY_PREFIX) >= 43  # 32 bytes, base64url without padding


def test_hash_is_deterministic_sha256_hex() -> None:
    digest = hash_api_key("abc")
    assert digest == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    assert hash_api_key("abc") == digest
    assert hash_api_key("abd") != digest


def test_hash_does_not_contain_key() -> None:
    key = generate_api_key()
    assert key not in hash_api_key(key)


def test_display_prefix_is_short() -> None:
    key = generate_api_key()
    assert key.startswith(key_display_prefix(key))
    assert len(key_display_prefix(key)) < 10


def test_parse_bearer() -> None:
    assert parse_bearer("Bearer abc") == "abc"
    assert parse_bearer("bearer abc") == "abc"
    assert parse_bearer("Basic abc") is None
    assert parse_bearer("Bearer ") is None
    assert parse_bearer("") is None
    assert parse_bearer(None) is None


def test_tokens_equal() -> None:
    assert tokens_equal("secret", "secret")
    assert not tokens_equal("secret", "secreT")
    assert not tokens_equal("secret", "secret2")
