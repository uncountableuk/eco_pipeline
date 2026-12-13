"""Canonical JSON + payload hashing (eco#8 Phase 0 harness).

Pins the staged-raw identity rules from ``doc/elt/raw-store.md``: payloads
are canonical JSON (sorted keys, compact separators, UTF-8); the stored
hash covers the payload minus ``hash_exclude``; unknown exclude names fail
loudly instead of silently widening identity.
"""

import json

import pytest

from eco_pipeline.rawstore import canonical_json, payload_hash


def test_canonical_json_sorts_keys_and_compacts():
    assert canonical_json({"b": 1, "a": [1, 2]}) == '{"a":[1,2],"b":1}'


def test_canonical_json_is_key_order_insensitive():
    assert canonical_json({"x": 1, "y": 2}) == canonical_json({"y": 2, "x": 1})


def test_canonical_json_keeps_utf8_verbatim():
    text = canonical_json({"name": "café"})
    assert text == '{"name":"café"}'
    assert text.encode("utf-8").decode("utf-8") == text


def test_canonical_json_nests_deterministically():
    payload = {"z": {"d": 1, "c": [3, {"b": 1, "a": 2}]}, "a": None}
    assert json.loads(canonical_json(payload)) == payload
    assert canonical_json(payload) == canonical_json({"a": None, "z": payload["z"]})


def test_payload_hash_is_sha256_hex_over_canonical():
    digest = payload_hash({"b": 1, "a": 2})
    assert len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)


def test_payload_hash_ignores_key_order():
    assert payload_hash({"a": 1, "b": 2}) == payload_hash({"b": 2, "a": 1})


def test_payload_hash_moves_with_values():
    assert payload_hash({"a": 1}) != payload_hash({"a": 2})


def test_hash_exclude_omitted_from_hash_only():
    base = {"site": "meadow", "volatile_note": "v1"}
    same = {"site": "meadow", "volatile_note": "v2"}
    assert payload_hash(base, ("volatile_note",)) == payload_hash(same, ("volatile_note",))
    assert payload_hash(base) != payload_hash(same)


def test_unknown_hash_exclude_name_fails_loudly():
    with pytest.raises(ValueError, match="hash_exclude"):
        payload_hash({"a": 1}, ("no_such_column",))
