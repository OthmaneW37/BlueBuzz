"""Pseudonymisation : déterminisme, format, URIs, jointure like -> post préservée."""
import hashlib
import hmac

import pytest

from bluebuzz import pseudo


@pytest.fixture(autouse=True)
def key(monkeypatch):
    monkeypatch.setenv("PSEUDO_HMAC_KEY", "test-key-0123456789")
    pseudo._key.cache_clear()
    pseudo.pseudo_did.cache_clear()
    yield
    pseudo._key.cache_clear()
    pseudo.pseudo_did.cache_clear()


DID = "did:plc:vchsspukj2hrq75nv5rsah5i"


def test_hmac_matches_reference_and_is_deterministic():
    expected = hmac.new(b"test-key-0123456789", DID.encode(), hashlib.sha256).hexdigest()
    assert pseudo.pseudo_did(DID) == expected
    assert pseudo.pseudo_did(DID) == pseudo.pseudo_did(DID)
    assert len(expected) == 64 and DID not in expected


def test_different_dids_and_keys_give_different_pseudonyms(monkeypatch):
    a = pseudo.pseudo_did(DID)
    assert a != pseudo.pseudo_did("did:plc:other")
    monkeypatch.setenv("PSEUDO_HMAC_KEY", "another-key")
    pseudo._key.cache_clear(); pseudo.pseudo_did.cache_clear()
    assert pseudo.pseudo_did(DID) != a


def test_uri_keeps_collection_and_rkey():
    uri = f"at://{DID}/app.bsky.feed.post/3n3jpikpka22b"
    out = pseudo.pseudo_uri(uri)
    assert out == f"at://{pseudo.pseudo_did(DID)}/app.bsky.feed.post/3n3jpikpka22b"
    assert DID not in out


def test_uri_invalid_or_none():
    assert pseudo.pseudo_uri(None) is None
    assert pseudo.pseudo_uri("https://example.com") is None
    assert pseudo.pseudo_did(None) is None


def test_like_to_post_join_preserved():
    """Le like vise at://<auteur>/app.bsky.feed.post/<rkey> ; le post est publié par <auteur>/<rkey>.
    Après pseudonymisation des deux côtés, l'URI reconstruite du post == subject_uri du like."""
    author, rkey = DID, "3n3jpikpka22b"
    like_subject_uri = pseudo.pseudo_uri(f"at://{author}/app.bsky.feed.post/{rkey}")
    post_uri = f"at://{pseudo.pseudo_did(author)}/app.bsky.feed.post/{rkey}"
    assert like_subject_uri == post_uri


def test_missing_key_fails_loudly(monkeypatch):
    monkeypatch.setenv("PSEUDO_HMAC_KEY", "change-me")
    pseudo._key.cache_clear(); pseudo.pseudo_did.cache_clear()
    with pytest.raises(RuntimeError):
        pseudo.pseudo_did(DID)
