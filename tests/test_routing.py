"""Tests du routage producteur (messages modelés sur des échantillons Kafka réels)."""
import json

import pytest

from ingestion.cursor import CursorStore, DeliveryTracker
from ingestion.routing import DLQ_TOPIC, INVALID, ROUTED, SKIPPED, dlq_envelope, enrich, route


def commit(collection, op="create", record=None, did="did:plc:abc", rkey="3n3k2os6wps2a"):
    c = {"rev": "3n3k2oswgqs2y", "operation": op, "collection": collection, "rkey": rkey}
    if op != "delete":
        c["record"] = record if record is not None else {"$type": collection, "createdAt": "2026-11-30T15:35:40.387Z"}
        c["cid"] = "bafyrei..."
    return json.dumps({"did": did, "time_us": 1796052941380773, "cursor": 27844985998,
                       "kind": "commit", "commit": c})


@pytest.mark.parametrize("collection,topic", [
    ("app.bsky.feed.post", "bsky.posts"),
    ("app.bsky.feed.like", "bsky.likes"),
    ("app.bsky.feed.repost", "bsky.reposts"),
    ("app.bsky.graph.follow", "bsky.follows"),
])
def test_route_creates(collection, topic):
    d = route(commit(collection))
    assert d.status == ROUTED and d.topic == topic


def test_update_goes_to_collection_topic():
    assert route(commit("app.bsky.feed.post", op="update")).topic == "bsky.posts"


@pytest.mark.parametrize("collection", ["app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.graph.follow"])
def test_deletes(collection):
    d = route(commit(collection, op="delete"))
    assert d.status == ROUTED and d.topic == "bsky.deletes"


def test_identity_and_account_are_skipped():
    for kind in ("identity", "account"):
        d = route(json.dumps({"did": "did:plc:x", "time_us": 1, "kind": kind, kind: {}}))
        assert d.status == SKIPPED and d.reason == f"kind_{kind}"


@pytest.mark.parametrize("raw,reason", [
    ("{not json", "json_decode_error"),
    ("[1,2]", "not_an_object"),
    (json.dumps({"kind": "commit", "time_us": 1, "commit": {"collection": "app.bsky.feed.like",
                 "rkey": "k", "operation": "create", "record": {}}}), "missing_did"),
    (commit("app.bsky.feed.generator"), "unknown_collection"),
    (commit("app.bsky.feed.like", op="weird"), "unknown_operation"),
    (json.dumps({"kind": "mystery", "did": "did:plc:x"}), "unknown_kind"),
])
def test_invalid_goes_to_dlq(raw, reason):
    d = route(raw)
    assert d.status == INVALID and d.topic == DLQ_TOPIC and d.reason == reason


def test_reply_detection():
    rec = {"text": "hi", "createdAt": "2026-11-30T15:35:40Z",
           "reply": {"parent": {"uri": "at://did:plc:p/app.bsky.feed.post/1", "cid": "c"},
                     "root": {"uri": "at://did:plc:r/app.bsky.feed.post/0", "cid": "c"}}}
    assert route(commit("app.bsky.feed.post", record=rec)).is_reply
    assert not route(commit("app.bsky.feed.post", record={"text": "hi"})).is_reply


def test_lang_filter_only_on_posts():
    flt = frozenset({"fr"})
    assert route(commit("app.bsky.feed.post", record={"langs": ["ja"]}), flt).status == SKIPPED
    assert route(commit("app.bsky.feed.post", record={"langs": ["fr", "en"]}), flt).status == ROUTED
    assert route(commit("app.bsky.feed.like"), flt).status == ROUTED


def test_enrich_preserves_raw_bytes():
    raw = commit("app.bsky.feed.post", record={"text": "ｶﾄﾞｽﾄ 🈸 \"quoted\""})
    out = enrich(raw, 1796052943.9344819, "jetstream2.us-east")
    assert out.startswith(raw[:-1])          # préfixe identique octet pour octet
    obj = json.loads(out)
    assert obj["_ingest_ts"] == 1796052943.9344819 and obj["_source"] == "jetstream2.us-east"
    assert obj["commit"] == json.loads(raw)["commit"]


def test_dlq_envelope_keeps_raw():
    env = json.loads(dlq_envelope("{oops", "json_decode_error", 1.0, "s"))
    assert env["raw"] == "{oops" and env["reason"] == "json_decode_error"


def test_tracker_safe_cursor_waits_for_all_previous_acks():
    t = DeliveryTracker()
    s1, s2, s3 = t.register(10), t.register(20), t.register(30)
    t.ack(s2, True); t.ack(s3, True)
    assert t.safe_time_us is None            # s1 pas encore acquitté
    t.ack(s1, True)
    assert t.safe_time_us == 30


def test_tracker_freezes_on_failure():
    t = DeliveryTracker()
    s1, s2, s3 = t.register(10), t.register(20), t.register(30)
    t.ack(s1, True); t.ack(s2, False); t.ack(s3, True)
    assert t.failed and t.safe_time_us == 10  # reprise avant l'échec


def test_cursor_store_roundtrip(tmp_path):
    st = CursorStore(str(tmp_path / "c" / "cursor.json"))
    assert st.load() is None
    st.save(1796052941380773)
    assert st.load() == 1796052941380773
