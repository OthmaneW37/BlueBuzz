"""Tests Spark et controles anti-fuite pour gold.ml_features."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bluebuzz.gold.engagement import write_post_engagement
from bluebuzz.gold.features import CATEGORICAL_FEATURE_COLS, NUMERIC_FEATURE_COLS, write_ml_features
from bluebuzz.tables import SILVER_DDL

T0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)


def test_feature_contract_has_no_leakage_or_text():
    all_features = set(NUMERIC_FEATURE_COLS) | set(CATEGORICAL_FEATURE_COLS)
    forbidden_tokens = ("30m", "60m", "viral", "h1", "label")
    for col in all_features:
        low = col.lower()
        assert low != "text", "La colonne text brute est interdite (RGPD)"
        for tok in forbidden_tokens:
            assert tok not in low, f"Fuite potentielle dans la feature {col}"


def _create_silver_tables(spark, db: str, root):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for ent in ("posts", "likes", "reposts", "follows"):
        loc = f"{root}/{db}/{ent}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {db}.{ent} ({SILVER_DDL[ent]}) "
            f"USING DELTA PARTITIONED BY (event_date) LOCATION '{loc}'"
        )


def _post(did, rkey, ts, langs=None, hashtags=None):
    uri = f"at://{did}/app.bsky.feed.post/{rkey}"
    return (
        did, rkey, uri, "cid", "rev", "create", ts, int(ts.timestamp() * 1_000_000), ts,
        "texte prive", 80, langs or ["en"], hashtags or ["news", "tech"], 2, 1, True,
        False, "app.bsky.embed.gallery", False, None, None, None,
        ts, "test", "bsky.posts", 0, 1, "v1", ts, ts.date(),
    )


def _action(did, rkey, ts, subject_uri, subject_did, col="app.bsky.feed.post"):
    uri = f"at://{did}/{col}/{rkey}"
    return (
        did, rkey, uri, "cid", "rev", ts, int(ts.timestamp() * 1_000_000), ts,
        subject_uri, "scid", subject_did, col, "srkey",
        ts, "test", "bsky.likes", 0, 1, "v1", ts, ts.date(),
    )


def _follow(did, rkey, ts, subject_did):
    uri = f"at://{did}/app.bsky.graph.follow/{rkey}"
    return (
        did, rkey, uri, "cid", "rev", ts, int(ts.timestamp() * 1_000_000), ts,
        subject_did,
        ts, "test", "bsky.follows", 0, 1, "v1", ts, ts.date(),
    )


def test_ml_features_causal_author_history_and_dynamics(spark, lakehouse):
    sdb = "silver_feat_test"
    gdb = "gold_feat_test"
    _create_silver_tables(spark, sdb, lakehouse)

    author = "c" * 64
    actor = "d" * 64
    u1 = f"at://{author}/app.bsky.feed.post/p1"
    u2 = f"at://{author}/app.bsky.feed.post/p2"

    t_p1 = T0
    t_p2 = T0 + timedelta(minutes=15)

    posts = [
        _post(author, "p1", t_p1, langs=["fr", "en"], hashtags=["ai", "data"]),
        _post(author, "p2", t_p2, langs=["en"], hashtags=[]),
    ]
    likes = [
        # sur p1 : 1 like a T+2m (avant p2), 2 likes a T+7m (entre 5m et 10m de p1, avant p2)
        _action(actor, "l1", t_p1 + timedelta(minutes=2), u1, author),
        _action(actor, "l2", t_p1 + timedelta(minutes=7), u1, author),
        _action(actor, "l3", t_p1 + timedelta(minutes=8), u1, author),
        # exactement au meme timestamp que p2 : DOIT etre exclu de l'historique anterieur de p2
        _action(actor, "l_same", t_p2, u1, author),
        # apres p2 (sur p2) : exclu de l'historique anterieur de p2, compte dans p2_5m
        _action(actor, "l_after", t_p2 + timedelta(minutes=3), u2, author),
    ]
    reposts = [
        _action(actor, "rp1", t_p1 + timedelta(minutes=4), u1, author),
    ]
    follows = [
        _follow(actor, "f1", t_p1 + timedelta(minutes=5), author),
        # apres p2 : exclu de l'historique anterieur de p2
        _follow(actor, "f2", t_p2 + timedelta(minutes=1), author),
    ]

    spark.createDataFrame(posts, spark.table(f"{sdb}.posts").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/posts")
    spark.createDataFrame(likes, spark.table(f"{sdb}.likes").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/likes")
    spark.createDataFrame(reposts, spark.table(f"{sdb}.reposts").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/reposts")
    spark.createDataFrame(follows, spark.table(f"{sdb}.follows").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/follows")

    write_post_engagement(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        window_start=T0,
        window_end=T0 + timedelta(hours=2),
        viral_threshold=3,
    )
    report = write_ml_features(spark, silver_db=sdb, gold_db=gdb, root=str(lakehouse))

    assert report["total_rows"] == 2
    assert report["null_numeric_feature_values"] == 0
    assert report["negative_delta_violations"] == 0
    assert report["has_raw_text_column"] is False

    rows = {r["uri"]: r.asDict() for r in spark.table(f"{gdb}.ml_features").collect()}

    r1 = rows[u1]
    assert r1["engagement_5m"] == 2  # l1 + rp1
    assert r1["engagement_10m"] == 4  # + l2 + l3
    assert r1["delta_engagement_5_10"] == 2
    assert r1["engagement_accel_5_10"] == 0.0  # (4-2) - 2
    assert r1["hashtags_count"] == 2
    assert r1["lang_count"] == 2
    assert r1["has_media"] == 1
    assert r1["has_embed"] == 1
    assert r1["author_prev_posts_count"] == 0
    assert r1["author_prev_likes_received"] == 0
    assert r1["author_prev_reposts_received"] == 0
    assert r1["author_prev_follows_gained"] == 0

    r2 = rows[u2]
    assert r2["author_prev_posts_count"] == 1
    # Strictement avant t_p2 : l1, l2, l3 (3 likes), PAS l_same ni l_after
    assert r2["author_prev_likes_received"] == 3
    assert r2["author_prev_reposts_received"] == 1
    assert r2["author_prev_follows_gained"] == 1
    assert r2["author_prev_avg_engagement"] == 2.0  # (3 + 1) / (1 + 1)
