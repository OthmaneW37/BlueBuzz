"""Tests Spark pour gold.post_engagement (fenetres T+5/10/30/60, exclusions, label H+1)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from bluebuzz.gold.engagement import write_post_engagement
from bluebuzz.tables import SILVER_DDL

T0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)


def _create_empty_silver(spark, db: str, root):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for ent in ("posts", "likes", "reposts"):
        loc = f"{root}/{db}/{ent}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {db}.{ent} ({SILVER_DDL[ent]}) "
            f"USING DELTA PARTITIONED BY (event_date) LOCATION '{loc}'"
        )


def _make_post(did, rkey, ts, op="create", langs=None, has_media=False, embed_type=None,
               is_reply=False, reply_parent_uri=None, quote_uri=None, text_length=42):
    uri = f"at://{did}/app.bsky.feed.post/{rkey}"
    return (
        did, rkey, uri, "cid1", "rev1", op, ts, int(ts.timestamp() * 1_000_000), ts,
        "texte sensible @user", text_length, langs, ["ai"], 1, 0, False,
        has_media, embed_type, is_reply, reply_parent_uri, None, quote_uri,
        ts, "test", "bsky.posts", 0, 1, "v1", ts, ts.date(),
    )


def _make_action(did, rkey, ts, subject_uri, subject_did, subject_collection="app.bsky.feed.post"):
    uri = f"at://{did}/{subject_collection}/{rkey}"
    return (
        did, rkey, uri, "cid1", "rev1", ts, int(ts.timestamp() * 1_000_000), ts,
        subject_uri, "scid1", subject_did, subject_collection, "srkey",
        ts, "test", "bsky.likes", 0, 1, "v1", ts, ts.date(),
    )


def test_post_engagement_windows_exclusions_and_label(spark, lakehouse):
    sdb = "silver_eng_test"
    gdb = "gold_eng_test"
    _create_empty_silver(spark, sdb, lakehouse)

    d_author = "a" * 64
    d_actor = "b" * 64
    u1 = f"at://{d_author}/app.bsky.feed.post/p1"
    u2 = f"at://{d_author}/app.bsky.feed.post/p2"
    u3 = f"at://{d_author}/app.bsky.feed.post/p3"

    posts_rows = [
        # p1 : eligible, gallery embed (has_media=False doit passer a True), sans langs -> unknown
        _make_post(d_author, "p1", T0, langs=[], has_media=False, embed_type="app.bsky.embed.gallery"),
        # mise a jour de p1 : doit etre exclue (operation='update')
        _make_post(d_author, "p1", T0 + timedelta(minutes=2), op="update"),
        # p2 : eligible, aucun engagement -> conserve par LEFT JOIN
        _make_post(d_author, "p2", T0 + timedelta(minutes=5), langs=["FR"]),
        # p3 : publie dans la derniere heure (T0 + 90m sur fenetre [T0, T0+120m[) -> non eligible H+1
        _make_post(d_author, "p3", T0 + timedelta(minutes=90), langs=["en"]),
        # reponse a p1 a T+8m et citation de p1 a T+20m
        _make_post(d_actor, "r1", T0 + timedelta(minutes=8), is_reply=True, reply_parent_uri=u1),
        _make_post(d_actor, "q1", T0 + timedelta(minutes=20), quote_uri=u1),
    ]
    likes_rows = [
        # anterieur au post : exclu
        _make_action(d_actor, "l_neg", T0 - timedelta(seconds=1), u1, d_author),
        # T+3m : dans 5, 10, 30, 60
        _make_action(d_actor, "l_3m", T0 + timedelta(minutes=3), u1, d_author),
        # T+10m exact : dans 10, 30, 60 (pas 5)
        _make_action(d_actor, "l_10m", T0 + timedelta(minutes=10), u1, d_author),
        # T+45m : dans 60 uniquement
        _make_action(d_actor, "l_45m", T0 + timedelta(minutes=45), u1, d_author),
        # T+61m : hors fenetre H+1
        _make_action(d_actor, "l_61m", T0 + timedelta(minutes=61), u1, d_author),
        # autre collection : exclu
        _make_action(d_actor, "l_gen", T0 + timedelta(minutes=2), u1, d_author,
                     subject_collection="app.bsky.feed.generator"),
    ]
    reposts_rows = [
        # T+4m : dans 5, 10, 30, 60
        _make_action(d_actor, "rp_4m", T0 + timedelta(minutes=4), u1, d_author),
        # T+25m : dans 30, 60
        _make_action(d_actor, "rp_25m", T0 + timedelta(minutes=25), u1, d_author),
    ]

    p_schema = spark.table(f"{sdb}.posts").schema
    l_schema = spark.table(f"{sdb}.likes").schema
    r_schema = spark.table(f"{sdb}.reposts").schema
    spark.createDataFrame(posts_rows, p_schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/posts")
    spark.createDataFrame(likes_rows, l_schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/likes")
    spark.createDataFrame(reposts_rows, r_schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/reposts")

    report = write_post_engagement(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        window_start=T0,
        window_end=T0 + timedelta(hours=2),
        viral_threshold=5,
    )

    df = spark.table(f"{gdb}.post_engagement")
    assert "text" not in df.columns
    assert report["total_posts"] == 5  # 5 creations (update exclu)
    assert report["unique_uris"] == 5
    assert report["non_monotonic_violations"] == 0

    rows = {r["uri"]: r.asDict() for r in df.collect()}

    p1 = rows[u1]
    assert p1["primary_lang"] == "unknown"
    assert p1["has_media"] is True
    assert (p1["likes_5m"], p1["likes_10m"], p1["likes_30m"], p1["likes_60m"]) == (1, 2, 2, 3)
    assert (p1["reposts_5m"], p1["reposts_10m"], p1["reposts_30m"], p1["reposts_60m"]) == (1, 1, 2, 2)
    assert (p1["engagement_5m"], p1["engagement_10m"], p1["engagement_30m"], p1["engagement_60m"]) == (2, 3, 4, 5)
    assert (p1["replies_5m"], p1["replies_10m"], p1["replies_60m"]) == (0, 1, 1)
    assert (p1["quotes_10m"], p1["quotes_30m"], p1["quotes_60m"]) == (0, 1, 1)
    assert p1["is_h1_eligible"] is True
    assert p1["is_viral_h1"] == 1

    p2 = rows[u2]
    assert p2["primary_lang"] == "fr"
    assert p2["has_media"] is False
    assert p2["is_quote"] is False
    assert p2["engagement_60m"] == 0
    assert p2["is_h1_eligible"] is True
    assert p2["is_viral_h1"] == 0

    p3 = rows[u3]
    assert p3["is_h1_eligible"] is False
    assert p3["is_viral_h1"] is None
