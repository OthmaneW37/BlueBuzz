"""Tests Spark pour gold.fact_activity et gold.cube_activity (CUBE/ROLLUP)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bluebuzz.gold.cube import write_activity_cube
from bluebuzz.tables import SILVER_DDL

T0 = datetime(2026, 12, 2, 10, 15, 0, tzinfo=timezone.utc)


def _create_all_silver(spark, db: str, root):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for ent in ("posts", "likes", "reposts", "follows", "deletes"):
        loc = f"{root}/{db}/{ent}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {db}.{ent} ({SILVER_DDL[ent]}) "
            f"USING DELTA PARTITIONED BY (event_date) LOCATION '{loc}'"
        )


def test_fact_activity_and_cube_totals_and_hashtags(spark, lakehouse):
    sdb = "silver_cube_test"
    gdb = "gold_cube_test"
    _create_all_silver(spark, sdb, lakehouse)

    d1 = "1" * 64
    d2 = "2" * 64

    posts = [
        (d1, "p1", f"at://{d1}/app.bsky.feed.post/p1", "c", "r1", "create", T0, int(T0.timestamp() * 1e6), T0,
         "hi", 2, ["en"], ["ai", "bluesky"], 0, 0, False, False, None, False, None, None, None,
         T0, "test", "bsky.posts", 0, 1, "v1", T0, T0.date()),
        (d2, "p2", f"at://{d2}/app.bsky.feed.post/p2", "c", "r1", "create", T0 + timedelta(minutes=10),
         int((T0 + timedelta(minutes=10)).timestamp() * 1e6), T0,
         "yo", 2, [], ["ai"], 0, 0, False, False, "app.bsky.embed.gallery", False, None, None, None,
         T0, "test", "bsky.posts", 0, 2, "v1", T0, T0.date()),
        # update exclu
        (d1, "p1", f"at://{d1}/app.bsky.feed.post/p1", "c", "r2", "update", T0 + timedelta(minutes=1),
         int((T0 + timedelta(minutes=1)).timestamp() * 1e6), T0,
         "hi2", 3, ["en"], ["ai"], 0, 0, False, False, None, False, None, None, None,
         T0, "test", "bsky.posts", 0, 3, "v1", T0, T0.date()),
    ]
    likes = [
        (d2, "l1", f"at://{d2}/app.bsky.feed.like/l1", "c", "r1", T0 + timedelta(minutes=2),
         int((T0 + timedelta(minutes=2)).timestamp() * 1e6), T0,
         f"at://{d1}/app.bsky.feed.post/p1", "c", d1, "app.bsky.feed.post", "p1",
         T0, "test", "bsky.likes", 0, 1, "v1", T0, T0.date()),
    ]
    reposts = [
        (d2, "rp1", f"at://{d2}/app.bsky.feed.repost/rp1", "c", "r1", T0 + timedelta(minutes=3),
         int((T0 + timedelta(minutes=3)).timestamp() * 1e6), T0,
         f"at://{d1}/app.bsky.feed.post/p1", "c", d1, "app.bsky.feed.post", "p1",
         T0, "test", "bsky.reposts", 0, 1, "v1", T0, T0.date()),
    ]
    follows = [
        (d2, "f1", f"at://{d2}/app.bsky.graph.follow/f1", "c", "r1", T0 + timedelta(minutes=4),
         int((T0 + timedelta(minutes=4)).timestamp() * 1e6), T0, d1,
         T0, "test", "bsky.follows", 0, 1, "v1", T0, T0.date()),
    ]
    deletes = [
        (d2, "del1", f"at://{d2}/app.bsky.feed.like/del1", "app.bsky.feed.like", "likes", "r1",
         T0 + timedelta(minutes=5), int((T0 + timedelta(minutes=5)).timestamp() * 1e6),
         T0, "test", "bsky.deletes", 0, 1, "v1", T0, T0.date()),
    ]

    for name, rows in [("posts", posts), ("likes", likes), ("reposts", reposts),
                       ("follows", follows), ("deletes", deletes)]:
        spark.createDataFrame(rows, spark.table(f"{sdb}.{name}").schema).write.format("delta").mode("append").save(
            f"{lakehouse}/{sdb}/{name}"
        )

    report = write_activity_cube(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        min_hashtag_count=1,
    )

    assert report["fact_events_by_type"] == {"post": 2, "like": 1, "repost": 1, "follow": 1, "delete": 1}
    assert report["fact_total_events"] == 6
    assert report["cube_grand_total_events"] == 6
    assert report["grand_total_matches_fact"] is True
    assert set(report["cube_rows_by_type"]) == {"cube_core", "rollup_time_type", "top_hashtag_hour"}

    tags = {t["hashtag"]: t["mentions"] for t in report["top_hashtags"]}
    assert tags["ai"] == 2
    assert tags["bluesky"] == 1
