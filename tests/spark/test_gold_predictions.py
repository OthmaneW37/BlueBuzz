"""Tests Spark pour gold.predictions : Structured Streaming, maturite T+12, reprise et idempotence."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from bluebuzz.gold.engagement import write_post_engagement
from bluebuzz.gold.features import write_ml_features
from bluebuzz.gold.ml_train import train_and_evaluate
from bluebuzz.gold.predict import run_streaming_predictions
from bluebuzz.tables import SILVER_DDL

T0 = datetime(2026, 12, 2, 4, 0, 0, tzinfo=timezone.utc)


def _create_silver(spark, db: str, root):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for ent in ("posts", "likes", "reposts", "follows"):
        loc = f"{root}/{db}/{ent}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {db}.{ent} ({SILVER_DDL[ent]}) "
            f"USING DELTA PARTITIONED BY (event_date) LOCATION '{loc}'"
        )


def test_streaming_predictions_maturity_resume_and_idempotence(spark, lakehouse, tmp_path):
    pytest.importorskip("mlflow")
    sdb = "silver_pred_test"
    gdb = "gold_pred_test"
    _create_silver(spark, sdb, lakehouse)

    author = "e" * 64
    actor = "f" * 64

    posts, likes, reposts, follows = [], [], [], []
    # 11 heures de posts (2 par tranche de 20 min = 33 posts) + likes pour entrainer un mini-modele
    idx = 0
    for h in range(11):
        for j in range(6):
            idx += 1
            ts = T0 + timedelta(hours=h, minutes=j * 9)
            rkey = f"p{idx}"
            uri = f"at://{author}/app.bsky.feed.post/{rkey}"
            posts.append((
                author, rkey, uri, "c", "r1", "create", ts, int(ts.timestamp() * 1e6), ts,
                "texte prive", 50, ["en"], ["news"], 0, 0, False, False, None, False, None, None, None,
                ts, "test", "bsky.posts", 0, idx, "v1", ts, ts.date(),
            ))
            # 1 post sur 6 recoit 4 likes dans les 10 premieres min (classe positive)
            if j == 0:
                for k in range(4):
                    lts = ts + timedelta(minutes=2 + k)
                    likes.append((
                        actor, f"l_{idx}_{k}", f"at://{actor}/app.bsky.feed.like/l_{idx}_{k}", "c", "r1",
                        lts, int(lts.timestamp() * 1e6), lts, uri, "c", author, "app.bsky.feed.post", rkey,
                        lts, "test", "bsky.likes", 0, idx, "v1", lts, lts.date(),
                    ))

    # Post trop recent (a 5 min de la fin de la fenetre) : ne doit PAS etre score au 1er run
    t_latest = T0 + timedelta(hours=11, minutes=30)
    t_immature = t_latest - timedelta(minutes=5)
    posts.append((
        author, "p_immature", f"at://{author}/app.bsky.feed.post/p_immature", "c", "r1", "create",
        t_immature, int(t_immature.timestamp() * 1e6), t_immature,
        "recent", 10, ["fr"], [], 0, 0, False, False, None, False, None, None, None,
        t_immature, "test", "bsky.posts", 0, 999, "v1", t_immature, t_immature.date(),
    ))
    likes.append((
        actor, "l_clock", f"at://{actor}/app.bsky.feed.like/l_clock", "c", "r1",
        t_latest, int(t_latest.timestamp() * 1e6), t_latest,
        f"at://{author}/app.bsky.feed.post/p1", "c", author, "app.bsky.feed.post", "p1",
        t_latest, "test", "bsky.likes", 0, 999, "v1", t_latest, t_latest.date(),
    ))

    spark.createDataFrame(posts, spark.table(f"{sdb}.posts").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/posts")
    spark.createDataFrame(likes, spark.table(f"{sdb}.likes").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/likes")

    write_post_engagement(spark, silver_db=sdb, gold_db=gdb, root=str(lakehouse),
                          window_start=T0, window_end=T0 + timedelta(hours=12), viral_threshold=3)
    write_ml_features(spark, silver_db=sdb, gold_db=gdb, root=str(lakehouse))

    mlflow_db = tmp_path / "mlflow_pred.db"
    dfs_tmp = tmp_path / "dfs_tmp_pred"
    train_and_evaluate(
        spark,
        gold_db=gdb,
        train_end=T0 + timedelta(hours=6),
        val_start=T0 + timedelta(hours=7),
        val_end=T0 + timedelta(hours=8, minutes=30),
        test_start=T0 + timedelta(hours=9, minutes=30),
        test_end=T0 + timedelta(hours=11),
        tracking_uri=f"sqlite:///{mlflow_db}",
        experiment_name="test-stream-pred",
        register_model=True,
        dfs_tmpdir=str(dfs_tmp),
        gbt_max_iter=4,
        lr_max_iter=10,
    )

    ckpt = str(tmp_path / "ckpt_pred")
    # 1er run streaming (availableNow) : p_immature ne doit pas etre score
    rep1 = run_streaming_predictions(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        checkpoint_dir=ckpt,
        tracking_uri=f"sqlite:///{mlflow_db}",
        dfs_tmpdir=str(dfs_tmp),
        maturity_minutes=12,
        clock_mode="dataset",
        available_now=True,
    )
    assert rep1["total_predictions"] == idx
    assert rep1["duplicate_uris"] == 0
    uris1 = {r["uri"] for r in spark.table(f"{gdb}.predictions").select("uri").collect()}
    assert f"at://{author}/app.bsky.feed.post/p_immature" not in uris1

    # 2e run avec le meme checkpoint (aucune nouvelle donnee) : idempotent, 0 doublon
    rep2 = run_streaming_predictions(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        checkpoint_dir=ckpt,
        tracking_uri=f"sqlite:///{mlflow_db}",
        dfs_tmpdir=str(dfs_tmp),
        maturity_minutes=12,
        clock_mode="dataset",
        available_now=True,
    )
    assert rep2["total_predictions"] == idx
    assert rep2["rows_merged_in_run"] == 0
    assert rep2["duplicate_uris"] == 0

    # Avance du flux (+20 min) : un nouveau post arrive, p_immature devient mature -> score exactement 1 fois
    t_future = t_latest + timedelta(minutes=20)
    new_post = [(
        author, "p_new", f"at://{author}/app.bsky.feed.post/p_new", "c", "r1", "create",
        t_future, int(t_future.timestamp() * 1e6), t_future,
        "new", 10, ["en"], [], 0, 0, False, False, None, False, None, None, None,
        t_future, "test", "bsky.posts", 0, 1000, "v1", t_future, t_future.date(),
    )]
    spark.createDataFrame(new_post, spark.table(f"{sdb}.posts").schema).write.format("delta").mode("append").save(f"{lakehouse}/{sdb}/posts")

    rep3 = run_streaming_predictions(
        spark,
        silver_db=sdb,
        gold_db=gdb,
        root=str(lakehouse),
        checkpoint_dir=ckpt,
        tracking_uri=f"sqlite:///{mlflow_db}",
        dfs_tmpdir=str(dfs_tmp),
        maturity_minutes=12,
        clock_mode="dataset",
        available_now=True,
    )
    assert rep3["total_predictions"] == idx + 1
    assert rep3["rows_merged_in_run"] == 1
    assert rep3["duplicate_uris"] == 0
    uris3 = {r["uri"] for r in spark.table(f"{gdb}.predictions").select("uri").collect()}
    assert f"at://{author}/app.bsky.feed.post/p_immature" in uris3
