"""Job Structured Streaming Gold : scoring des posts a T+10 min dans gold.predictions.

Fonctionnement :
- Lit le flux Delta `silver.posts` en Structured Streaming (ignoreDeletes/ignoreChanges pour
  supporter `propagate-deletes`), avec checkpoint persistant `/lakehouse/checkpoints/gold_predictions`.
- Dans chaque micro-lot (`foreachBatch`), selectionne les creations matures
  (`event_ts <= ref_ts - maturity_minutes`, par defaut 12 min pour couvrir la fenetre T+10
  plus ~2 min de latence Jetstream -> Silver) non encore presentes dans `gold.predictions`.
- Calcule les memes 32 variables strictement <= T+10 min (sans texte brut), applique le modele
  champion charge depuis le registre MLflow, puis ecrit via Delta MERGE sur `uri` (idempotent,
  zero doublon meme en cas de reprise ou rejeu).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from bluebuzz import config
from bluebuzz.gold.ml_train import REGISTERED_MODEL_NAME
from bluebuzz.gold.tables import GOLD_DB, create_gold_table, gold_location


def _parse_ts(iso: str) -> datetime:
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _ts_lit(dt: datetime) -> F.Column:
    return F.timestamp_micros(F.lit(int(round(dt.timestamp() * 1_000_000))))


def load_registered_champion(
    model_name: str = REGISTERED_MODEL_NAME,
    alias: str = "champion",
    tracking_uri: str | None = None,
    dfs_tmpdir: str = "/lakehouse/mlflow/tmp",
):
    """Charge le modele MLlib depuis le registre MLflow et recupere ses metadonnees."""
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")
    uri = tracking_uri or os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    mlflow.set_tracking_uri(uri)
    Path(dfs_tmpdir).mkdir(parents=True, exist_ok=True)

    client = MlflowClient()
    mv = client.get_model_version_by_alias(model_name, alias)
    tags = mv.tags or {}
    decision_threshold = float(tags.get("decision_threshold", "0.5"))
    model = mlflow.spark.load_model(f"models:/{model_name}@{alias}", dfs_tmpdir=dfs_tmpdir)
    meta = {
        "model_name": model_name,
        "model_version": str(mv.version),
        "model_run_id": str(mv.run_id),
        "decision_threshold": decision_threshold,
    }
    return model, meta


def _compute_t10_features_for_posts(
    spark: SparkSession,
    candidate_posts: DataFrame,
    silver_db: str = "silver",
) -> DataFrame:
    """Calcule a la volee les 32 features T+10 (sans texte brut) pour un lot de posts matures."""
    likes = spark.table(f"{silver_db}.likes").where("subject_collection = 'app.bsky.feed.post'")
    reposts = spark.table(f"{silver_db}.reposts").where("subject_collection = 'app.bsky.feed.post'")
    follows = spark.table(f"{silver_db}.follows")
    all_posts = spark.table(f"{silver_db}.posts").where("operation = 'create'")

    p_win = candidate_posts.select(F.col("uri").alias("p_uri"), F.col("event_ts").alias("p_ts"))

    def _agg_10m(actions: DataFrame, prefix: str) -> DataFrame:
        a = actions.select(F.col("subject_uri").alias("target_uri"), F.col("event_ts").alias("a_ts"))
        return (
            a.join(p_win, a.target_uri == p_win.p_uri, "inner")
            .where(
                (F.col("a_ts") >= F.col("p_ts"))
                & (F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 10 MINUTES"))
            )
            .groupBy(F.col("p_uri").alias("uri"))
            .agg(
                F.sum(F.when(F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 5 MINUTES"), 1).otherwise(0))
                .cast("bigint")
                .alias(f"{prefix}_5m"),
                F.count("*").cast("bigint").alias(f"{prefix}_10m"),
            )
        )

    likes_10 = _agg_10m(likes, "likes")
    reposts_10 = _agg_10m(reposts, "reposts")

    # Historique auteur strictement causal (< time_us) limite aux auteurs du lot
    target_dids = candidate_posts.select("did").distinct()
    p_ev = all_posts.join(target_dids, on="did", how="inner").select(
        F.col("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.col("uri"),
        F.lit(1).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    l_ev = likes.join(target_dids, likes.subject_did == target_dids.did, "inner").select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(1).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    r_ev = reposts.join(target_dids, reposts.subject_did == target_dids.did, "inner").select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(1).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    f_ev = follows.join(target_dids, follows.subject_did == target_dids.did, "inner").select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(1).cast("bigint").alias("ev_follow"),
    )

    w = Window.partitionBy("did").orderBy("ts_us").rangeBetween(Window.unboundedPreceding, -1)
    hist = (
        p_ev.unionByName(l_ev)
        .unionByName(r_ev)
        .unionByName(f_ev)
        .withColumn("author_prev_posts_count", F.coalesce(F.sum("ev_post").over(w), F.lit(0)).cast("bigint"))
        .withColumn("author_prev_likes_received", F.coalesce(F.sum("ev_like").over(w), F.lit(0)).cast("bigint"))
        .withColumn("author_prev_reposts_received", F.coalesce(F.sum("ev_repost").over(w), F.lit(0)).cast("bigint"))
        .withColumn("author_prev_follows_gained", F.coalesce(F.sum("ev_follow").over(w), F.lit(0)).cast("bigint"))
        .where(F.col("uri").isNotNull())
        .select(
            "uri",
            "author_prev_posts_count",
            "author_prev_likes_received",
            "author_prev_reposts_received",
            "author_prev_follows_gained",
            (
                (F.col("author_prev_likes_received") + F.col("author_prev_reposts_received")).cast("double")
                / (F.col("author_prev_posts_count") + F.lit(1.0))
            ).alias("author_prev_avg_engagement"),
        )
    )

    base = candidate_posts.select(
        "uri",
        "did",
        "event_ts",
        "event_date",
        F.when(
            F.col("langs").isNull() | (F.size("langs") == 0) | (F.trim(F.col("langs")[0]) == ""),
            F.lit("unknown"),
        )
        .otherwise(F.lower(F.trim(F.col("langs")[0])))
        .alias("primary_lang"),
        F.coalesce(F.col("text_length"), F.lit(0)).cast("int").alias("text_length"),
        F.coalesce(F.size("hashtags"), F.lit(0)).cast("int").alias("hashtags_count"),
        F.coalesce(F.col("mentions_count"), F.lit(0)).cast("int").alias("mentions_count"),
        F.coalesce(F.col("links_count"), F.lit(0)).cast("int").alias("links_count"),
        F.coalesce(F.col("has_link"), F.lit(False)).cast("int").alias("has_link"),
        F.coalesce(
            F.coalesce(F.col("has_media"), F.lit(False))
            | (F.col("embed_type") == F.lit("app.bsky.embed.gallery")),
            F.lit(False),
        )
        .cast("int")
        .alias("has_media"),
        F.coalesce(F.col("embed_type").isNotNull() & (F.length("embed_type") > 0), F.lit(False))
        .cast("int")
        .alias("has_embed"),
        F.coalesce(F.col("is_reply"), F.lit(False)).cast("int").alias("is_reply"),
        F.coalesce(F.col("quote_uri").isNotNull() & (F.length("quote_uri") > 0), F.lit(False))
        .cast("int")
        .alias("is_quote"),
        F.coalesce(F.size("langs"), F.lit(0)).cast("int").alias("lang_count"),
    )

    two_pi_over_24 = 2.0 * math.pi / 24.0
    hour_col = F.hour("event_ts").cast("int")

    return (
        base.join(likes_10, on="uri", how="left")
        .join(reposts_10, on="uri", how="left")
        .join(hist, on="uri", how="left")
        .withColumn("likes_5m", F.coalesce("likes_5m", F.lit(0)).cast("bigint"))
        .withColumn("reposts_5m", F.coalesce("reposts_5m", F.lit(0)).cast("bigint"))
        .withColumn("engagement_5m", (F.col("likes_5m") + F.col("reposts_5m")).cast("bigint"))
        .withColumn("likes_10m", F.coalesce("likes_10m", F.lit(0)).cast("bigint"))
        .withColumn("reposts_10m", F.coalesce("reposts_10m", F.lit(0)).cast("bigint"))
        .withColumn("engagement_10m", (F.col("likes_10m") + F.col("reposts_10m")).cast("bigint"))
        .withColumn("delta_likes_5_10", (F.col("likes_10m") - F.col("likes_5m")).cast("bigint"))
        .withColumn("delta_reposts_5_10", (F.col("reposts_10m") - F.col("reposts_5m")).cast("bigint"))
        .withColumn("delta_engagement_5_10", (F.col("engagement_10m") - F.col("engagement_5m")).cast("bigint"))
        .withColumn("engagement_velocity_10m", F.col("engagement_10m").cast("double") / F.lit(10.0))
        .withColumn(
            "engagement_accel_5_10",
            ((F.col("engagement_10m") - F.col("engagement_5m")) - F.col("engagement_5m")).cast("double"),
        )
        .withColumn(
            "repost_ratio_10m",
            F.col("reposts_10m").cast("double") / (F.col("engagement_10m").cast("double") + F.lit(1.0)),
        )
        .withColumn(
            "early_momentum_ratio",
            F.col("engagement_10m").cast("double") / (F.col("engagement_5m").cast("double") + F.lit(1.0)),
        )
        .withColumn("hour_utc", hour_col)
        .withColumn("hour_sin", F.sin(hour_col.cast("double") * F.lit(two_pi_over_24)))
        .withColumn("hour_cos", F.cos(hour_col.cast("double") * F.lit(two_pi_over_24)))
        .withColumn("author_prev_posts_count", F.coalesce("author_prev_posts_count", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_likes_received", F.coalesce("author_prev_likes_received", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_reposts_received", F.coalesce("author_prev_reposts_received", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_follows_gained", F.coalesce("author_prev_follows_gained", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_avg_engagement", F.coalesce("author_prev_avg_engagement", F.lit(0.0)).cast("double"))
    )


