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


def run_streaming_predictions(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
    root: str | None = None,
    checkpoint_dir: str | None = None,
    model_name: str = REGISTERED_MODEL_NAME,
    model_alias: str = "champion",
    tracking_uri: str | None = None,
    dfs_tmpdir: str = "/lakehouse/mlflow/tmp",
    maturity_minutes: int = 12,
    clock_mode: str = "dataset",
    available_now: bool = True,
    trigger_interval: str = "60 seconds",
    min_post_ts: datetime | None = None,
) -> dict:
    """Lance le scoring Structured Streaming vers gold.predictions avec checkpoint et MERGE."""
    full_name = create_gold_table(spark, "predictions", db=gold_db, root=root)
    location = gold_location("predictions", root=root)
    ckpt = checkpoint_dir or (f"{root.rstrip('/')}/checkpoints/gold_predictions" if root else config.checkpoint("gold_predictions"))

    model, meta = load_registered_champion(
        model_name=model_name,
        alias=model_alias,
        tracking_uri=tracking_uri,
        dfs_tmpdir=dfs_tmpdir,
    )
    decision_threshold = float(meta["decision_threshold"])
    batches_processed = 0
    rows_merged_total = 0

    def _score_batch(batch_df: DataFrame, batch_id: int) -> None:
        nonlocal batches_processed, rows_merged_total
        batches_processed += 1

        if clock_mode == "wall":
            ref_col = F.current_timestamp()
        else:
            # Horloge du jeu : dernier event_ts disponible dans Silver
            p_max = spark.table(f"{silver_db}.posts").agg(F.max("event_ts").alias("mx")).first()["mx"]
            l_max = spark.table(f"{silver_db}.likes").agg(F.max("event_ts").alias("mx")).first()["mx"]
            cands = [ts for ts in (p_max, l_max) if ts is not None]
            if not cands:
                return
            ref_dt = max(cands).replace(tzinfo=timezone.utc)
            ref_col = _ts_lit(ref_dt)

        all_creations = spark.table(f"{silver_db}.posts").where("operation = 'create'")
        if min_post_ts is not None:
            all_creations = all_creations.where(F.col("event_ts") >= _ts_lit(min_post_ts))

        mature = all_creations.where(
            F.col("event_ts") <= ref_col - F.expr(f"INTERVAL {int(maturity_minutes)} MINUTES")
        )
        existing_uris = spark.table(full_name).select("uri")
        to_score = mature.join(existing_uris, on="uri", how="left_anti").dropDuplicates(["uri"])

        if to_score.isEmpty():
            return

        feat_df = _compute_t10_features_for_posts(spark, to_score, silver_db=silver_db)
        scored = model.transform(feat_df)

        out_df = (
            scored.withColumn("viral_probability", vector_to_array(F.col("probability")).getItem(1).cast("double"))
            .withColumn(
                "predicted_viral",
                F.when(F.col("viral_probability") >= F.lit(decision_threshold), F.lit(1)).otherwise(F.lit(0)).cast("int"),
            )
            .withColumn("decision_threshold", F.lit(decision_threshold).cast("double"))
            .withColumn("model_name", F.lit(meta["model_name"]))
            .withColumn("model_version", F.lit(meta["model_version"]))
            .withColumn("model_run_id", F.lit(meta["model_run_id"]))
            .withColumn("scoring_mode", F.lit("streaming"))
            .withColumn("scored_at_ts", F.current_timestamp())
            .select(
                "uri",
                "did",
                F.col("event_ts").alias("post_event_ts"),
                "scored_at_ts",
                "event_date",
                "likes_5m",
                "reposts_5m",
                "engagement_5m",
                "likes_10m",
                "reposts_10m",
                "engagement_10m",
                "viral_probability",
                "predicted_viral",
                "decision_threshold",
                "model_name",
                "model_version",
                "model_run_id",
                "scoring_mode",
            )
        )

        batch_count = out_df.count()
        if batch_count == 0:
            return

        delta_target = DeltaTable.forPath(spark, location)
        (
            delta_target.alias("t")
            .merge(out_df.alias("s"), "t.uri = s.uri")
            .whenNotMatchedInsertAll()
            .execute()
        )
        rows_merged_total += batch_count

    stream_src = (
        spark.readStream.format("delta")
        .option("ignoreDeletes", "true")
        .option("ignoreChanges", "true")
        .table(f"{silver_db}.posts")
        .where("operation = 'create'")
    )

    writer = (
        stream_src.writeStream.foreachBatch(_score_batch)
        .option("checkpointLocation", ckpt)
        .queryName("gold_predictions_stream")
    )
    if available_now:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
    else:
        query = writer.trigger(processingTime=trigger_interval).start()
        query.awaitTermination()

    preds = spark.table(full_name)
    agg = preds.agg(
        F.count("*").alias("total_predictions"),
        F.countDistinct("uri").alias("unique_uris"),
        F.sum(F.col("predicted_viral").cast("bigint")).alias("predicted_viral_count"),
        F.avg("viral_probability").alias("avg_viral_probability"),
        F.max("viral_probability").alias("max_viral_probability"),
    ).first().asDict()

    total_n = int(agg["total_predictions"] or 0)
    unique_n = int(agg["unique_uris"] or 0)
    viral_n = int(agg["predicted_viral_count"] or 0)

    return {
        "table": full_name,
        "location": location,
        "checkpoint": ckpt,
        "batches_processed": batches_processed,
        "rows_merged_in_run": rows_merged_total,
        "total_predictions": total_n,
        "unique_uris": unique_n,
        "duplicate_uris": total_n - unique_n,
        "predicted_viral_count": viral_n,
        "predicted_viral_rate_pct": round(100.0 * viral_n / total_n, 4) if total_n else 0.0,
        "avg_viral_probability": round(float(agg["avg_viral_probability"] or 0.0), 6),
        "max_viral_probability": round(float(agg["max_viral_probability"] or 0.0), 6),
        **meta,
        "maturity_minutes": maturity_minutes,
        "clock_mode": clock_mode,
        "available_now": available_now,
    }


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--silver-db", default="silver")
    ap.add_argument("--gold-db", default=GOLD_DB)
    ap.add_argument("--model-name", default=REGISTERED_MODEL_NAME)
    ap.add_argument("--model-alias", default="champion")
    ap.add_argument("--tracking-uri", default=None)
    ap.add_argument("--maturity-minutes", type=int, default=12)
    ap.add_argument("--clock", choices=["dataset", "wall"], default="dataset")
    ap.add_argument("--trigger", default="60 seconds")
    ap.add_argument("--available-now", action="store_true", help="Traite les micro-lots disponibles puis s arrete")
    ap.add_argument("--min-post-ts", help="Optionnel : ne scorer que les posts >= ISO UTC")
    ap.add_argument("--checkpoint", default=None)
    ap.add_argument("--output", help="Fichier JSON pour enregistrer les statistiques de scoring")
    args = ap.parse_args(argv)

    spark = get_spark("gold-predict")
    try:
        report = run_streaming_predictions(
            spark,
            silver_db=args.silver_db,
            gold_db=args.gold_db,
            checkpoint_dir=args.checkpoint,
            model_name=args.model_name,
            model_alias=args.model_alias,
            tracking_uri=args.tracking_uri,
            maturity_minutes=args.maturity_minutes,
            clock_mode=args.clock,
            available_now=args.available_now,
            trigger_interval=args.trigger,
            min_post_ts=_parse_ts(args.min_post_ts) if args.min_post_ts else None,
        )
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("GOLD-PREDICT " + payload)
    finally:
        spark.stop()
