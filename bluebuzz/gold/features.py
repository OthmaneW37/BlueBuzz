"""Job batch Gold : construction de gold.ml_features (strictement <= T+10 min, sans texte).

Garanties anti-fuite et RGPD :
- Aucune variable ne depend d'evenements posterieurs a post.event_ts + 10 MINUTES.
- L'historique auteur (posts, likes, reposts, follows recus) est calcule par fenetre
  causale stricte ``time_us < post.time_us`` (rangeBetween(unboundedPreceding, -1)).
- Aucune colonne ``text`` brute n'est lue ni ecrite (minimisation RGPD).
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from bluebuzz.gold.tables import GOLD_DB, create_gold_table, gold_location

# Liste contractuelle des features autorisees a T+10 (partagee entre training et inference).
NUMERIC_FEATURE_COLS: tuple[str, ...] = (
    "likes_5m",
    "reposts_5m",
    "engagement_5m",
    "likes_10m",
    "reposts_10m",
    "engagement_10m",
    "delta_likes_5_10",
    "delta_reposts_5_10",
    "delta_engagement_5_10",
    "engagement_velocity_10m",
    "engagement_accel_5_10",
    "repost_ratio_10m",
    "early_momentum_ratio",
    "text_length",
    "hashtags_count",
    "mentions_count",
    "links_count",
    "has_link",
    "has_media",
    "has_embed",
    "is_reply",
    "is_quote",
    "lang_count",
    "hour_utc",
    "hour_sin",
    "hour_cos",
    "author_prev_posts_count",
    "author_prev_likes_received",
    "author_prev_reposts_received",
    "author_prev_follows_gained",
    "author_prev_avg_engagement",
)

CATEGORICAL_FEATURE_COLS: tuple[str, ...] = ("primary_lang",)


def _build_author_history(
    posts: DataFrame,
    likes: DataFrame,
    reposts: DataFrame,
    follows: DataFrame,
) -> DataFrame:
    """Historique strictement causal (ts < post.time_us) par auteur sans jointure inegalite."""
    p_ev = posts.select(
        F.col("did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.col("uri").alias("uri"),
        F.lit(1).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    l_ev = likes.select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(1).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    r_ev = reposts.select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(1).cast("bigint").alias("ev_repost"),
        F.lit(0).cast("bigint").alias("ev_follow"),
    )
    f_ev = follows.select(
        F.col("subject_did").alias("did"),
        F.col("time_us").cast("bigint").alias("ts_us"),
        F.lit(None).cast("string").alias("uri"),
        F.lit(0).cast("bigint").alias("ev_post"),
        F.lit(0).cast("bigint").alias("ev_like"),
        F.lit(0).cast("bigint").alias("ev_repost"),
        F.lit(1).cast("bigint").alias("ev_follow"),
    )

    timeline = p_ev.unionByName(l_ev).unionByName(r_ev).unionByName(f_ev)
    # rangeBetween(unboundedPreceding, -1) exclut strictement ts_us >= post.time_us
    w = Window.partitionBy("did").orderBy("ts_us").rangeBetween(Window.unboundedPreceding, -1)

    hist = (
        timeline.withColumn("author_prev_posts_count", F.coalesce(F.sum("ev_post").over(w), F.lit(0)).cast("bigint"))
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
    return hist


def build_ml_features(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
) -> DataFrame:
    """Assemble gold.ml_features depuis gold.post_engagement et les metadonnees Silver (sans text)."""
    eng = spark.table(f"{gold_db}.post_engagement")
    posts_meta = (
        spark.table(f"{silver_db}.posts")
        .where("operation = 'create'")
        .select(
            "uri",
            "did",
            "time_us",
            F.coalesce(F.size("hashtags"), F.lit(0)).cast("int").alias("hashtags_count"),
            F.coalesce(F.col("mentions_count"), F.lit(0)).cast("int").alias("mentions_count"),
            F.coalesce(F.col("links_count"), F.lit(0)).cast("int").alias("links_count"),
            F.coalesce(F.col("embed_type").isNotNull() & (F.length("embed_type") > 0), F.lit(False)).cast("int").alias("has_embed"),
            F.coalesce(F.size("langs"), F.lit(0)).cast("int").alias("lang_count"),
        )
    )
    # Limiter l'historique auteur aux auteurs presents dans gold.post_engagement
    posts_in_scope = posts_meta.join(eng.select("uri"), on="uri", how="inner")
    likes = spark.table(f"{silver_db}.likes").where("subject_collection = 'app.bsky.feed.post'")
    reposts = spark.table(f"{silver_db}.reposts").where("subject_collection = 'app.bsky.feed.post'")
    follows = spark.table(f"{silver_db}.follows")

    author_hist = _build_author_history(posts_in_scope, likes, reposts, follows)

    joined = (
        eng.join(
            posts_in_scope.select("uri", "hashtags_count", "mentions_count", "links_count", "has_embed", "lang_count"),
            on="uri",
            how="left",
        )
        .join(author_hist, on="uri", how="left")
    )

    two_pi_over_24 = 2.0 * math.pi / 24.0
    hour_col = F.hour("event_ts").cast("int")

    return (
        joined.withColumn("feature_cutoff_ts", F.col("event_ts") + F.expr("INTERVAL 10 MINUTES"))
        .withColumn("delta_likes_5_10", (F.col("likes_10m") - F.col("likes_5m")).cast("bigint"))
        .withColumn("delta_reposts_5_10", (F.col("reposts_10m") - F.col("reposts_5m")).cast("bigint"))
        .withColumn("delta_engagement_5_10", (F.col("engagement_10m") - F.col("engagement_5m")).cast("bigint"))
        .withColumn("engagement_velocity_10m", (F.col("engagement_10m").cast("double") / F.lit(10.0)))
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
        .withColumn("hashtags_count", F.coalesce("hashtags_count", F.lit(0)).cast("int"))
        .withColumn("mentions_count", F.coalesce("mentions_count", F.lit(0)).cast("int"))
        .withColumn("links_count", F.coalesce("links_count", F.lit(0)).cast("int"))
        .withColumn("has_link", F.col("has_link").cast("int"))
        .withColumn("has_media", F.col("has_media").cast("int"))
        .withColumn("has_embed", F.coalesce("has_embed", F.lit(0)).cast("int"))
        .withColumn("is_reply", F.col("is_reply").cast("int"))
        .withColumn("is_quote", F.col("is_quote").cast("int"))
        .withColumn("lang_count", F.coalesce("lang_count", F.lit(0)).cast("int"))
        .withColumn("hour_utc", hour_col)
        .withColumn("hour_sin", F.sin(hour_col.cast("double") * F.lit(two_pi_over_24)))
        .withColumn("hour_cos", F.cos(hour_col.cast("double") * F.lit(two_pi_over_24)))
        .withColumn("author_prev_posts_count", F.coalesce("author_prev_posts_count", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_likes_received", F.coalesce("author_prev_likes_received", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_reposts_received", F.coalesce("author_prev_reposts_received", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_follows_gained", F.coalesce("author_prev_follows_gained", F.lit(0)).cast("bigint"))
        .withColumn("author_prev_avg_engagement", F.coalesce("author_prev_avg_engagement", F.lit(0.0)).cast("double"))
        .withColumn("gold_ts", F.current_timestamp())
        .select(
            "uri",
            "did",
            "event_ts",
            "event_date",
            "feature_cutoff_ts",
            "likes_5m",
            "reposts_5m",
            "engagement_5m",
            "likes_10m",
            "reposts_10m",
            "engagement_10m",
            "delta_likes_5_10",
            "delta_reposts_5_10",
            "delta_engagement_5_10",
            "engagement_velocity_10m",
            "engagement_accel_5_10",
            "repost_ratio_10m",
            "early_momentum_ratio",
            "text_length",
            "hashtags_count",
            "mentions_count",
            "links_count",
            "has_link",
            "has_media",
            "has_embed",
            "is_reply",
            "is_quote",
            "primary_lang",
            "lang_count",
            "hour_utc",
            "hour_sin",
            "hour_cos",
            "author_prev_posts_count",
            "author_prev_likes_received",
            "author_prev_reposts_received",
            "author_prev_follows_gained",
            "author_prev_avg_engagement",
            "engagement_60m",
            "is_h1_eligible",
            "is_viral_h1",
            "gold_ts",
        )
    )


def write_ml_features(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
    root: str | None = None,
) -> dict:
    """Calcule, ecrit et verifie gold.ml_features."""
    full_name = create_gold_table(spark, "ml_features", db=gold_db, root=root)
    location = gold_location("ml_features", root=root)

    df = build_ml_features(spark, silver_db=silver_db, gold_db=gold_db)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "false")
        .partitionBy("event_date")
        .save(location)
    )

    written = spark.table(full_name)
    null_exprs = [F.sum(F.col(c).isNull().cast("bigint")).alias(f"null_{c}") for c in NUMERIC_FEATURE_COLS]
    stats = written.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("uri").alias("unique_uris"),
        F.sum(F.col("is_h1_eligible").cast("bigint")).alias("eligible_rows"),
        F.sum(F.when(F.col("delta_engagement_5_10") < 0, 1).otherwise(0)).alias("negative_deltas"),
        F.avg("engagement_10m").alias("avg_engagement_10m"),
        F.avg("author_prev_posts_count").alias("avg_author_prev_posts"),
        F.avg("author_prev_likes_received").alias("avg_author_prev_likes"),
        F.avg("text_length").alias("avg_text_length"),
        F.sum(F.col("has_media").cast("bigint")).alias("media_posts"),
        F.sum(F.col("is_reply").cast("bigint")).alias("reply_posts"),
        *null_exprs,
    ).first().asDict()

    null_feature_total = sum(int(stats[f"null_{c}"] or 0) for c in NUMERIC_FEATURE_COLS)
    top_langs = [
        {"primary_lang": r["primary_lang"], "posts": int(r["cnt"])}
        for r in written.groupBy("primary_lang").agg(F.count("*").alias("cnt")).orderBy(F.desc("cnt")).limit(8).collect()
    ]

    return {
        "table": full_name,
        "location": location,
        "total_rows": int(stats["total_rows"] or 0),
        "unique_uris": int(stats["unique_uris"] or 0),
        "eligible_rows": int(stats["eligible_rows"] or 0),
        "numeric_features_count": len(NUMERIC_FEATURE_COLS),
        "categorical_features_count": len(CATEGORICAL_FEATURE_COLS),
        "null_numeric_feature_values": null_feature_total,
        "negative_delta_violations": int(stats["negative_deltas"] or 0),
        "has_raw_text_column": "text" in written.columns,
        "avg_engagement_10m": round(float(stats["avg_engagement_10m"] or 0.0), 4),
        "avg_author_prev_posts": round(float(stats["avg_author_prev_posts"] or 0.0), 4),
        "avg_author_prev_likes": round(float(stats["avg_author_prev_likes"] or 0.0), 4),
        "avg_text_length": round(float(stats["avg_text_length"] or 0.0), 2),
        "media_posts": int(stats["media_posts"] or 0),
        "reply_posts": int(stats["reply_posts"] or 0),
        "top_langs": top_langs,
    }


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--silver-db", default="silver")
    ap.add_argument("--gold-db", default=GOLD_DB)
    ap.add_argument("--output", help="Fichier JSON pour enregistrer les statistiques")
    args = ap.parse_args(argv)

    spark = get_spark("gold-features")
    try:
        report = write_ml_features(spark, silver_db=args.silver_db, gold_db=args.gold_db)
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("GOLD-FEATURES " + payload)
    finally:
        spark.stop()
