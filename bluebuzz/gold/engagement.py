"""Job batch Gold : calcul de gold.post_engagement (T+5/10/30/60 min) et label H+1.

Regles appliquees (docs/volet2/definition_label.md) :
- Horloge de reference : event_ts (UTC Jetstream), jamais created_at.
- Population : creations de posts (operation = 'create'), toutes langues et reponses incluses.
- Jointures gauches (LEFT JOIN) depuis silver.posts pour conserver les posts a 0 engagement.
- Exclusion explicite des actions anterieures a la creation du post (action.event_ts >= post.event_ts).
- Engagement principal : likes + reposts (reponses et citations conservees a titre informatif).
- Label viral : is_h1_eligible (observation >= 60 min) et engagement_60m >= ceil(P99).
- Minimisation RGPD : aucune colonne text brute.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bluebuzz.gold.tables import GOLD_DB, create_gold_table, gold_location


def _parse_ts(iso: str) -> datetime:
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _ts_lit(dt: datetime) -> F.Column:
    return F.timestamp_micros(F.lit(int(round(dt.timestamp() * 1_000_000))))


def _aggregate_action_windows(
    posts: DataFrame,
    actions: DataFrame,
    join_col: str,
    prefix: str,
) -> DataFrame:
    """Agrege un type d'action par post sur [0, 5m], [0, 10m], [0, 30m] et [0, 60m]."""
    p = posts.select(F.col("uri").alias("p_uri"), F.col("event_ts").alias("p_ts"))
    a = actions.select(F.col(join_col).alias("target_uri"), F.col("event_ts").alias("a_ts"))

    joined = a.join(p, a.target_uri == p.p_uri, "inner").where(
        (F.col("a_ts") >= F.col("p_ts"))
        & (F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 60 MINUTES"))
    )

    return joined.groupBy(F.col("p_uri").alias("uri")).agg(
        F.sum(F.when(F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 5 MINUTES"), 1).otherwise(0))
        .cast("bigint")
        .alias(f"{prefix}_5m"),
        F.sum(F.when(F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 10 MINUTES"), 1).otherwise(0))
        .cast("bigint")
        .alias(f"{prefix}_10m"),
        F.sum(F.when(F.col("a_ts") <= F.col("p_ts") + F.expr("INTERVAL 30 MINUTES"), 1).otherwise(0))
        .cast("bigint")
        .alias(f"{prefix}_30m"),
        F.count("*").cast("bigint").alias(f"{prefix}_60m"),
    )


def build_post_engagement(
    spark: SparkSession,
    silver_db: str = "silver",
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    viral_threshold: int | None = None,
) -> tuple[DataFrame, dict]:
    """Construit le DataFrame gold.post_engagement et retourne ses statistiques agregees."""
    posts_all = spark.table(f"{silver_db}.posts").where("operation = 'create'")
    likes_all = spark.table(f"{silver_db}.likes").where("subject_collection = 'app.bsky.feed.post'")
    reposts_all = spark.table(f"{silver_db}.reposts").where("subject_collection = 'app.bsky.feed.post'")

    if window_start is None or window_end is None:
        p_bounds = posts_all.agg(F.min("event_ts").alias("mn"), F.max("event_ts").alias("mx")).first()
        l_max = likes_all.agg(F.max("event_ts").alias("mx")).first()["mx"]
        r_max = reposts_all.agg(F.max("event_ts").alias("mx")).first()["mx"]
        candidates_max = [ts for ts in (p_bounds["mx"], l_max, r_max) if ts is not None]
        if window_start is None:
            if p_bounds["mn"] is None:
                raise ValueError("silver.posts est vide : impossible de calculer gold.post_engagement")
            window_start = p_bounds["mn"].replace(tzinfo=timezone.utc)
        if window_end is None:
            if not candidates_max:
                raise ValueError("Aucune date d'evenement disponible dans Silver")
            window_end = max(candidates_max).replace(tzinfo=timezone.utc)

    start_lit = _ts_lit(window_start)
    end_lit = _ts_lit(window_end)
    h1_cutoff = window_end - timedelta(hours=1)
    h1_cutoff_lit = _ts_lit(h1_cutoff)

    posts = posts_all.where(
        (F.col("event_ts") >= start_lit)
        & (F.col("event_ts") < end_lit)
        & (F.col("event_date") >= F.lit(window_start.date()))
        & (F.col("event_date") <= F.lit(window_end.date()))
    )
    likes = likes_all.where(
        (F.col("event_ts") >= start_lit)
        & (F.col("event_ts") < end_lit)
        & (F.col("event_date") >= F.lit(window_start.date()))
        & (F.col("event_date") <= F.lit(window_end.date()))
    )
    reposts = reposts_all.where(
        (F.col("event_ts") >= start_lit)
        & (F.col("event_ts") < end_lit)
        & (F.col("event_date") >= F.lit(window_start.date()))
        & (F.col("event_date") <= F.lit(window_end.date()))
    )
    replies = posts.where(F.col("reply_parent_uri").isNotNull() & (F.length("reply_parent_uri") > 0))
    quotes = posts.where(F.col("quote_uri").isNotNull() & (F.length("quote_uri") > 0))

    likes_agg = _aggregate_action_windows(posts, likes, "subject_uri", "likes")
    reposts_agg = _aggregate_action_windows(posts, reposts, "subject_uri", "reposts")
    replies_agg = _aggregate_action_windows(posts, replies, "reply_parent_uri", "replies")
    quotes_agg = _aggregate_action_windows(posts, quotes, "quote_uri", "quotes")

    base = posts.select(
        "uri",
        "did",
        "rkey",
        "event_ts",
        "event_date",
        F.when(
            F.col("langs").isNull() | (F.size("langs") == 0) | (F.trim(F.col("langs")[0]) == ""),
            F.lit("unknown"),
        )
        .otherwise(F.lower(F.trim(F.col("langs")[0])))
        .alias("primary_lang"),
        F.coalesce(F.col("is_reply"), F.lit(False)).alias("is_reply"),
        F.coalesce(F.col("quote_uri").isNotNull() & (F.length("quote_uri") > 0), F.lit(False)).alias("is_quote"),
        F.coalesce(
            F.coalesce(F.col("has_media"), F.lit(False))
            | (F.col("embed_type") == F.lit("app.bsky.embed.gallery")),
            F.lit(False),
        ).alias("has_media"),
        F.coalesce(F.col("has_link"), F.lit(False)).alias("has_link"),
        F.coalesce(F.col("text_length"), F.lit(0)).cast("int").alias("text_length"),
    )

    joined = (
        base.join(likes_agg, on="uri", how="left")
        .join(reposts_agg, on="uri", how="left")
        .join(replies_agg, on="uri", how="left")
        .join(quotes_agg, on="uri", how="left")
    )

    zero_cols = [
        f"{p}_{w}m"
        for p in ("likes", "reposts", "replies", "quotes")
        for w in (5, 10, 30, 60)
    ]
    for col_name in zero_cols:
        joined = joined.withColumn(col_name, F.coalesce(F.col(col_name), F.lit(0)).cast("bigint"))

    for w in (5, 10, 30, 60):
        joined = joined.withColumn(
            f"engagement_{w}m",
            (F.col(f"likes_{w}m") + F.col(f"reposts_{w}m")).cast("bigint"),
        )

    joined = joined.withColumn("is_h1_eligible", F.col("event_ts") < h1_cutoff_lit)

    # Calcul exact du 99e percentile sur la population eligible (sauf seuil force)
    eligible = joined.where(F.col("is_h1_eligible"))
    if viral_threshold is None:
        p99_row = eligible.agg(
            F.expr("percentile(engagement_60m, 0.99)").alias("p99"),
            F.count("*").alias("n"),
        ).first()
        if not p99_row["n"] or p99_row["p99"] is None:
            computed_threshold = 1
        else:
            computed_threshold = int(math.ceil(float(p99_row["p99"])))
    else:
        computed_threshold = int(viral_threshold)

    result = (
        joined.withColumn("viral_threshold_h1", F.lit(computed_threshold).cast("bigint"))
        .withColumn(
            "is_viral_h1",
            F.when(
                F.col("is_h1_eligible"),
                F.when(F.col("engagement_60m") >= F.lit(computed_threshold), F.lit(1)).otherwise(F.lit(0)),
            )
            .otherwise(F.lit(None))
            .cast("int"),
        )
        .withColumn("window_start", start_lit)
        .withColumn("window_end", end_lit)
        .withColumn("gold_ts", F.current_timestamp())
        .select(
            "uri",
            "did",
            "rkey",
            "event_ts",
            "event_date",
            "primary_lang",
            "is_reply",
            "is_quote",
            "has_media",
            "has_link",
            "text_length",
            "likes_5m",
            "reposts_5m",
            "replies_5m",
            "quotes_5m",
            "engagement_5m",
            "likes_10m",
            "reposts_10m",
            "replies_10m",
            "quotes_10m",
            "engagement_10m",
            "likes_30m",
            "reposts_30m",
            "replies_30m",
            "quotes_30m",
            "engagement_30m",
            "likes_60m",
            "reposts_60m",
            "replies_60m",
            "quotes_60m",
            "engagement_60m",
            "is_h1_eligible",
            "viral_threshold_h1",
            "is_viral_h1",
            "window_start",
            "window_end",
            "gold_ts",
        )
    )

    stats = {
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "h1_cutoff": h1_cutoff.isoformat(),
        "viral_threshold_h1": computed_threshold,
    }
    return result, stats


def write_post_engagement(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
    root: str | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    viral_threshold: int | None = None,
) -> dict:
    """Calcule, ecrit et enregistre gold.post_engagement puis retourne le bilan verifie."""
    full_name = create_gold_table(spark, "post_engagement", db=gold_db, root=root)
    location = gold_location("post_engagement", root=root)

    df, meta = build_post_engagement(
        spark,
        silver_db=silver_db,
        window_start=window_start,
        window_end=window_end,
        viral_threshold=viral_threshold,
    )
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "false")
        .partitionBy("event_date")
        .save(location)
    )

    written = spark.table(full_name)
    agg = written.agg(
        F.count("*").alias("total_posts"),
        F.countDistinct("uri").alias("unique_uris"),
        F.sum(F.col("is_h1_eligible").cast("bigint")).alias("eligible_h1_posts"),
        F.sum(F.when(F.col("is_viral_h1") == 1, 1).otherwise(0)).alias("viral_posts"),
        F.sum(F.when(F.col("is_h1_eligible") & (F.col("engagement_60m") == 0), 1).otherwise(0)).alias(
            "zero_engagement_eligible"
        ),
        F.sum(F.when(F.col("engagement_5m") > F.col("engagement_10m"), 1).otherwise(0)).alias(
            "non_monotonic_5_10"
        ),
        F.sum(F.when(F.col("engagement_10m") > F.col("engagement_30m"), 1).otherwise(0)).alias(
            "non_monotonic_10_30"
        ),
        F.sum(F.when(F.col("engagement_30m") > F.col("engagement_60m"), 1).otherwise(0)).alias(
            "non_monotonic_30_60"
        ),
        F.max("engagement_60m").alias("max_engagement_60m"),
        F.expr("percentile(CASE WHEN is_h1_eligible THEN engagement_60m END, 0.5)").alias("p50_eligible"),
        F.expr("percentile(CASE WHEN is_h1_eligible THEN engagement_60m END, 0.9)").alias("p90_eligible"),
        F.expr("percentile(CASE WHEN is_h1_eligible THEN engagement_60m END, 0.99)").alias("p99_eligible"),
    ).first().asDict()

    eligible_n = int(agg["eligible_h1_posts"] or 0)
    viral_n = int(agg["viral_posts"] or 0)
    zero_n = int(agg["zero_engagement_eligible"] or 0)

    report = {
        "table": full_name,
        "location": location,
        **meta,
        "total_posts": int(agg["total_posts"] or 0),
        "unique_uris": int(agg["unique_uris"] or 0),
        "eligible_h1_posts": eligible_n,
        "viral_posts": viral_n,
        "viral_rate_pct": round((100.0 * viral_n / eligible_n), 4) if eligible_n else 0.0,
        "zero_engagement_eligible": zero_n,
        "zero_engagement_rate_pct": round((100.0 * zero_n / eligible_n), 2) if eligible_n else 0.0,
        "non_monotonic_violations": int(
            (agg["non_monotonic_5_10"] or 0)
            + (agg["non_monotonic_10_30"] or 0)
            + (agg["non_monotonic_30_60"] or 0)
        ),
        "max_engagement_60m": int(agg["max_engagement_60m"] or 0),
        "p50_eligible": float(agg["p50_eligible"]) if agg["p50_eligible"] is not None else None,
        "p90_eligible": float(agg["p90_eligible"]) if agg["p90_eligible"] is not None else None,
        "p99_eligible": float(agg["p99_eligible"]) if agg["p99_eligible"] is not None else None,
    }
    return report


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--silver-db", default="silver", help="Base Silver source (defaut: silver)")
    ap.add_argument("--gold-db", default=GOLD_DB, help="Base Gold cible (defaut: gold)")
    ap.add_argument("--window-start", help="Debut de fenetre UTC ISO-8601 (ex. 2026-12-02T04:00:00Z)")
    ap.add_argument("--window-end", help="Fin de fenetre UTC ISO-8601 (ex. 2026-12-02T16:00:00Z)")
    ap.add_argument("--threshold", type=int, help="Seuil viral force (defaut: ceil(P99) sur eligibles)")
    ap.add_argument("--output", help="Fichier JSON pour enregistrer les mesures agregees")
    args = ap.parse_args(argv)

    spark = get_spark("gold-engagement")
    try:
        report = write_post_engagement(
            spark,
            silver_db=args.silver_db,
            gold_db=args.gold_db,
            window_start=_parse_ts(args.window_start) if args.window_start else None,
            window_end=_parse_ts(args.window_end) if args.window_end else None,
            viral_threshold=args.threshold,
        )
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("GOLD-ENGAGEMENT " + payload)
    finally:
        spark.stop()
