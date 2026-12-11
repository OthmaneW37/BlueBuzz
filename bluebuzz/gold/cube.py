"""Job batch Gold : table de faits gold.fact_activity et cube Spark SQL gold.cube_activity.

Expose des agregats multi-dimensionnels par heure, langue, type d'evenement et hashtag
via GROUP BY CUBE et GROUP BY ROLLUP, sans aucun texte brut (minimisation RGPD).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bluebuzz.gold.tables import GOLD_DB, create_gold_table, gold_location


def build_fact_activity(spark: SparkSession, silver_db: str = "silver") -> DataFrame:
    """Agrege l'activite horaire des 5 tables Silver sans double comptage ni texte brut."""
    posts = (
        spark.table(f"{silver_db}.posts")
        .where("operation = 'create'")
        .select(
            F.date_trunc("hour", F.col("event_ts")).alias("event_hour"),
            F.col("event_date"),
            F.lit("post").alias("event_type"),
            F.when(
                F.col("langs").isNull() | (F.size("langs") == 0) | (F.trim(F.col("langs")[0]) == ""),
                F.lit("unknown"),
            )
            .otherwise(F.lower(F.trim(F.col("langs")[0])))
            .alias("primary_lang"),
            F.when(
                F.col("hashtags").isNull() | (F.size("hashtags") == 0) | (F.trim(F.col("hashtags")[0]) == ""),
                F.lit("none"),
            )
            .otherwise(F.lower(F.trim(F.col("hashtags")[0])))
            .alias("hashtag"),
            F.coalesce(F.col("is_reply"), F.lit(False)).alias("is_reply"),
            F.coalesce(
                F.coalesce(F.col("has_media"), F.lit(False))
                | (F.col("embed_type") == F.lit("app.bsky.embed.gallery")),
                F.lit(False),
            ).alias("has_media"),
            F.col("did").alias("actor_did"),
        )
    )

    def _simple_event(table_name: str, ev_type: str) -> DataFrame:
        return spark.table(f"{silver_db}.{table_name}").select(
            F.date_trunc("hour", F.col("event_ts")).alias("event_hour"),
            F.col("event_date"),
            F.lit(ev_type).alias("event_type"),
            F.lit("n/a").alias("primary_lang"),
            F.lit("n/a").alias("hashtag"),
            F.lit(False).alias("is_reply"),
            F.lit(False).alias("has_media"),
            F.col("did").alias("actor_did"),
        )

    all_events = (
        posts.unionByName(_simple_event("likes", "like"))
        .unionByName(_simple_event("reposts", "repost"))
        .unionByName(_simple_event("follows", "follow"))
        .unionByName(_simple_event("deletes", "delete"))
    )

    return (
        all_events.groupBy(
            "event_hour",
            "event_date",
            "event_type",
            "primary_lang",
            "hashtag",
            "is_reply",
            "has_media",
        )
        .agg(
            F.count("*").cast("bigint").alias("event_count"),
            F.countDistinct("actor_did").cast("bigint").alias("distinct_actors"),
        )
        .withColumn("gold_ts", F.current_timestamp())
        .select(
            "event_hour",
            "event_date",
            "event_type",
            "primary_lang",
            "hashtag",
            "is_reply",
            "has_media",
            "event_count",
            "distinct_actors",
            "gold_ts",
        )
    )


def build_cube_activity(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
    min_hashtag_count: int = 2,
) -> DataFrame:
    """Calcule le cube Spark SQL (CUBE + ROLLUP) a partir de gold.fact_activity et des hashtags."""
    fact = spark.table(f"{gold_db}.fact_activity")
    fact.createOrReplaceTempView("_tmp_fact_activity")

    cube_core = spark.sql(
        """
        SELECT
            'cube_core' AS cube_type,
            event_hour,
            primary_lang,
            event_type,
            CAST(NULL AS STRING) AS hashtag,
            CAST(GROUPING_ID(event_hour, primary_lang, event_type) AS INT) AS grouping_id,
            CAST(SUM(event_count) AS BIGINT) AS event_count
        FROM _tmp_fact_activity
        GROUP BY CUBE (event_hour, primary_lang, event_type)
        """
    )

    rollup_time_type = spark.sql(
        """
        SELECT
            'rollup_time_type' AS cube_type,
            event_hour,
            primary_lang,
            event_type,
            CAST(NULL AS STRING) AS hashtag,
            CAST(GROUPING_ID(event_hour, event_type, primary_lang) AS INT) AS grouping_id,
            CAST(SUM(event_count) AS BIGINT) AS event_count
        FROM _tmp_fact_activity
        GROUP BY ROLLUP (event_hour, event_type, primary_lang)
        """
    )

    # Hashtags exploses (tous les hashtags distincts par post) pour reperer les hashtags montants
    exploded_tags = (
        spark.table(f"{silver_db}.posts")
        .where("operation = 'create' AND hashtags IS NOT NULL AND size(hashtags) > 0")
        .select(
            F.date_trunc("hour", F.col("event_ts")).alias("event_hour"),
            F.explode(F.array_distinct(F.col("hashtags"))).alias("raw_tag"),
        )
        .select(
            "event_hour",
            F.lower(F.trim(F.col("raw_tag"))).alias("hashtag"),
        )
        .where(F.length("hashtag") > 0)
    )
    exploded_tags.createOrReplaceTempView("_tmp_post_hashtags")

    rollup_hashtags = spark.sql(
        f"""
        SELECT
            'top_hashtag_hour' AS cube_type,
            event_hour,
            CAST(NULL AS STRING) AS primary_lang,
            'post' AS event_type,
            hashtag,
            CAST(GROUPING_ID(event_hour, hashtag) AS INT) AS grouping_id,
            CAST(COUNT(*) AS BIGINT) AS event_count
        FROM _tmp_post_hashtags
        GROUP BY ROLLUP (event_hour, hashtag)
        HAVING GROUPING_ID(event_hour, hashtag) > 0 OR COUNT(*) >= {int(min_hashtag_count)}
        """
    )

    return (
        cube_core.unionByName(rollup_time_type)
        .unionByName(rollup_hashtags)
        .withColumn("gold_ts", F.current_timestamp())
        .select(
            "cube_type",
            "event_hour",
            "primary_lang",
            "event_type",
            "hashtag",
            "grouping_id",
            "event_count",
            "gold_ts",
        )
    )


def write_activity_cube(
    spark: SparkSession,
    silver_db: str = "silver",
    gold_db: str = GOLD_DB,
    root: str | None = None,
    min_hashtag_count: int = 2,
) -> dict:
    """Ecrit gold.fact_activity et gold.cube_activity puis retourne les mesures verifiees."""
    fact_name = create_gold_table(spark, "fact_activity", db=gold_db, root=root)
    fact_loc = gold_location("fact_activity", root=root)
    cube_name = create_gold_table(spark, "cube_activity", db=gold_db, root=root)
    cube_loc = gold_location("cube_activity", root=root)

    fact_df = build_fact_activity(spark, silver_db=silver_db)
    (
        fact_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "false")
        .partitionBy("event_date")
        .save(fact_loc)
    )

    cube_df = build_cube_activity(
        spark,
        silver_db=silver_db,
        gold_db=gold_db,
        min_hashtag_count=min_hashtag_count,
    )
    (
        cube_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "false")
        .save(cube_loc)
    )

    fact_tbl = spark.table(fact_name)
    cube_tbl = spark.table(cube_name)

    by_type = {
        r["event_type"]: int(r["total"])
        for r in fact_tbl.groupBy("event_type").agg(F.sum("event_count").alias("total")).collect()
    }
    by_cube = {
        r["cube_type"]: int(r["cnt"])
        for r in cube_tbl.groupBy("cube_type").agg(F.count("*").alias("cnt")).collect()
    }
    grand_total_row = (
        cube_tbl.where("cube_type = 'cube_core' AND grouping_id = 7")
        .select("event_count")
        .first()
    )
    top_tags = [
        {"hashtag": r["hashtag"], "mentions": int(r["total"])}
        for r in (
            cube_tbl.where("cube_type = 'top_hashtag_hour' AND grouping_id = 0")
            .groupBy("hashtag")
            .agg(F.sum("event_count").alias("total"))
            .orderBy(F.desc("total"))
            .limit(10)
            .collect()
        )
    ]

    return {
        "fact_table": fact_name,
        "fact_location": fact_loc,
        "fact_rows": fact_tbl.count(),
        "fact_events_by_type": by_type,
        "fact_total_events": sum(by_type.values()),
        "cube_table": cube_name,
        "cube_location": cube_loc,
        "cube_rows": cube_tbl.count(),
        "cube_rows_by_type": by_cube,
        "cube_grand_total_events": int(grand_total_row["event_count"]) if grand_total_row else 0,
        "grand_total_matches_fact": (
            grand_total_row is not None and int(grand_total_row["event_count"]) == sum(by_type.values())
        ),
        "top_hashtags": top_tags,
    }


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--silver-db", default="silver")
    ap.add_argument("--gold-db", default=GOLD_DB)
    ap.add_argument("--min-hashtag-count", type=int, default=2)
    ap.add_argument("--output", help="Fichier JSON pour enregistrer les mesures du cube")
    args = ap.parse_args(argv)

    spark = get_spark("gold-cube")
    try:
        report = write_activity_cube(
            spark,
            silver_db=args.silver_db,
            gold_db=args.gold_db,
            min_hashtag_count=args.min_hashtag_count,
        )
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("GOLD-CUBE " + payload)
    finally:
        spark.stop()
