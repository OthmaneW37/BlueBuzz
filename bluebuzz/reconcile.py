"""Réconciliation de bout en bout : Kafka ≈ Bronze ; Silver + quarantaine + doublons ≈ Bronze.

    bin/job reconcile [--version v1] [--json]

Silver tourne en continu et a un peu de retard sur Bronze : pour chaque
(topic, partition), on ne considère que les lignes Bronze dont l'offset est
<= au plus grand offset déjà vu par Silver (tables Silver + quarantaine).
Sur cette portion :
    bronze_considered  = lignes Bronze
    distinct_events    = événements distincts (did, collection, rkey, opération, rev)
    duplicates         = bronze_considered - distinct_events   (doublons Jetstream / reprise)
    expected_silver    = distinct_events
    observed           = silver + quarantaine + filtrés (logique) + supprimés (propagation)
La différence attendue est ~0 ; elle peut être légèrement non nulle aux bornes
(un doublon gardé au-delà de la borne d'offset).
"""
from __future__ import annotations

import argparse
import json

from pyspark.sql import functions as F

from bluebuzz.bronze import TABLE as BRONZE
from bluebuzz.config import ENTITIES, KAFKA_BOOTSTRAP, TOPIC_PATTERN
from bluebuzz.logic import load_logic
from bluebuzz.spark import get_spark


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job reconcile")
    ap.add_argument("--version", default=None)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    logic = load_logic(args.version)
    spark = get_spark("reconcile")

    kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("subscribePattern", TOPIC_PATTERN).option("startingOffsets", "earliest")
             .option("endingOffsets", "latest").load().groupBy("topic").count()
             .withColumnRenamed("count", "kafka_rows"))
    bronze = spark.table(BRONZE)
    v = F.col("value")
    key = F.concat_ws("|", F.get_json_object(v, "$.did"), F.get_json_object(v, "$.commit.collection"),
                      F.coalesce(F.get_json_object(v, "$.commit.rkey"),
                                 F.concat_ws(":", "topic", "partition", "offset")),
                      F.get_json_object(v, "$.commit.operation"), F.get_json_object(v, "$.commit.rev"))

    batches = spark.table(logic.table("quality", "batches")).groupBy("entity").agg(
        F.sum("filtered_rows").alias("filtered"), F.sum("in_batch_duplicates").alias("in_batch_dup"))
    filtered = {r["entity"]: int(r["filtered"] or 0) for r in batches.collect()}
    try:
        dp = (spark.table(logic.table("quality", "delete_propagation"))
              .groupBy("layer", "entity").agg(F.sum("rows_deleted").alias("n")).collect())
        deleted = {(r["layer"], r["entity"]): int(r["n"] or 0) for r in dp}
    except Exception:  # noqa: BLE001 - propagation jamais lancée
        deleted = {}

    report = {"logic_version": logic.version, "topics": {}}
    kafka_rows = {r["topic"]: r["kafka_rows"] for r in kafka.collect()}
    bronze_rows = {r["topic"]: r["count"] for r in bronze.groupBy("topic").count().collect()}
    for e in ENTITIES:
        topic = f"bsky.{e}"
        seen = None
        for layer in ("silver", "quarantine"):
            t = (spark.table(logic.table(layer, e)).groupBy("kafka_partition")
                 .agg(F.max("kafka_offset").alias("m")))
            seen = t if seen is None else seen.union(t)
        # bornes FIGÉES (collectées une fois) : sinon le DataFrame est réévalué à chaque
        # action et un lot Silver validé entre le comptage Bronze et le comptage Silver
        # décale les bornes (écart artificiel observé le 02/12 : +1 lot de likes)
        bounds_rows = seen.groupBy("kafka_partition").agg(F.max("m").alias("max_offset")).collect()
        bounds = spark.createDataFrame(bounds_rows, "kafka_partition INT, max_offset BIGINT")
        b = (bronze.where(F.col("topic") == topic).join(
                bounds, bronze["partition"] == bounds["kafka_partition"])
             .where(F.col("offset") <= F.col("max_offset")))
        agg = b.agg(F.count(F.lit(1)).alias("n"), F.countDistinct(key).alias("d")).first()
        considered, distinct = int(agg["n"]), int(agg["d"])
        cond = F.col("kafka_offset") <= F.col("max_offset")
        counts = {}
        for layer in ("silver", "quarantine"):
            tb = spark.table(logic.table(layer, e))
            counts[layer] = (tb.join(bounds, "kafka_partition").where(cond).count())
        observed = (counts["silver"] + counts["quarantine"] + filtered.get(e, 0)
                    + deleted.get(("silver", e), 0) + deleted.get(("quarantine", e), 0))
        report["topics"][topic] = {
            "kafka_rows": kafka_rows.get(topic), "bronze_rows": bronze_rows.get(topic),
            "bronze_considered_by_silver": considered, "distinct_events": distinct,
            "duplicates": considered - distinct, "silver": counts["silver"],
            "quarantine": counts["quarantine"], "filtered": filtered.get(e, 0),
            "deleted_by_propagation": deleted.get(("silver", e), 0) + deleted.get(("quarantine", e), 0),
            "observed": observed, "diff_observed_vs_distinct": observed - distinct,
            "diff_pct": round(100 * (observed - distinct) / distinct, 4) if distinct else None,
        }
    tot = lambda k: sum((x[k] or 0) for x in report["topics"].values())
    report["total"] = {k: tot(k) for k in ("kafka_rows", "bronze_rows", "bronze_considered_by_silver",
                                           "distinct_events", "duplicates", "silver", "quarantine",
                                           "filtered", "deleted_by_propagation", "observed")}
    report["total"]["diff_pct"] = round(100 * (report["total"]["observed"] - report["total"]["distinct_events"])
                                        / max(1, report["total"]["distinct_events"]), 4)
    if args.json:
        print("RECONCILE " + json.dumps(report))
    else:
        print(f"{'topic':14} {'kafka':>10} {'bronze':>10} {'considéré':>10} {'doublons':>9} "
              f"{'silver':>10} {'quarant.':>8} {'filtrés':>8} {'suppr.':>7} {'écart %':>8}")
        for t, x in list(report["topics"].items()) + [("TOTAL", report["total"])]:
            print(f"{t:14} {x['kafka_rows'] or 0:>10} {x['bronze_rows'] or 0:>10} "
                  f"{x['bronze_considered_by_silver']:>10} {x['duplicates']:>9} {x['silver']:>10} "
                  f"{x['quarantine']:>8} {x['filtered']:>8} {x['deleted_by_propagation']:>7} {x['diff_pct']:>8}")
        print("RECONCILE " + json.dumps(report["total"]))
    spark.stop()
