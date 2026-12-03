"""Backfill Silver : retraite les événements Bronze absents de Silver ET de la quarantaine.

    bin/job backfill --bronze-from 2026-12-03T08:00:00Z --bronze-until 2026-12-03T10:00:00Z [--dry-run]

Cas d'usage : incident du 03/12/2026 (docs/volet1/exploitation.md). Le watermark du
dédoublonnage portait alors sur l'heure d'événement et a écarté 14,9 M lignes pendant un
rattrapage. Les messages sont restés dans Bronze (et Kafka) : on les retraite.

La fenêtre porte sur ``bronze_ts`` (instant d'écriture dans Bronze), [from, until[. Elle
doit être **déjà traitée par le flux Silver** ; sinon le flux et le backfill traiteraient
les mêmes lignes.

Étapes :
  1. lignes Bronze de la fenêtre, avec la même clé de dédoublonnage que le flux ;
  2. « présentes » : coordonnées Kafka (topic, partition, offset) déjà dans silver.* ou
     quarantine.* ;
  3. une clé dont au moins une ligne est présente est ignorée en entier (ses autres lignes
     sont des doublons Jetstream) ; pour les autres clés, on garde une ligne ;
  4. traitement par tranches de ``bronze_ts`` avec le MÊME ``SilverBatchProcessor`` que le
     flux (parsing, règles, GX, quarantaine, quality.*). Le txnAppId est propre à ce
     lancement, et les numéros de lot (quality.*) commencent à 1 000 000 pour les distinguer
     de ceux du flux.

Relancer est sans risque : l'étape 2 exclut ce qu'un lancement précédent a déjà écrit.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import functions as F

from bluebuzz.config import ENTITIES
from bluebuzz.logic import load_logic
from bluebuzz.silver.job import DEDUP_KEY, SilverBatchProcessor, with_dedup_keys
from bluebuzz.spark import get_spark

BATCH_BASE = 1_000_000
COORDS = ["topic", "partition", "offset"]
log = logging.getLogger("bluebuzz.backfill")


def _micros(iso: str) -> int:
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1_000_000)


def _between(lo_us: int, hi_us: int):
    # littéraux (pas de fonction sur la colonne) : le saut de fichiers Delta reste possible
    return ((F.col("bronze_ts") >= F.timestamp_micros(F.lit(lo_us)))
            & (F.col("bronze_ts") < F.timestamp_micros(F.lit(hi_us))))


def _present(spark, logic, bounds):
    """Coordonnées Kafka déjà dans Silver ou en quarantaine, limitées aux bornes d'offset."""
    present = None
    for e in ENTITIES:
        for layer in ("silver", "quarantine"):
            t = spark.table(logic.table(layer, e)).select(
                F.col("kafka_topic").alias("topic"), F.col("kafka_partition").alias("partition"),
                F.col("kafka_offset").alias("offset"))
            present = t if present is None else present.unionByName(t)
    return (present.join(F.broadcast(bounds), ["topic", "partition"])
            .where(F.col("offset").between(F.col("lo"), F.col("hi")))
            .select(*COORDS).distinct().withColumn("_present", F.lit(True)))


def run_backfill(spark, logic, bronze, start: str, until: str, slice_s: int = 60,
                 run_gx: bool = True, dry_run: bool = False) -> dict:
    t0 = time.time()
    start_us, until_us = _micros(start), _micros(until)
    slice_us = slice_s * 1_000_000
    window = bronze.where(_between(start_us, until_us))
    bounds_rows = (window.groupBy("topic", "partition")
                   .agg(F.min("offset").alias("lo"), F.max("offset").alias("hi")).collect())
    report = {"logic_version": logic.version, "bronze_from": start, "bronze_until": until,
              "window_rows": 0, "present_rows": 0, "to_process": 0, "to_process_by_topic": {}}
    if not bounds_rows:
        return report
    bounds = spark.createDataFrame(bounds_rows, "topic STRING, partition INT, lo BIGINT, hi BIGINT")

    k = (with_dedup_keys(window).select(*COORDS, "bronze_ts", *DEDUP_KEY)
         .join(_present(spark, logic, bounds), COORDS, "left"))
    done_keys = k.where(F.col("_present")).select(*DEDUP_KEY).distinct()
    todo = (k.where(F.col("_present").isNull()).join(done_keys, DEDUP_KEY, "left_anti")
            .dropDuplicates(DEDUP_KEY)
            .withColumn("_slice", F.floor((F.unix_micros("bronze_ts") - F.lit(start_us)) / F.lit(slice_us))
                        .cast("long"))
            .select(*COORDS, "_slice")
            .persist(StorageLevel.MEMORY_AND_DISK))
    try:
        counts = k.agg(F.count(F.lit(1)).alias("n"),
                       F.sum(F.when(F.col("_present"), 1).otherwise(0)).alias("p")).first()
        by_topic = {r["topic"]: r["count"] for r in todo.groupBy("topic").count().collect()}
        report.update(window_rows=int(counts["n"]), present_rows=int(counts["p"] or 0),
                      to_process=sum(by_topic.values()), to_process_by_topic=by_topic)
        log.warning("BACKFILL plan %s", json.dumps(report))
        if dry_run or not by_topic:
            return report

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        proc = SilverBatchProcessor(spark, logic, run_gx=run_gx, txn_app=f"{logic.version}-backfill-{stamp}")
        slices = [r["_slice"] for r in todo.select("_slice").distinct().orderBy("_slice").collect()]
        for i, s in enumerate(slices):
            lo = start_us + s * slice_us
            part = (window.where(_between(lo, lo + slice_us))
                    .join(todo.where(F.col("_slice") == s).select(*COORDS), COORDS, "left_semi"))
            proc(with_dedup_keys(part), BATCH_BASE + i)
        report.update(slices=len(slices), txn_app=proc.txn_app,
                      batch_ids=[BATCH_BASE, BATCH_BASE + len(slices) - 1])
    finally:
        todo.unpersist()
    report["duration_s"] = round(time.time() - t0, 1)
    return report


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job backfill")
    ap.add_argument("--version", default=None, help="logique Silver (défaut v1)")
    ap.add_argument("--bronze-from", required=True, help="début ISO 8601 (bronze_ts, inclus)")
    ap.add_argument("--bronze-until", required=True, help="fin ISO 8601 (bronze_ts, exclue)")
    ap.add_argument("--slice-seconds", type=int, default=60,
                    help="tranche de bronze_ts traitée comme un micro-lot (60 s ≈ 2 lots Bronze)")
    ap.add_argument("--no-gx", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="affiche le plan sans rien écrire")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    from bluebuzz.bronze import TABLE as BRONZE
    logic = load_logic(args.version)
    spark = get_spark(f"backfill-{logic.version}")
    report = run_backfill(spark, logic, spark.table(BRONZE), args.bronze_from, args.bronze_until,
                          slice_s=args.slice_seconds, run_gx=not args.no_gx, dry_run=args.dry_run)
    print("BACKFILL " + json.dumps(report))
    spark.stop()
