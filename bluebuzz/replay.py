"""Démonstration Kappa : rejeu du journal Kafka avec une nouvelle logique Silver.

    bin/job replay --version v2 --from earliest
    bin/job replay --version v2 --from 2026-11-30T18:00:00Z [--until-now | --continuous]

- Relit Kafka (tous les bsky.* sauf DLQ) depuis ``--from`` :
    earliest           -> startingOffsets=earliest
    <horodatage ISO>   -> startingTimestamp (offset du 1er message dont le timestamp
                          Kafka est >= à cet instant, pour chaque partition)
- Applique la logique ``--version`` (conf/silver_logic/<v>.yaml) avec un NOUVEAU
  checkpoint et écrit dans ses propres tables (silver_v2.*, quarantine_v2.*,
  quality_v2.*). Les tables v1 ne sont pas touchées.
- Par défaut (« --until-now ») : trigger availableNow -> traite tout ce qui est
  disponible au lancement puis s'arrête et affiche la durée mesurée.

Limites (docs/volet1/kappa.md) : fenêtre = rétention Kafka (168 h) ; durée et
espace disque proportionnels au volume rejoué.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone

from bluebuzz import tables
from bluebuzz.bronze import to_bronze
from bluebuzz.config import KAFKA_BOOTSTRAP, TOPIC_PATTERN, checkpoint
from bluebuzz.logic import load_logic
from bluebuzz.silver.job import build_query
from bluebuzz.spark import get_spark


def parse_from(value: str) -> int | None:
    """'earliest' -> None ; ISO 8601 -> epoch millisecondes."""
    if value == "earliest":
        return None
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _bounded_replay(spark, logic, start_ms, end_ms, args) -> None:
    """Rejeu d'une fenêtre [from, until[ : lecture Kafka (batch, startingTimestamp /
    endingTimestamp), découpée en tranches traitées par le MÊME processeur de lot que
    le job Silver (même parsing, mêmes règles, GX, quarantaine, métriques). Les tranches
    jouent le rôle des micro-lots ; le dédoublonnage porte sur toute la fenêtre."""
    from pyspark.sql import functions as F

    from bluebuzz.silver.job import DEDUP_KEY, SilverBatchProcessor, with_dedup_keys
    if start_ms is None:
        raise SystemExit("--until exige un --from horodaté")
    t0 = time.time()
    raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribePattern", TOPIC_PATTERN)
           .option("startingTimestamp", str(start_ms)).option("endingTimestamp", str(end_ms))
           .option("failOnDataLoss", "false").load())
    df = with_dedup_keys(to_bronze(raw)).dropDuplicates(DEDUP_KEY).persist()
    n_read = df.count()
    proc = SilverBatchProcessor(spark, logic, run_gx=not args.no_gx)
    step = args.slice_minutes * 60_000
    for i, lo in enumerate(range(start_ms, end_ms, step)):
        hi = min(lo + step, end_ms)
        part = df.where((F.col("kafka_timestamp") >= F.timestamp_millis(F.lit(lo)))
                        & (F.col("kafka_timestamp") < F.timestamp_millis(F.lit(hi))))
        proc(part, i)
    df.unpersist()
    elapsed = time.time() - t0
    counts = {e: spark.table(logic.table("silver", e)).count() for e in ["posts", "likes", "reposts",
                                                                         "follows", "deletes"]}
    print("REPLAY " + json.dumps({"version": logic.version, "mode": "fenêtre bornée",
                                  "from": args.start, "until": args.until, "unique_events_read": n_read,
                                  "duration_s": round(elapsed, 1), "events_per_s": round(n_read / elapsed, 1),
                                  "silver_rows": counts}))
    spark.stop()


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job replay")
    ap.add_argument("--version", required=True, help="logique à appliquer (ex. v2)")
    ap.add_argument("--from", dest="start", default="earliest", help="earliest | horodatage ISO 8601")
    ap.add_argument("--continuous", action="store_true", help="continue en flux après le rattrapage")
    ap.add_argument("--max-offsets", type=int, default=500_000)
    ap.add_argument("--no-gx", action="store_true")
    ap.add_argument("--trigger", default="30 seconds")
    ap.add_argument("--until", default=None,
                    help="borne de fin ISO 8601 (horodatage Kafka) : rejeu d'une fenêtre bornée")
    ap.add_argument("--slice-minutes", type=int, default=10,
                    help="avec --until : taille des tranches traitées comme des micro-lots")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    logic = load_logic(args.version)
    if logic.target_db == "silver":
        raise SystemExit("le rejeu doit écrire dans une version distincte de v1 (ex. --version v2)")
    spark = get_spark(f"replay-{logic.version}")
    tables.create_all(spark, logic)

    ts_ms = parse_from(args.start)
    if args.until:
        _bounded_replay(spark, logic, ts_ms, parse_from(args.until), args)
        return
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribePattern", TOPIC_PATTERN)
              .option("maxOffsetsPerTrigger", args.max_offsets)
              .option("failOnDataLoss", "false"))
    reader = reader.option("startingOffsets", "earliest") if ts_ms is None \
        else reader.option("startingTimestamp", str(ts_ms))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    cp = checkpoint(f"replay_{logic.version}_{stamp}")

    t0 = time.time()
    q = build_query(spark, to_bronze(reader.load()), logic, cp, args.trigger,
                    available_now=not args.continuous, run_gx=not args.no_gx,
                    query_name=f"replay_{logic.version}")
    q.awaitTermination()
    elapsed = time.time() - t0
    counts = {e: spark.table(logic.table("silver", e)).count() for e in ["posts", "likes", "reposts",
                                                                         "follows", "deletes"]}
    rows_in = (spark.table(logic.table("quality", "batches"))
               .groupBy().sum("input_rows").collect()[0][0])
    print("REPLAY " + json.dumps({"version": logic.version, "from": args.start, "checkpoint": cp,
                                  "duration_s": round(elapsed, 1), "input_rows": rows_in,
                                  "events_per_s": round((rows_in or 0) / elapsed, 1),
                                  "silver_rows": counts}))
    spark.stop()
