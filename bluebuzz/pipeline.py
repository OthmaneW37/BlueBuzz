"""Bronze + Silver dans UNE application Spark (mode recommandé sur un portable).

    bin/job pipeline [--version v1] [--bronze-trigger "30 seconds"] [--silver-trigger "60 seconds"]
    (en continu : bin/stream start pipeline)

Deux requêtes Structured Streaming indépendantes (mêmes checkpoints que
``bin/job bronze`` et ``bin/job silver`` : on peut passer d'un mode à l'autre)
partagent un seul driver et un seul exécuteur, soit environ 2 Go de RAM
économisés par rapport à deux applications. Ordonnanceur FAIR : un micro-batch
Silver long ne bloque pas l'ingestion Bronze. Si l'une des requêtes échoue,
l'application s'arrête en erreur (le superviseur ``bin/stream`` la relance).
"""
from __future__ import annotations

import argparse
import logging

from bluebuzz import bronze, tables
from bluebuzz.config import checkpoint
from bluebuzz.logic import load_logic
from bluebuzz.silver.job import bronze_stream, build_query
from bluebuzz.spark import get_spark


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job pipeline")
    ap.add_argument("--version", default=None)
    ap.add_argument("--bronze-trigger", default="30 seconds")
    ap.add_argument("--silver-trigger", default="60 seconds")
    ap.add_argument("--max-offsets", type=int, default=200_000)
    ap.add_argument("--max-bytes", default="64m")
    ap.add_argument("--no-gx", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    logic = load_logic(args.version)
    spark = get_spark(f"pipeline-{logic.version}")
    sc = spark.sparkContext

    sc.setLocalProperty("spark.scheduler.pool", "bronze")
    qb = bronze.start_query(spark, trigger=args.bronze_trigger, max_offsets=args.max_offsets)

    sc.setLocalProperty("spark.scheduler.pool", "silver")
    tables.create_all(spark, logic)
    qs = build_query(spark, bronze_stream(spark, args.max_bytes), logic, checkpoint(f"silver_{logic.version}"),
                     args.silver_trigger, available_now=False, run_gx=not args.no_gx,
                     query_name=f"silver_{logic.version}")
    logging.getLogger("bluebuzz.pipeline").warning("requêtes démarrées : %s (%s), %s (%s)",
                                                   qb.name, qb.id, qs.name, qs.id)
    spark.streams.awaitAnyTermination()
    for q in (qb, qs):
        if q.exception():
            raise q.exception()
