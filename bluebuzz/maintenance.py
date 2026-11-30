"""Maintenance technique des tables du volet 1 : OPTIMIZE (+ Z-ORDER).

    bin/job optimize [--version v1] [--tables bronze.events,silver.likes] [--no-zorder]

- Compacte les petits fichiers produits par les micro-batchs (30-60 s).
- Z-ORDER sur les colonnes de jointure/filtre utiles au volet 2 :
    silver.posts   -> uri              (jointure like/repost -> post)
    silver.likes   -> subject_uri      (agrégation de l'engagement par post)
    silver.reposts -> subject_uri
  bronze.events et les autres tables : compactage seul (lecture séquentielle).
- Compatible avec les jobs de streaming en cours (OPTIMIZE n'entre pas en conflit
  avec des ajouts). Ne fait PAS de VACUUM : rétention/VACUUM = volet 3.
"""
from __future__ import annotations

import argparse
import json
import time

from bluebuzz.config import ENTITIES
from bluebuzz.logic import load_logic
from bluebuzz.spark import get_spark

ZORDER = {"posts": "uri", "likes": "subject_uri", "reposts": "subject_uri"}


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job optimize")
    ap.add_argument("--version", default=None)
    ap.add_argument("--tables", default=None, help="liste séparée par des virgules (défaut : toutes)")
    ap.add_argument("--no-zorder", action="store_true")
    args = ap.parse_args(argv)
    logic = load_logic(args.version)
    spark = get_spark("optimize")
    plan = [("bronze.events", None)] if logic.version == "v1" else []
    plan += [(logic.table("silver", e), ZORDER.get(e)) for e in ENTITIES]
    plan += [(logic.table("quarantine", e), None) for e in ENTITIES]
    if args.tables:
        wanted = set(args.tables.split(","))
        plan = [p for p in plan if p[0] in wanted]
    for table, z in plan:
        t0 = time.time()
        sql = f"OPTIMIZE {table}" + (f" ZORDER BY ({z})" if z and not args.no_zorder else "")
        m = spark.sql(sql).collect()[0]["metrics"]
        print("OPTIMIZE " + json.dumps({"table": table, "zorder": z if not args.no_zorder else None,
                                        "files_added": m["numFilesAdded"], "files_removed": m["numFilesRemoved"],
                                        "duration_s": round(time.time() - t0, 1)}))
    spark.stop()
