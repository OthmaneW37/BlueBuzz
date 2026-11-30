"""Propagation des suppressions : silver.deletes -> retrait des enregistrements Silver.

    bin/job propagate-deletes [--version v1] [--lookback-days N]

Pour chaque entité (posts, likes, reposts, follows) :
    MERGE INTO silver.<entité> t USING (suppressions distinctes) d
      ON t.did = d.did AND t.rkey = d.rkey
    WHEN MATCHED THEN DELETE
Même chose sur quarantine.<entité> (minimisation des données).
Les DID étant pseudonymisés avec la même clé partout, la jointure est exacte.
Idempotent : relancer le job ne supprime rien de plus.

⚠ Tant que ``VACUUM`` n'est pas exécuté (volet 3 : politique de rétention), les
fichiers Parquet des versions précédentes restent sur disque et les lignes
supprimées restent LISIBLES en time travel (``VERSION AS OF`` / ``TIMESTAMP AS OF``).
"""
from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import functions as F

from bluebuzz.logic import load_logic
from bluebuzz.spark import get_spark

TARGETS = ["posts", "likes", "reposts", "follows"]
LOG_DDL = ("run_ts TIMESTAMP, logic_version STRING, layer STRING, entity STRING, "
           "deletes_considered BIGINT, rows_deleted BIGINT, table_version BIGINT, duration_s DOUBLE")


def _merge_delete(spark, table: str, dels) -> tuple[int, int]:
    from delta.tables import DeltaTable
    t = DeltaTable.forName(spark, table)
    before = t.history(1).select("version").collect()[0]["version"]
    (t.alias("t").merge(dels.alias("d"), "t.did = d.did AND t.rkey = d.rkey")
      .whenMatchedDelete().execute())
    last = t.history(1).select("version", "operation", "operationMetrics").collect()[0]
    if last["version"] == before:      # aucune ligne touchée : Delta ne crée pas de version
        return 0, int(before)
    return int((last["operationMetrics"] or {}).get("numTargetRowsDeleted", 0)), int(last["version"])


def propagate(spark, logic, lookback_days: int | None = None) -> list[dict]:
    deletes = spark.table(logic.table("silver", "deletes"))
    if lookback_days:
        deletes = deletes.where(F.col("event_date") >= F.date_sub(F.current_date(), lookback_days))
    out = []
    for entity in TARGETS:
        dels = (deletes.where(F.col("target_entity") == entity)
                .select("did", "rkey").dropDuplicates().cache())
        n = dels.count()
        for layer in ("silver", "quarantine"):
            t0 = time.time()
            deleted, version = _merge_delete(spark, logic.table(layer, entity), dels) if n else (0, -1)
            out.append({"logic_version": logic.version, "layer": layer, "entity": entity,
                        "deletes_considered": n, "rows_deleted": deleted, "table_version": version,
                        "duration_s": round(time.time() - t0, 2)})
        dels.unpersist()
    log_table = logic.table("quality", "delete_propagation")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {log_table} ({LOG_DDL}) USING DELTA "
              f"LOCATION '{logic.location('quality', 'delete_propagation')}'")
    (spark.createDataFrame(out).withColumn("run_ts", F.current_timestamp())
     .select("run_ts", "logic_version", "layer", "entity", "deletes_considered", "rows_deleted",
             "table_version", "duration_s")
     .write.format("delta").mode("append").saveAsTable(log_table))
    return out


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job propagate-deletes")
    ap.add_argument("--version", default=None)
    ap.add_argument("--lookback-days", type=int, default=None,
                    help="ne considérer que les suppressions des N derniers jours (défaut : toutes)")
    args = ap.parse_args(argv)
    logic = load_logic(args.version)
    spark = get_spark(f"propagate-deletes-{logic.version}")
    for r in propagate(spark, logic, args.lookback_days):
        print("DELETES " + json.dumps(r))
    spark.stop()
