"""Silver : Bronze (flux Delta) -> silver.{posts,likes,reposts,follows,deletes}.

    bin/job silver [--version v1] [--trigger "60 seconds"] [--available-now]

Étapes de chaque micro-batch (``foreachBatch``) :
  1. (avant le batch, en flux) dédoublonnage ``dropDuplicatesWithinWatermark`` sur
     (did, collection, rkey, operation, rev), watermark = ``dedup_watermark`` sur
     ``bronze_ts`` (doublons de reconnexion Jetstream, curseur inclusif) ;
  2. par entité : parsing à schéma explicite, typage, champs de nettoyage ;
  3. dédoublonnage résiduel dans le lot ;
  4. contrôles qualité : expressions Spark (routage par ligne + raisons) ET
     Great Expectations (validation du lot, comparée aux comptes Spark) ;
  5. lignes valides -> pseudonymisation -> silver.<entité> (ajout idempotent) ;
     lignes invalides -> quarantine.<entité> avec ``rejection_reasons`` ;
     lignes filtrées par la logique (ex. langue en v2) -> seulement comptées ;
  6. métriques -> quality.batches, quality.rejections, quality.gx_results.

Idempotence : chaque écriture Delta du foreachBatch porte ``txnAppId``/``txnVersion``
(= id du batch) : si un batch est rejoué après un crash, Delta ignore les écritures
déjà validées (« idempotent writes », doc Delta Lake).
"""
from __future__ import annotations

import argparse
import json
import logging
import time

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from bluebuzz import tables
from bluebuzz.config import ENTITIES, checkpoint
from bluebuzz.logic import Logic, load_logic
from bluebuzz.quality.gx_runner import ephemeral_validators
from bluebuzz.quality.rules import rules_for, with_checks
from bluebuzz.silver.transform import BUILDERS, finalize
from bluebuzz.spark import get_spark

log = logging.getLogger("bluebuzz.silver")

# Clé de dédoublonnage des événements (doublons = même commit reçu deux fois) :
# (did, collection, rkey, operation, rev) concaténés en UNE colonne compacte.
DEDUP_KEY = ["_dk"]

# État du dédoublonnage dans RocksDB (hors heap JVM, sur disque, mémoire bornée).
# À fixer AVANT le 1er lancement d'un checkpoint (non modifiable ensuite).
STATE_STORE_CONF = {
    "spark.sql.streaming.stateStore.providerClass":
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
    "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "256",
    "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
}
# Clé dans le lot, par entité (colonnes après parsing)
BATCH_KEY = {"posts": ["did_raw", "rkey", "rev"], "likes": ["did_raw", "rkey"],
             "reposts": ["did_raw", "rkey"], "follows": ["did_raw", "rkey"],
             "deletes": ["did_raw", "collection", "rkey"]}


def with_dedup_keys(df: DataFrame) -> DataFrame:
    v = F.col("value")
    return (df.withColumn("_dk_did", F.get_json_object(v, "$.did"))
              .withColumn("_dk_collection", F.get_json_object(v, "$.commit.collection"))
              .withColumn("_dk_rkey", F.get_json_object(v, "$.commit.rkey"))
              .withColumn("_dk_operation", F.get_json_object(v, "$.commit.operation"))
              .withColumn("_dk_rev", F.get_json_object(v, "$.commit.rev"))
              # colonne de watermark : bronze_ts (instant d'écriture dans Bronze), PAS time_us.
              # Silver lit Bronze dans l'ordre des écritures, donc bronze_ts ne recule jamais et
              # aucune ligne valide n'est jugée « tardive ». Avec time_us, un rattrapage où les
              # partitions Kafka avancent à des vitesses inégales faisait écarter des lignes
              # par le watermark (incident du 03/12/2026 : 14,9 M lignes, docs/volet1/exploitation.md).
              # Repli sur ingest_ts : jamais NULL, pour qu'un message atteigne la quarantaine.
              .withColumn("_wm_ts", F.coalesce(F.col("bronze_ts"), F.col("ingest_ts")))
              # clé de secours unique pour les messages sans clé (coordonnées Kafka)
              .withColumn("_dk_rkey", F.coalesce("_dk_rkey", F.concat_ws(
                  ":", F.lit("nokey"), "topic", F.col("partition").cast("string"), F.col("offset").cast("string"))))
              .withColumn("_dk", F.concat_ws("|", F.coalesce("_dk_did", F.lit("")), F.coalesce("_dk_collection", F.lit("")),
                                             "_dk_rkey", F.coalesce("_dk_operation", F.lit("")),
                                             F.coalesce("_dk_rev", F.lit(""))))
              .drop("_dk_did", "_dk_collection", "_dk_rkey", "_dk_operation", "_dk_rev"))


def dedup_in_batch(df: DataFrame, entity: str) -> DataFrame:
    """Garde une ligne par clé (la plus récente) ; les lignes sans clé sont toutes gardées."""
    key = BATCH_KEY[entity]
    has_key = F.lit(True)
    for k in key:
        has_key = has_key & F.col(k).isNotNull()
    part = F.when(has_key, F.concat_ws("\u0001", *key)).otherwise(
        F.concat_ws(":", "kafka_topic", F.col("kafka_partition").cast("string"), F.col("kafka_offset").cast("string")))
    w = Window.partitionBy(part).orderBy(F.col("kafka_offset").desc(), F.col("kafka_partition").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


class SilverBatchProcessor:
    def __init__(self, spark, logic: Logic, entities=ENTITIES, run_gx: bool = True,
                 txn_app: str | None = None):
        self.spark = spark
        self.logic = logic
        # préfixe du txnAppId Delta : le flux utilise la version de logique ; un traitement
        # ponctuel (backfill) doit en prendre un autre, sinon ses txnVersion (= n° de lot)
        # déjà validés par le flux feraient ignorer ses écritures
        self.txn_app = txn_app or logic.version
        self.entities = list(entities)
        self.cfg = logic.rules
        self.validators = ephemeral_validators(self.entities, self.cfg) if run_gx else {}
        allowed = logic.filters.get("post_langs")
        self.post_langs = [l.lower() for l in allowed] if allowed else None

    def _append(self, df: DataFrame, table: str, batch_id: int, app: str) -> None:
        (df.write.format("delta").mode("append")
           .option("txnAppId", f"{self.txn_app}:{app}")
           .option("txnVersion", batch_id)
           .saveAsTable(table))

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        batch_df = batch_df.persist()
        batch_rows, rej_rows, gx_rows = [], [], []
        self.timings = {}
        try:
            # un seul passage pour compter les lignes par topic
            per_topic = {r["topic"]: r["count"] for r in batch_df.groupBy("topic").count().collect()}
            for entity in self.entities:
                n_in = per_topic.get(f"bsky.{entity}", 0)
                if n_in:
                    self._process_entity(batch_df, batch_id, entity, n_in, batch_rows, rej_rows, gx_rows)
        finally:
            batch_df.unpersist()
        now = F.current_timestamp()
        lv = self.logic.version
        if batch_rows:
            self._append(self.spark.createDataFrame(batch_rows, tables.BATCHES_SCHEMA_DDL)
                         .withColumn("logic_version", F.lit(lv)).withColumn("ts", now)
                         .withColumn("duration_s", F.lit(round(time.time() - t0, 2))),
                         self.logic.table("quality", "batches"), batch_id, "quality.batches")
        if rej_rows:
            self._append(self.spark.createDataFrame(rej_rows, tables.REJECTIONS_SCHEMA_DDL)
                         .withColumn("logic_version", F.lit(lv)).withColumn("ts", now),
                         self.logic.table("quality", "rejections"), batch_id, "quality.rejections")
        if gx_rows:
            self._append(self.spark.createDataFrame(gx_rows, tables.GX_SCHEMA_DDL)
                         .withColumn("logic_version", F.lit(lv)).withColumn("ts", now),
                         self.logic.table("quality", "gx_results"), batch_id, "quality.gx_results")
        log.warning("batch %s traité en %.1f s : %s | durées (s) : %s", batch_id, time.time() - t0,
                    json.dumps({r[1]: {"in": r[2], "ok": r[4], "q": r[5]} for r in batch_rows}),
                    json.dumps(self.timings))

    def _process_entity(self, batch_df, batch_id, entity, n_in, batch_rows, rej_rows, gx_rows):
        t_ent = time.time()
        part = batch_df.where(F.col("topic") == f"bsky.{entity}")
        df = BUILDERS[entity](part)
        df = dedup_in_batch(df, entity)
        df = with_checks(df, entity, self.cfg).persist()
        try:
            # --- comptes (1 passage) puis comptes par règle (1 passage) ---
            agg = df.agg(F.count(F.lit(1)).alias("n"),
                         F.sum(F.when(F.size("rejection_reasons") == 0, 1).otherwise(0)).alias("ok")).first()
            n_after_dedup, n_ok = int(agg["n"]), int(agg["ok"] or 0)
            n_invalid = n_after_dedup - n_ok
            spark_counts = {r.name: 0 for r in rules_for(entity, self.cfg)}
            if n_invalid:
                for row in (df.select(F.explode("rejection_reasons").alias("rule"))
                              .groupBy("rule").count().collect()):
                    spark_counts[row["rule"]] = row["count"]
            for rule, cnt in spark_counts.items():
                rej_rows.append((batch_id, entity, rule, int(cnt), n_after_dedup))
            # --- Great Expectations sur le même lot ---
            gx_ok, t_gx = None, time.time()
            if entity in self.validators:
                results = self.validators[entity].run(df)
                gx_ok = all(r["success"] for r in results)
                for r in results:
                    sc = spark_counts.get(r["rule"], 0 if r["rule"] == "key_unique" else None)
                    uc = r["unexpected_count"]
                    consistent = None if sc is None or uc is None or r["rule"] == "key_unique" else int(sc) == int(uc)
                    gx_rows.append((batch_id, entity, r["rule"], r["expectation"], r["success"],
                                    r["element_count"], uc, sc, consistent, r["exception"]))
            t_gx = time.time() - t_gx
            # --- routage ---
            valid = df.where(F.size("rejection_reasons") == 0)
            n_filtered = 0
            if entity == "posts" and self.post_langs:
                keep = F.arrays_overlap(F.transform("langs", lambda l: F.lower(F.split(l, "-")[0])),
                                        F.array(*[F.lit(x) for x in self.post_langs]))
                n_filtered = valid.where(~keep).count()
                valid = valid.where(keep)
            n_valid = n_ok - n_filtered
            if n_valid:
                self._append(finalize(valid, entity, self.logic.version),
                             self.logic.table("silver", entity), batch_id, f"silver.{entity}")
            if n_invalid:
                self._append(tables.to_quarantine(df.where(F.size("rejection_reasons") > 0), entity,
                                                  self.logic.version),
                             self.logic.table("quarantine", entity), batch_id, f"quarantine.{entity}")
            batch_rows.append((batch_id, entity, int(n_in), int(n_in - n_after_dedup), int(n_valid),
                               int(n_invalid), int(n_filtered), gx_ok))
            self.timings[entity] = {"total": round(time.time() - t_ent, 1), "gx": round(t_gx, 1)}
        finally:
            df.unpersist()


# --------------------------------------------------------------------------- #
def bronze_stream(spark, max_bytes: str):
    return (spark.readStream.format("delta")
            .option("maxBytesPerTrigger", max_bytes)
            .table("bronze.events"))


def build_query(spark, source_df: DataFrame, logic: Logic, checkpoint_dir: str, trigger: str,
                available_now: bool, run_gx: bool = True, query_name: str = "silver"):
    for k, v in STATE_STORE_CONF.items():
        spark.conf.set(k, v)
    stream = (with_dedup_keys(source_df)
              .withWatermark("_wm_ts", logic.dedup_watermark)
              .dropDuplicatesWithinWatermark(DEDUP_KEY))
    proc = SilverBatchProcessor(spark, logic, run_gx=run_gx)
    w = (stream.writeStream.foreachBatch(proc)
         .option("checkpointLocation", checkpoint_dir).queryName(query_name))
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=trigger)
    return w.start()


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job silver")
    ap.add_argument("--version", default=None, help="logique Silver (conf/silver_logic/<v>.yaml), défaut v1")
    ap.add_argument("--trigger", default="60 seconds")
    ap.add_argument("--max-bytes", default="64m", help="maxBytesPerTrigger sur la source Bronze")
    ap.add_argument("--available-now", action="store_true", help="traite l'existant puis s'arrête")
    ap.add_argument("--no-gx", action="store_true", help="désactive GX (contrôles Spark seuls)")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    logic = load_logic(args.version)
    spark = get_spark(f"silver-{logic.version}")
    tables.create_all(spark, logic)
    q = build_query(spark, bronze_stream(spark, args.max_bytes), logic,
                    checkpoint(f"silver_{logic.version}"), args.trigger, args.available_now,
                    run_gx=not args.no_gx, query_name=f"silver_{logic.version}")
    q.awaitTermination()
