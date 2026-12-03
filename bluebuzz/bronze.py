"""Bronze : Kafka (bsky.* hors DLQ) -> Delta, en ajout seul, brut intact.

    bin/job bronze [--trigger "30 seconds"] [--max-offsets 200000] [--available-now]

Table ``bronze.events`` (/lakehouse/bronze/events), partitionnée par ``ingest_date`` :
    key STRING             clé Kafka (DID en clair, donnée brute)
    value STRING           JSON Jetstream reçu, octet pour octet (+ _ingest_ts, _source)
    topic, partition, offset          coordonnées Kafka (unicité garantie)
    kafka_timestamp TIMESTAMP         horodatage Kafka (CreateTime du producteur)
    ingest_ts TIMESTAMP    _ingest_ts posé par le producteur (réception Jetstream)
    source STRING          _source (instance Jetstream)
    bronze_ts TIMESTAMP    instant d'écriture dans Bronze (micro-batch)
    ingest_date DATE       partition (date UTC de ingest_ts)

Garantie « exactement une fois » par (topic, partition, offset) : voir docs/volet1.
"""
from __future__ import annotations

import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from bluebuzz.config import KAFKA_BOOTSTRAP, TOPIC_PATTERN, checkpoint, path
from bluebuzz.spark import ensure_database, get_spark

TABLE = "bronze.events"
LOCATION = path("bronze", "events")

SCHEMA = StructType([
    StructField("key", StringType()),
    StructField("value", StringType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("ingest_ts", TimestampType()),
    StructField("source", StringType()),
    StructField("bronze_ts", TimestampType()),
    StructField("ingest_date", DateType()),
])


def create_table(spark) -> None:
    from delta.tables import DeltaTable
    ensure_database(spark, "bronze")
    (DeltaTable.createIfNotExists(spark).tableName(TABLE).location(LOCATION)
     .addColumns(SCHEMA).partitionedBy("ingest_date")
     .property("delta.appendOnly", "true")            # Bronze : ajout seul, imposé par Delta
     .comment("Événements Jetstream bruts tels que reçus de Kafka (volet 1)")
     .execute())


def to_bronze(kafka_df):
    """Transformation Kafka -> colonnes Bronze (sans toucher à ``value``)."""
    value = F.col("value").cast("string")
    ingest_ts = F.timestamp_seconds(F.get_json_object(value, "$._ingest_ts").cast("double"))
    return kafka_df.select(
        F.col("key").cast("string").alias("key"),
        value.alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.coalesce(ingest_ts, F.col("timestamp")).alias("ingest_ts"),
        F.get_json_object(value, "$._source").alias("source"),
        F.current_timestamp().alias("bronze_ts"),
    ).withColumn("ingest_date", F.to_date("ingest_ts"))


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job bronze")
    ap.add_argument("--trigger", default="30 seconds", help="intervalle des micro-batchs (30-60 s)")
    ap.add_argument("--max-offsets", type=int, default=200_000, help="maxOffsetsPerTrigger")
    ap.add_argument("--starting-offsets", default="earliest",
                    help="1er lancement seulement (ensuite : checkpoint)")
    ap.add_argument("--available-now", action="store_true",
                    help="traite tout l'existant puis s'arrête (tests, rattrapage)")
    ap.add_argument("--fail-on-data-loss", default="true",
                    help="true : échoue si des offsets ont expiré avant lecture (perte visible)")
    args = ap.parse_args(argv)

    spark = get_spark("bronze")
    start_query(spark, args.trigger, args.max_offsets, args.starting_offsets,
                args.available_now, args.fail_on_data_loss).awaitTermination()


def start_query(spark, trigger: str = "30 seconds", max_offsets: int = 200_000,
                starting_offsets: str = "earliest", available_now: bool = False,
                fail_on_data_loss: str = "true"):
    """Démarre la requête Bronze (utilisée par ``bin/job bronze`` et ``bin/job pipeline``)."""
    create_table(spark)
    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribePattern", TOPIC_PATTERN)
           .option("startingOffsets", starting_offsets)
           .option("maxOffsetsPerTrigger", max_offsets)
           .option("failOnDataLoss", fail_on_data_loss)
           .load())
    writer = (to_bronze(src).writeStream.format("delta").outputMode("append")
              .option("checkpointLocation", checkpoint("bronze"))
              .queryName("bronze"))
    writer = writer.trigger(availableNow=True) if available_now \
        else writer.trigger(processingTime=trigger)
    return writer.toTable(TABLE)


def check(argv) -> None:
    """Vérifie Bronze contre Kafka : aucune perte (pas de trou d'offset), aucun doublon.

        bin/job bronze-check

    Pour chaque (topic, partition) : lignes, offsets distincts, min, max dans Bronze,
    comparés aux offsets de début/fin du topic Kafka (lecture des métadonnées via la
    source Kafka de Spark, mode batch). Sans transactions Kafka, les offsets d'une
    partition sont contigus : count == distinct == max - min + 1 <=> ni trou ni doublon.
    """
    import json

    spark = get_spark("bronze-check")
    b = (spark.table(TABLE).groupBy("topic", "partition")
         .agg(F.count("*").alias("rows"), F.countDistinct("offset").alias("distinct_offsets"),
              F.min("offset").alias("min_offset"), F.max("offset").alias("max_offset")))
    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribePattern", TOPIC_PATTERN).option("startingOffsets", "earliest")
         .option("endingOffsets", "latest").load()
         .groupBy("topic", "partition")
         .agg(F.min("offset").alias("kafka_first"), F.max("offset").alias("kafka_last"),
              F.count("*").alias("kafka_rows")))
    rows = b.join(k, ["topic", "partition"], "full").orderBy("topic", "partition").collect()
    ok_all = True
    for r in rows:
        d = r.asDict()
        d["no_duplicate"] = d["rows"] == d["distinct_offsets"]
        d["no_gap"] = d["rows"] is not None and d["rows"] == d["max_offset"] - d["min_offset"] + 1
        # Bronze doit couvrir Kafka depuis son premier offset encore conservé ; après la
        # purge de rétention, Bronze garde des offsets plus anciens que Kafka (normal)
        d["starts_at_kafka_first"] = (d["min_offset"] is not None and d["kafka_first"] is not None
                                      and d["min_offset"] <= d["kafka_first"])
        d["lag_offsets"] = (d["kafka_last"] - d["max_offset"]) if d["max_offset"] is not None else None
        ok_all &= d["no_duplicate"] and d["no_gap"] and d["starts_at_kafka_first"]
        print("BRONZE-CHECK " + json.dumps(d))
    tot_b = sum(r["rows"] or 0 for r in rows)
    tot_k = sum(r["kafka_rows"] or 0 for r in rows)
    print("BRONZE-CHECK " + json.dumps({"bronze_rows": tot_b, "kafka_rows_now": tot_k,
                                        "all_ok": ok_all}))
    spark.stop()
