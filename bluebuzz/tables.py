"""Définition (DDL) des tables Silver, quarantaine et qualité ; création dans le metastore.

Le schéma de chaque table est le CONTRAT Silver (docs/volet1/contrat_silver.md).
Les tables sont des tables Delta EXTERNES (LOCATION sous /lakehouse) enregistrées
dans le metastore : ``spark.table("silver.posts")`` fonctionne depuis toute session.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from bluebuzz.config import ENTITIES
from bluebuzz.logic import Logic

_TAIL = """, ingest_ts TIMESTAMP COMMENT 'réception Jetstream par le producteur (_ingest_ts)'
, source STRING COMMENT 'instance Jetstream'
, kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT
, logic_version STRING COMMENT 'version de la logique Silver (v1, v2…)'
, silver_ts TIMESTAMP COMMENT 'écriture dans Silver'
, event_date DATE COMMENT 'partition : date UTC de event_ts'"""

_SUBJECT = """did STRING COMMENT 'HMAC-SHA256 du DID de l auteur du like/repost'
, rkey STRING, uri STRING COMMENT 'at://<did pseudonymisé>/<collection>/<rkey>'
, cid STRING, rev STRING
, event_ts TIMESTAMP COMMENT 'time_us Jetstream (horodatage de l événement)'
, time_us BIGINT
, created_at TIMESTAMP COMMENT 'record.createdAt (horloge client)'
, subject_uri STRING COMMENT 'URI de l objet visé, DID pseudonymisé : jointure avec silver.posts.uri'
, subject_cid STRING
, subject_did STRING COMMENT 'DID pseudonymisé de l auteur de l objet visé'
, subject_collection STRING COMMENT 'app.bsky.feed.post (ou feed.generator…)'
, subject_rkey STRING""" + _TAIL

SILVER_DDL = {
    "posts": """did STRING COMMENT 'HMAC-SHA256 du DID auteur'
, rkey STRING, uri STRING COMMENT 'at://<did pseudonymisé>/app.bsky.feed.post/<rkey>'
, cid STRING, rev STRING COMMENT 'révision du dépôt (TID, triable)'
, operation STRING COMMENT 'create | update'
, event_ts TIMESTAMP, time_us BIGINT, created_at TIMESTAMP
, text STRING COMMENT 'texte du post (peut contenir des @handles : donnée personnelle)'
, text_length INT COMMENT 'nombre de caractères (points de code)'
, langs ARRAY<STRING>, hashtags ARRAY<STRING> COMMENT 'facettes #tag, minuscules, distinctes'
, mentions_count INT, links_count INT
, has_link BOOLEAN COMMENT 'facette #link ou embed external'
, has_media BOOLEAN COMMENT 'embed images/vidéo (y compris recordWithMedia)'
, embed_type STRING, is_reply BOOLEAN
, reply_parent_uri STRING, reply_root_uri STRING
, quote_uri STRING COMMENT 'post cité (embed record), DID pseudonymisé'""" + _TAIL,
    "likes": _SUBJECT,
    "reposts": _SUBJECT,
    "follows": """did STRING COMMENT 'HMAC-SHA256 du DID qui suit'
, rkey STRING, uri STRING, cid STRING, rev STRING
, event_ts TIMESTAMP, time_us BIGINT, created_at TIMESTAMP
, subject_did STRING COMMENT 'HMAC-SHA256 du DID suivi'""" + _TAIL,
    "deletes": """did STRING COMMENT 'HMAC-SHA256 du DID'
, rkey STRING, uri STRING COMMENT 'URI de l enregistrement supprimé (DID pseudonymisé)'
, collection STRING, target_entity STRING COMMENT 'posts | likes | reposts | follows'
, rev STRING, event_ts TIMESTAMP, time_us BIGINT""" + _TAIL,
}

QUARANTINE_DDL = """entity STRING, rejection_reasons ARRAY<STRING>
, did STRING COMMENT 'pseudonymisé (NULL si absent)'
, rkey STRING, collection STRING, operation STRING, rev STRING
, event_ts TIMESTAMP, created_at_str STRING COMMENT 'createdAt brut (diagnostic)'
, kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT
COMMENT 'coordonnées pour retrouver le message brut dans bronze.events'
, ingest_ts TIMESTAMP, logic_version STRING, quarantine_ts TIMESTAMP, event_date DATE"""

BATCHES_SCHEMA_DDL = ("batch_id BIGINT, entity STRING, input_rows BIGINT, in_batch_duplicates BIGINT, "
                      "valid_rows BIGINT, quarantined_rows BIGINT, filtered_rows BIGINT, gx_success BOOLEAN")
REJECTIONS_SCHEMA_DDL = "batch_id BIGINT, entity STRING, rule STRING, rejected_rows BIGINT, checked_rows BIGINT"
GX_SCHEMA_DDL = ("batch_id BIGINT, entity STRING, rule STRING, expectation STRING, success BOOLEAN, "
                 "element_count BIGINT, unexpected_count BIGINT, spark_rejected BIGINT, consistent BOOLEAN, "
                 "exception STRING")

QUALITY_DDL = {
    "batches": BATCHES_SCHEMA_DDL + ", logic_version STRING, ts TIMESTAMP, duration_s DOUBLE",
    "rejections": REJECTIONS_SCHEMA_DDL + ", logic_version STRING, ts TIMESTAMP",
    "gx_results": GX_SCHEMA_DDL + ", logic_version STRING, ts TIMESTAMP",
}


def _create(spark, table: str, ddl: str, location: str, partition: str | None, comment: str) -> None:
    db = table.split(".")[0]
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    part = f"PARTITIONED BY ({partition})" if partition else ""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} ({ddl}) USING DELTA {part}
                  LOCATION '{location}' COMMENT '{comment}'""")


def create_all(spark, logic: Logic) -> None:
    for e in ENTITIES:
        _create(spark, logic.table("silver", e), SILVER_DDL[e], logic.location("silver", e), "event_date",
                f"Silver {e} : nettoyé, typé, dédoublonné, pseudonymisé (logique {logic.version})")
        _create(spark, logic.table("quarantine", e), QUARANTINE_DDL, logic.location("quarantine", e),
                "event_date", f"Lignes {e} rejetées par les contrôles qualité (logique {logic.version})")
    for name, ddl in QUALITY_DDL.items():
        _create(spark, logic.table("quality", name), ddl, logic.location("quality", name), None,
                f"Métriques qualité du job Silver ({name}, logique {logic.version})")


def to_quarantine(df: DataFrame, entity: str, logic_version: str) -> DataFrame:
    from bluebuzz.pseudo import spark_udfs
    did_udf, _ = spark_udfs()
    operation = F.col("operation") if "operation" in df.columns else F.lit(None).cast("string")
    created = F.col("created_at_str") if "created_at_str" in df.columns else F.lit(None).cast("string")
    return df.select(
        F.lit(entity).alias("entity"), "rejection_reasons",
        did_udf(F.col("did_raw")).alias("did"), "rkey", "collection", operation.alias("operation"),
        "rev", "event_ts", created.alias("created_at_str"),
        "kafka_topic", "kafka_partition", "kafka_offset", "ingest_ts",
        F.lit(logic_version).alias("logic_version"), F.current_timestamp().alias("quarantine_ts"),
        F.to_date(F.coalesce("event_ts", "ingest_ts")).alias("event_date"))
