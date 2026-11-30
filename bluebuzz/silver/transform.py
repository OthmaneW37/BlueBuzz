"""Transformations Bronze -> Silver (fonctions pures sur DataFrame, testables en local).

Chaque ``build_<entité>`` prend des lignes Bronze (colonnes ``value``, ``topic``,
``partition``, ``offset``, ``ingest_ts``, ``source``) et renvoie :
  - les colonnes Silver typées, DID encore EN CLAIR (suffixe ``_raw``) ;
  - les colonnes techniques nécessaires aux contrôles qualité.
La pseudonymisation (``pseudonymize``) est appliquée APRÈS les contrôles, juste
avant l'écriture : les contrôles de format portent sur les vraies valeurs.

Ce sont des champs de NETTOYAGE (longueur, présence de lien/média, réponse,
hashtags…), pas des features ML : agrégats, vélocité, labels = volet 2.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from bluebuzz.silver import schemas as S

FEATURE_TAG = "app.bsky.richtext.facet#tag"
FEATURE_LINK = "app.bsky.richtext.facet#link"
FEATURE_MENTION = "app.bsky.richtext.facet#mention"
EMBED_EXTERNAL = "app.bsky.embed.external"
EMBED_RECORD = "app.bsky.embed.record"
EMBED_RECORD_WITH_MEDIA = "app.bsky.embed.recordWithMedia"
MEDIA_TYPES = ["app.bsky.embed.images", "app.bsky.embed.video"]

URI_RE = r"^at://([^/]+)/([^/]+)/([^/]+)$"


# --------------------------------------------------------------------------- #
# Colonnes communes
# --------------------------------------------------------------------------- #
def _common(df: DataFrame, record_schema) -> DataFrame:
    """Parse l'enveloppe Jetstream avec un schéma explicite."""
    parsed = df.withColumn("j", F.from_json("value", S.envelope(record_schema)))
    return parsed.select(
        F.col("j.did").alias("did_raw"),
        F.col("j.commit.rkey").alias("rkey"),
        F.col("j.commit.collection").alias("collection"),
        F.col("j.commit.operation").alias("operation"),
        F.col("j.commit.rev").alias("rev"),
        F.col("j.commit.cid").alias("cid"),
        F.col("j.time_us").alias("time_us"),
        F.timestamp_micros(F.col("j.time_us")).alias("event_ts"),
        F.col("j.commit.record").alias("record"),
        # from_json (mode PERMISSIVE) renvoie une structure à champs NULL sur un JSON
        # invalide : on teste la validité du document lui-même.
        F.get_json_object(F.col("value"), "$").isNotNull().alias("_json_ok"),
        F.col("ingest_ts"),
        F.col("source"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )


def parse_created_at(col: Column) -> Column:
    """createdAt ISO 8601 (Z, décalage, fractions de seconde variables) -> TIMESTAMP UTC.

    Cast Spark standard ; NULL si non analysable (contrôlé par la qualité).
    """
    return col.cast("timestamp")


def _created_at(df: DataFrame) -> DataFrame:
    return (df.withColumn("created_at_str", F.col("record.createdAt"))
              .withColumn("created_at", parse_created_at(F.col("record.createdAt")))
              .withColumn("created_at_skew_s",
                          F.col("created_at").cast("double") - F.col("event_ts").cast("double")))


def _uri(collection: str) -> Column:
    return F.concat(F.lit("at://"), F.col("did_raw"), F.lit(f"/{collection}/"), F.col("rkey"))


# --------------------------------------------------------------------------- #
# Entités
# --------------------------------------------------------------------------- #
def build_posts(bronze: DataFrame) -> DataFrame:
    df = _created_at(_common(bronze, S.POST_RECORD))
    features = F.flatten(F.coalesce(
        F.transform(F.col("record.facets"), lambda f: f["features"]),
        F.array().cast("array<array<struct<`$type`:string,tag:string,uri:string,did:string>>>")))
    embed_type = F.col("record.embed.$type")
    media_type = F.col("record.embed.media.$type")
    tags = F.filter(features, lambda x: (x["$type"] == FEATURE_TAG) & x["tag"].isNotNull())
    return (df
            .withColumn("uri_raw", _uri("app.bsky.feed.post"))
            .withColumn("text", F.col("record.text"))
            .withColumn("text_length", F.coalesce(F.length("record.text"), F.lit(0)))
            .withColumn("langs", F.coalesce(F.col("record.langs"), F.array().cast("array<string>")))
            .withColumn("hashtags", F.array_distinct(F.transform(tags, lambda x: F.lower(x["tag"]))))
            .withColumn("mentions_count",
                        F.size(F.filter(features, lambda x: x["$type"] == FEATURE_MENTION)))
            .withColumn("links_count",
                        F.size(F.filter(features, lambda x: x["$type"] == FEATURE_LINK)))
            .withColumn("embed_type", embed_type)
            .withColumn("has_link", (F.col("links_count") > 0) |
                        ((embed_type == EMBED_EXTERNAL) & F.col("record.embed.external.uri").isNotNull()))
            .withColumn("has_media", F.coalesce(embed_type.isin(MEDIA_TYPES) |
                        ((embed_type == EMBED_RECORD_WITH_MEDIA) & media_type.isin(MEDIA_TYPES)),
                        F.lit(False)))
            .withColumn("reply_parent_uri_raw", F.col("record.reply.parent.uri"))
            .withColumn("reply_root_uri_raw", F.col("record.reply.root.uri"))
            .withColumn("is_reply", F.col("reply_parent_uri_raw").isNotNull())
            .withColumn("quote_uri_raw", F.when(embed_type == EMBED_RECORD, F.col("record.embed.record.uri"))
                        .when(embed_type == EMBED_RECORD_WITH_MEDIA, F.col("record.embed.record.record.uri")))
            .withColumn("has_link", F.coalesce("has_link", F.lit(False))))


def _build_subject(bronze: DataFrame, collection: str) -> DataFrame:
    df = _created_at(_common(bronze, S.SUBJECT_RECORD))
    subj = F.col("record.subject.uri")
    return (df.withColumn("uri_raw", _uri(collection))
              .withColumn("subject_uri_raw", subj)
              .withColumn("subject_cid", F.col("record.subject.cid"))
              .withColumn("subject_did_raw", F.nullif(F.regexp_extract(subj, URI_RE, 1), F.lit("")))
              .withColumn("subject_collection", F.nullif(F.regexp_extract(subj, URI_RE, 2), F.lit("")))
              .withColumn("subject_rkey", F.nullif(F.regexp_extract(subj, URI_RE, 3), F.lit(""))))


def build_likes(bronze: DataFrame) -> DataFrame:
    return _build_subject(bronze, "app.bsky.feed.like")


def build_reposts(bronze: DataFrame) -> DataFrame:
    return _build_subject(bronze, "app.bsky.feed.repost")


def build_follows(bronze: DataFrame) -> DataFrame:
    df = _created_at(_common(bronze, S.FOLLOW_RECORD))
    return (df.withColumn("uri_raw", _uri("app.bsky.graph.follow"))
              .withColumn("subject_did_raw", F.col("record.subject")))


def build_deletes(bronze: DataFrame) -> DataFrame:
    from bluebuzz.config import COLLECTION_TO_ENTITY
    df = _common(bronze, S.DELETE_RECORD)
    mapping = F.create_map(*[x for kv in COLLECTION_TO_ENTITY.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    return (df.withColumn("target_entity", mapping[F.col("collection")])
              .withColumn("uri_raw", F.concat(F.lit("at://"), F.col("did_raw"), F.lit("/"),
                                              F.col("collection"), F.lit("/"), F.col("rkey"))))


BUILDERS = {"posts": build_posts, "likes": build_likes, "reposts": build_reposts,
            "follows": build_follows, "deletes": build_deletes}


# --------------------------------------------------------------------------- #
# Colonnes finales (ordre = contrat Silver, docs/volet1/contrat_silver.md)
# --------------------------------------------------------------------------- #
_TAIL = ["ingest_ts", "source", "kafka_topic", "kafka_partition", "kafka_offset",
         "logic_version", "silver_ts", "event_date"]
OUTPUT_COLUMNS = {
    "posts": ["did", "rkey", "uri", "cid", "rev", "operation", "event_ts", "time_us", "created_at",
              "text", "text_length", "langs", "hashtags", "mentions_count", "links_count",
              "has_link", "has_media", "embed_type", "is_reply", "reply_parent_uri",
              "reply_root_uri", "quote_uri"] + _TAIL,
    "likes": ["did", "rkey", "uri", "cid", "rev", "event_ts", "time_us", "created_at",
              "subject_uri", "subject_cid", "subject_did", "subject_collection", "subject_rkey"] + _TAIL,
    "follows": ["did", "rkey", "uri", "cid", "rev", "event_ts", "time_us", "created_at",
                "subject_did"] + _TAIL,
    "deletes": ["did", "rkey", "uri", "collection", "target_entity", "rev", "event_ts",
                "time_us"] + _TAIL,
}
OUTPUT_COLUMNS["reposts"] = OUTPUT_COLUMNS["likes"]

# URIs dont l'autorité est pseudonymisée par l'UDF (posts seulement : peu de lignes)
URI_UDF_COLUMNS = {"reply_parent_uri_raw": "reply_parent_uri", "reply_root_uri_raw": "reply_root_uri",
                   "quote_uri_raw": "quote_uri"}

# Clé métier de chaque table Silver (unicité : dédoublonnage watermark + lot)
KEYS = {"posts": ["did", "rkey"], "likes": ["did", "rkey"], "reposts": ["did", "rkey"],
        "follows": ["did", "rkey"], "deletes": ["did", "collection", "rkey"]}


def _rebuild_uri(pseudo_did_col: str, raw_uri_col: str) -> Column:
    """at://<did>/<reste> -> at://<pseudo>/<reste>, sans second appel HMAC (même DID)."""
    rest = F.regexp_extract(F.col(raw_uri_col), r"^at://[^/]+(/.*)?$", 1)
    return F.when(F.col(raw_uri_col).rlike(r"^at://[^/]+(/.*)?$"),
                  F.concat(F.lit("at://"), F.col(pseudo_did_col), rest))


def pseudonymize(df: DataFrame) -> DataFrame:
    """HMAC des DID (UDF Python, clé lue dans l'environnement de l'exécuteur).

    Un seul calcul HMAC par DID : ``uri`` et ``subject_uri`` sont reconstruites en
    SQL à partir du DID pseudonymisé (même résultat que ``pseudo_uri``, testé).
    """
    from bluebuzz.pseudo import spark_udfs
    did_udf, uri_udf = spark_udfs()
    df = df.withColumn("did", did_udf(F.col("did_raw")))
    if "uri_raw" in df.columns:
        df = df.withColumn("uri", _rebuild_uri("did", "uri_raw"))
    if "subject_uri_raw" in df.columns:          # like / repost : DID de l'objet visé
        df = (df.withColumn("subject_did", did_udf(F.col("subject_did_raw")))
                .withColumn("subject_uri", _rebuild_uri("subject_did", "subject_uri_raw")))
    elif "subject_did_raw" in df.columns:        # follow
        df = df.withColumn("subject_did", did_udf(F.col("subject_did_raw")))
    for raw, out in URI_UDF_COLUMNS.items():
        if raw in df.columns:
            df = df.withColumn(out, uri_udf(F.col(raw)))
    return df


def finalize(df: DataFrame, entity: str, logic_version: str) -> DataFrame:
    """Pseudonymise puis projette sur le contrat Silver (aucun DID en clair ne sort)."""
    df = (pseudonymize(df)
          .withColumn("logic_version", F.lit(logic_version))
          .withColumn("silver_ts", F.current_timestamp())
          .withColumn("event_date", F.to_date("event_ts")))
    return df.select(*OUTPUT_COLUMNS[entity])
