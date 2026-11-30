"""Schémas explicites des messages Jetstream (sous-ensemble utile au Silver).

Déduits de l'échantillonnage réel (docs/volet1/schemas_observes.md). Les champs
absents d'un message valent NULL ; les champs non listés sont ignorés au parsing
mais restent disponibles dans Bronze (``value`` intact).
"""
from pyspark.sql.types import (ArrayType, LongType, StringType, StructField,
                               StructType)

S = StringType()

_strong_ref = StructType([StructField("uri", S), StructField("cid", S)])

_feature = StructType([
    StructField("$type", S),
    StructField("tag", S),      # app.bsky.richtext.facet#tag
    StructField("uri", S),      # app.bsky.richtext.facet#link
    StructField("did", S),      # app.bsky.richtext.facet#mention
])
_facet = StructType([StructField("features", ArrayType(_feature))])

_embed_record = StructType([      # app.bsky.embed.record : {record: strongRef}
    StructField("uri", S), StructField("cid", S),
    StructField("record", _strong_ref),   # recordWithMedia : record.record.uri
])
_embed = StructType([
    StructField("$type", S),
    StructField("record", _embed_record),
    StructField("media", StructType([StructField("$type", S)])),
    StructField("external", StructType([StructField("uri", S)])),
])

POST_RECORD = StructType([
    StructField("$type", S),
    StructField("text", S),
    StructField("createdAt", S),
    StructField("langs", ArrayType(S)),
    StructField("facets", ArrayType(_facet)),
    StructField("embed", _embed),
    StructField("reply", StructType([StructField("root", _strong_ref),
                                     StructField("parent", _strong_ref)])),
])

SUBJECT_RECORD = StructType([      # like, repost
    StructField("$type", S),
    StructField("createdAt", S),
    StructField("subject", _strong_ref),
])

FOLLOW_RECORD = StructType([
    StructField("$type", S),
    StructField("createdAt", S),
    StructField("subject", S),        # DID du compte suivi
])


def envelope(record_schema) -> StructType:
    return StructType([
        StructField("did", S),
        StructField("time_us", LongType()),
        StructField("kind", S),
        StructField("commit", StructType([
            StructField("rev", S),
            StructField("operation", S),
            StructField("collection", S),
            StructField("rkey", S),
            StructField("cid", S),
            StructField("record", record_schema),
        ])),
    ])


DELETE_RECORD = StructType([])   # une suppression n'a pas de record
