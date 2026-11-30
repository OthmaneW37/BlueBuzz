"""Chemins et paramètres communs du lakehouse (volet 1).

Arborescence (volume Docker ``bluebuzz_lakehouse`` monté sur /lakehouse) :
    /lakehouse/bronze/events            table Delta bronze.events
    /lakehouse/silver/<entité>          tables Delta silver.<entité>
    /lakehouse/silver_v2/<entité>       sorties du rejeu Kappa (silver_v2.*)
    /lakehouse/quarantine/<entité>      lignes rejetées par les contrôles qualité
    /lakehouse/quality/...              taux de rejet, résultats GX, Data Docs
    /lakehouse/checkpoints/<job>        checkpoints Structured Streaming
    /lakehouse/warehouse                warehouse du metastore (tables managées)
    /lakehouse/gold/...                 réservé au volet 2
"""
from __future__ import annotations

import os

LAKEHOUSE = os.environ.get("LAKEHOUSE_ROOT", "/lakehouse")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

SOURCE_TOPICS = ["bsky.posts", "bsky.likes", "bsky.reposts", "bsky.follows", "bsky.deletes"]
TOPIC_PATTERN = r"bsky\.(posts|likes|reposts|follows|deletes)"   # DLQ exclue
ENTITIES = ["posts", "likes", "reposts", "follows", "deletes"]

TOPIC_TO_ENTITY = {f"bsky.{e}": e for e in ENTITIES}
COLLECTION_TO_ENTITY = {
    "app.bsky.feed.post": "posts",
    "app.bsky.feed.like": "likes",
    "app.bsky.feed.repost": "reposts",
    "app.bsky.graph.follow": "follows",
}


def path(*parts: str) -> str:
    return "/".join([LAKEHOUSE.rstrip("/"), *parts])


def checkpoint(job: str) -> str:
    return path("checkpoints", job)
