"""Définition (DDL) et chemins des tables Delta externes Gold (volet 2).

Toutes les tables Gold sont des tables Delta EXTERNES sous ``/lakehouse/gold/<nom>``
enregistrées dans le metastore Hive (base ``gold``), conformément au contrat d'export
``bin/job dataset-export --include 'gold.*'``.

Aucune table Gold ne contient de texte brut (``silver.posts.text``) ni de DID en clair
(minimisation RGPD).
"""
from __future__ import annotations

from bluebuzz import config

GOLD_DB = "gold"

GOLD_TABLES: dict[str, dict[str, str | None]] = {
    "post_engagement": {
        "partition": "event_date",
        "comment": "Engagement par post cree (T+5/10/30/60 min sur event_ts) et label viral H+1",
        "ddl": """uri STRING COMMENT 'at://<did pseudonymise>/app.bsky.feed.post/<rkey>'
, did STRING COMMENT 'HMAC-SHA256 du DID auteur'
, rkey STRING
, event_ts TIMESTAMP COMMENT 'horodatage UTC Jetstream de creation du post'
, event_date DATE COMMENT 'partition : date UTC de event_ts'
, primary_lang STRING COMMENT 'premiere langue BCP-47 ou unknown'
, is_reply BOOLEAN
, is_quote BOOLEAN
, has_media BOOLEAN COMMENT 'has_media OR embed_type = app.bsky.embed.gallery'
, has_link BOOLEAN
, text_length INT
, likes_5m BIGINT, reposts_5m BIGINT, replies_5m BIGINT, quotes_5m BIGINT, engagement_5m BIGINT
, likes_10m BIGINT, reposts_10m BIGINT, replies_10m BIGINT, quotes_10m BIGINT, engagement_10m BIGINT
, likes_30m BIGINT, reposts_30m BIGINT, replies_30m BIGINT, quotes_30m BIGINT, engagement_30m BIGINT
, likes_60m BIGINT, reposts_60m BIGINT, replies_60m BIGINT, quotes_60m BIGINT, engagement_60m BIGINT
, is_h1_eligible BOOLEAN COMMENT 'true si event_ts < window_end - 60 min'
, viral_threshold_h1 BIGINT COMMENT 'seuil P99 d engagement_60m applique pour le label'
, is_viral_h1 INT COMMENT '1 si eligible et engagement_60m >= seuil, 0 sinon, NULL si non eligible'
, window_start TIMESTAMP, window_end TIMESTAMP
, gold_ts TIMESTAMP COMMENT 'horodatage de calcul Gold'""",
    },
    "ml_features": {
        "partition": "event_date",
        "comment": "Variables explicatives strictement disponibles a T+10 min (sans texte brut)",
        "ddl": """uri STRING
, did STRING
, event_ts TIMESTAMP
, event_date DATE
, feature_cutoff_ts TIMESTAMP COMMENT 'event_ts + 10 minutes'
, likes_5m BIGINT, reposts_5m BIGINT, engagement_5m BIGINT
, likes_10m BIGINT, reposts_10m BIGINT, engagement_10m BIGINT
, delta_likes_5_10 BIGINT, delta_reposts_5_10 BIGINT, delta_engagement_5_10 BIGINT
, engagement_velocity_10m DOUBLE COMMENT 'engagement_10m / 10.0 (actions par minute)'
, engagement_accel_5_10 DOUBLE COMMENT '(engagement_10m - engagement_5m) - engagement_5m'
, repost_ratio_10m DOUBLE COMMENT 'reposts_10m / (engagement_10m + 1)'
, early_momentum_ratio DOUBLE COMMENT 'engagement_10m / (engagement_5m + 1)'
, text_length INT
, hashtags_count INT
, mentions_count INT
, links_count INT
, has_link INT
, has_media INT
, has_embed INT
, is_reply INT
, is_quote INT
, primary_lang STRING
, lang_count INT
, hour_utc INT
, hour_sin DOUBLE
, hour_cos DOUBLE
, author_prev_posts_count BIGINT COMMENT 'posts crees par l auteur strictement avant event_ts'
, author_prev_likes_received BIGINT COMMENT 'likes recus par l auteur strictement avant event_ts'
, author_prev_reposts_received BIGINT COMMENT 'reposts recus par l auteur strictement avant event_ts'
, author_prev_follows_gained BIGINT COMMENT 'follows recus par l auteur strictement avant event_ts'
, author_prev_avg_engagement DOUBLE COMMENT '(prev_likes + prev_reposts) / (prev_posts + 1)'
, engagement_60m BIGINT COMMENT 'cible observee (NULL ou non utilisee a l inference)'
, is_h1_eligible BOOLEAN
, is_viral_h1 INT COMMENT 'label global de reference (en ML, recalcule sur train uniquement)'
, gold_ts TIMESTAMP""",
    },
    "fact_activity": {
        "partition": "event_date",
        "comment": "Table de faits horaire de l activite Bluesky (sans texte brut)",
        "ddl": """event_hour TIMESTAMP COMMENT 'troncature horaire UTC de event_ts'
, event_date DATE
, event_type STRING COMMENT 'post | like | repost | follow | delete'
, primary_lang STRING COMMENT 'langue principale pour posts, n/a pour autres evenements'
, hashtag STRING COMMENT 'hashtag minuscule pour posts (none si absent), n/a sinon'
, is_reply BOOLEAN
, has_media BOOLEAN
, event_count BIGINT
, distinct_actors BIGINT
, gold_ts TIMESTAMP""",
    },
    "cube_activity": {
        "partition": None,
        "comment": "Cube Spark SQL (CUBE/ROLLUP) heure x langue x type d evenement x hashtag",
        "ddl": """cube_type STRING COMMENT 'cube_core | rollup_time_type | top_hashtag_hour'
, event_hour TIMESTAMP
, primary_lang STRING
, event_type STRING
, hashtag STRING
, grouping_id INT COMMENT 'bitmask GROUPING_ID Spark SQL'
, event_count BIGINT
, gold_ts TIMESTAMP""",
    },
    "predictions": {
        "partition": "event_date",
        "comment": "Predictions de viralite H+1 produites a T+10 min en Structured Streaming",
        "ddl": """uri STRING
, did STRING
, post_event_ts TIMESTAMP
, scored_at_ts TIMESTAMP COMMENT 'horodatage de scoring (>= post_event_ts + 10 min)'
, event_date DATE
, likes_5m BIGINT, reposts_5m BIGINT, engagement_5m BIGINT
, likes_10m BIGINT, reposts_10m BIGINT, engagement_10m BIGINT
, viral_probability DOUBLE COMMENT 'probabilite predite de classe 1'
, predicted_viral INT COMMENT '1 si viral_probability >= decision_threshold sinon 0'
, decision_threshold DOUBLE
, model_name STRING
, model_version STRING
, model_run_id STRING
, scoring_mode STRING COMMENT 'streaming | batch'""",
    },
}


def gold_location(name: str, root: str | None = None) -> str:
    if name not in GOLD_TABLES:
        raise ValueError(f"Table Gold inconnue : {name}")
    base = (root or config.LAKEHOUSE).rstrip("/")
    return f"{base}/gold/{name}"


def gold_table(name: str, db: str = GOLD_DB) -> str:
    if name not in GOLD_TABLES:
        raise ValueError(f"Table Gold inconnue : {name}")
    return f"{db}.{name}"


def create_gold_table(spark, name: str, db: str = GOLD_DB, root: str | None = None) -> str:
    """Crée la base et la table Delta externe Gold si absente ; retourne son nom complet."""
    spec = GOLD_TABLES[name]
    full_name = gold_table(name, db=db)
    location = gold_location(name, root=root)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    part = f"PARTITIONED BY ({spec['partition']})" if spec["partition"] else ""
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {full_name} ({spec['ddl']})
        USING DELTA {part}
        LOCATION '{location}'
        COMMENT '{spec['comment']}'"""
    )
    return full_name


def create_all_gold_tables(spark, db: str = GOLD_DB, root: str | None = None) -> list[str]:
    return [create_gold_table(spark, name, db=db, root=root) for name in GOLD_TABLES]
