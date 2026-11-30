"""Catalogue unique des règles qualité à l'entrée de Silver.

Chaque règle a deux formes équivalentes, construites à partir de la même config
(conf/silver_logic/<version>.yaml) :
  - ``spark``  : expression booléenne (VRAI = ligne valide) pour router CHAQUE
                 ligne vers Silver ou vers la quarantaine, avec la raison ;
  - ``gx``     : expectation Great Expectations 1.x, exécutée sur le même lot
                 (validation « officielle », résultats et Data Docs).
Le job compare, à chaque micro-batch, le nombre de lignes rejetées par l'expression
Spark et le ``unexpected_count`` de GX (colonne ``consistent`` de quality.gx_results).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Callable

from pyspark.sql import Column
from pyspark.sql import functions as F

SUBJECT_URI_REGEX = r"^at://did:[a-z]+:[A-Za-z0-9._:%-]+/[a-zA-Z0-9.-]+/[A-Za-z0-9._:~-]{1,512}$"
DID_REGEX = r"^did:[a-z]+:[A-Za-z0-9._:%-]+$"
RKEY_REGEX = r"^[A-Za-z0-9._:~-]{1,512}$"
KNOWN_COLLECTIONS = ["app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost",
                     "app.bsky.graph.follow"]


@dataclass(frozen=True)
class Rule:
    name: str
    entities: tuple
    description: str
    spark: Callable[[dict], Column]          # cfg -> Column (True = valide)
    gx: Callable[[dict], object]             # cfg -> expectation GX


def _gx():
    import great_expectations as gx
    return gx.expectations


def _min_dt(cfg) -> datetime:
    return datetime.fromisoformat(cfg["created_at"]["min_date"])


def _langs_invalid_count(cfg) -> Column:
    rx = cfg["langs"]["regex"]
    return (F.size(F.filter(F.col("langs"), lambda l: ~l.rlike(rx)))
            + F.when(F.size("langs") > cfg["langs"]["max_count"], 1).otherwise(0))


CREATED = ("posts", "likes", "reposts", "follows")
ALL = CREATED + ("deletes",)

RULES: list[Rule] = [
    Rule("json_schema", ALL, "message JSON analysable avec le schéma explicite",
         lambda c: F.col("_json_ok"),
         lambda c: _gx().ExpectColumnValuesToBeInSet(column="_json_ok", value_set=[True])),
    Rule("did_format", ALL, "did au format did:<méthode>:<id>",
         lambda c: F.coalesce(F.col("did_raw").rlike(DID_REGEX), F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToMatchRegex(column="did_raw", regex=DID_REGEX)),
    Rule("did_not_null", ALL, "did non nul",
         lambda c: F.col("did_raw").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="did_raw")),
    Rule("rkey_not_null", ALL, "rkey non nulle",
         lambda c: F.col("rkey").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="rkey")),
    Rule("time_us_not_null", ALL, "horodatage Jetstream time_us présent",
         lambda c: F.col("event_ts").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="event_ts")),
    Rule("record_present", CREATED, "record présent (création / mise à jour)",
         lambda c: F.col("record").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="record")),
    Rule("created_at_parseable", CREATED, "createdAt analysable en timestamp ISO 8601",
         lambda c: F.col("created_at").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="created_at")),
    Rule("created_at_not_too_old", CREATED, "createdAt >= min_date (date aberrante)",
         lambda c: F.coalesce(F.col("created_at") >= F.lit(_min_dt(c)), F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToBeBetween(column="created_at", min_value=_min_dt(c))),
    Rule("created_at_not_future", CREATED, "createdAt <= event_ts + max_future_seconds",
         lambda c: F.coalesce(F.col("created_at_skew_s") <= c["created_at"]["max_future_seconds"], F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToBeBetween(
             column="created_at_skew_s", max_value=c["created_at"]["max_future_seconds"])),
    Rule("langs_valid", ("posts",), "langs : codes BCP-47, 3 au plus",
         lambda c: _langs_invalid_count(c) == 0,
         lambda c: _gx().ExpectColumnValuesToBeBetween(column="langs_invalid_count", min_value=0, max_value=0)),
    Rule("subject_uri_format", ("likes", "reposts"), "subject.uri au format at://did/collection/rkey",
         lambda c: F.coalesce(F.col("subject_uri_raw").rlike(SUBJECT_URI_REGEX), F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToMatchRegex(column="subject_uri_raw", regex=SUBJECT_URI_REGEX)),
    Rule("subject_uri_not_null", ("likes", "reposts"), "subject.uri présent",
         lambda c: F.col("subject_uri_raw").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="subject_uri_raw")),
    Rule("follow_subject_format", ("follows",), "subject (compte suivi) au format DID",
         lambda c: F.coalesce(F.col("subject_did_raw").rlike(DID_REGEX), F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToMatchRegex(column="subject_did_raw", regex=DID_REGEX)),
    Rule("follow_subject_not_null", ("follows",), "subject (compte suivi) présent",
         lambda c: F.col("subject_did_raw").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="subject_did_raw")),
    Rule("collection_known", ("deletes",), "suppression d'une collection suivie",
         lambda c: F.coalesce(F.col("collection").isin(KNOWN_COLLECTIONS), F.lit(True)),
         lambda c: _gx().ExpectColumnValuesToBeInSet(column="collection", value_set=KNOWN_COLLECTIONS)),
    Rule("collection_not_null", ("deletes",), "collection présente",
         lambda c: F.col("collection").isNotNull(),
         lambda c: _gx().ExpectColumnValuesToNotBeNull(column="collection")),
]


def optional_past_rule(cfg) -> list[Rule]:
    """Règle activée seulement si max_past_seconds est défini (v2)."""
    mp = cfg["created_at"].get("max_past_seconds")
    if mp is None:
        return []
    return [Rule("created_at_not_backdated", CREATED, f"createdAt >= event_ts - {mp} s",
                 lambda c: F.coalesce(F.col("created_at_skew_s") >= -mp, F.lit(True)),
                 lambda c: _gx().ExpectColumnValuesToBeBetween(column="created_at_skew_s", min_value=-mp))]


def rules_for(entity: str, cfg: dict) -> list[Rule]:
    return [r for r in RULES + optional_past_rule(cfg) if entity in r.entities]


# Unicité de la clé : contrôlée APRÈS dédoublonnage (doit toujours réussir)
UNIQUE_KEY = {"posts": ["did_raw", "rkey"], "likes": ["did_raw", "rkey"],
              "reposts": ["did_raw", "rkey"], "follows": ["did_raw", "rkey"],
              "deletes": ["did_raw", "collection", "rkey"]}


def gx_unique_expectation(entity: str):
    return _gx().ExpectCompoundColumnsToBeUnique(column_list=UNIQUE_KEY[entity])


def with_checks(df, entity: str, cfg: dict):
    """Ajoute les colonnes d'aide aux contrôles et ``rejection_reasons`` (array<string>)."""
    if entity == "posts":
        df = df.withColumn("langs_invalid_count", _langs_invalid_count(cfg))
    reasons = [F.when(~F.coalesce(r.spark(cfg), F.lit(False)), F.lit(r.name)) for r in rules_for(entity, cfg)]
    return df.withColumn("rejection_reasons", F.filter(F.array(*reasons), lambda x: x.isNotNull()))
