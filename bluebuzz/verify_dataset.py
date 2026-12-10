"""Verification en lecture seule du jeu importe, sans exposer de donnees individuelles."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
import json
from pathlib import Path
import re
import sys
import tarfile

KEYS = {
    "posts": ["did", "rkey", "rev"],
    "likes": ["did", "rkey"],
    "reposts": ["did", "rkey"],
    "follows": ["did", "rkey"],
    "deletes": ["did", "collection", "rkey"],
}


def read_manifest(archive: str) -> dict:
    with tarfile.open(archive, "r|gz") as tf:
        for member in tf:
            if member.isfile() and Path(member.name).name == "manifest.json":
                manifest = json.load(tf.extractfile(member))
                break
        else:
            raise ValueError("manifest.json absent de l'archive")
    if manifest.get("format") != "bluebuzz-dataset/1":
        raise ValueError("Format de jeu non reconnu")
    for entry in manifest["tables"]:
        if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", entry["table"]):
            raise ValueError("Nom de table invalide dans le manifeste")
    return manifest


def verify(spark, manifest: dict) -> dict:
    from pyspark.sql import functions as F

    errors = []
    report = {
        "dataset": manifest["name"],
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "window": manifest["window"],
        "versions": {"spark": spark.version, "python": sys.version.split()[0],
                     "delta_spark": version("delta-spark")},
        "tables": {},
    }
    for entry in manifest["tables"]:
        name = entry["table"]
        df = spark.table(name)
        entity = name.split(".")[1]
        if name.startswith("silver.") and entity in KEYS:
            required = list(dict.fromkeys(KEYS[entity] + ["uri", "event_ts"]))
            null_key = F.lit(False)
            for column in required:
                null_key = null_key | F.col(column).isNull()
            stats = df.agg(
                F.count("*").alias("rows"),
                F.countDistinct(F.struct(*KEYS[entity])).alias("distinct_keys"),
                F.sum(null_key.cast("long")).alias("required_null_rows"),
                F.sum((~F.col("did").rlike(r"^[0-9a-f]{64}$")).cast("long")).alias("bad_did_rows"),
                F.min("event_ts").alias("first_event"),
                F.max("event_ts").alias("last_event"),
            ).first().asDict()
            stats["duplicate_keys"] = stats["rows"] - stats.pop("distinct_keys")
            for field in ("required_null_rows", "bad_did_rows", "duplicate_keys"):
                if stats[field]:
                    errors.append(f"{name}: {field}={stats[field]}")
            for field in ("first_event", "last_event"):
                if stats[field] is not None:
                    actual = stats[field].replace(tzinfo=timezone.utc)
                    bound = manifest["window"].get("from" if field == "first_event" else "until")
                    if bound:
                        limit = datetime.fromisoformat(bound.replace("Z", "+00:00"))
                        if (field == "first_event" and actual < limit) or (
                                field == "last_event" and actual >= limit):
                            errors.append(f"{name}: evenement hors de la fenetre du manifeste")
                    stats[field] = stats[field].isoformat()
        else:
            stats = {"rows": df.count()}
        stats["expected_rows"] = entry["rows"]
        if stats["rows"] != entry["rows"]:
            errors.append(f"{name}: effectif different du manifeste")
        report["tables"][name] = stats

    posts = spark.table("silver.posts").where("operation = 'create'")
    report["post_operations"] = {
        row.operation: row["count"]
        for row in spark.table("silver.posts").groupBy("operation").count().collect()
    }
    creations = posts.agg(F.count("*").alias("rows"),
                          F.countDistinct("uri").alias("unique_uris")).first()
    report["duplicate_create_uris"] = creations.rows - creations.unique_uris
    if report["duplicate_create_uris"]:
        errors.append("silver.posts: plusieurs creations pour la meme URI")
    end = manifest["window"].get("until")
    if end:
        cutoff = datetime.fromisoformat(end.replace("Z", "+00:00")) - timedelta(hours=1)
        report["h1_eligible_creations"] = posts.where(F.col("event_ts") < F.lit(cutoff)).count()

    report["joins"] = {}
    for entity in ("likes", "reposts"):
        joined = (spark.table(f"silver.{entity}").alias("a")
                  .join(posts.alias("p"), F.col("a.subject_uri") == F.col("p.uri")))
        stats = joined.agg(
            F.count("*").alias("matched_rows"),
            F.sum((F.col("a.subject_did") != F.col("p.did")).cast("long")).alias("author_mismatches"),
            F.sum((F.col("a.event_ts") < F.col("p.event_ts")).cast("long")).alias("events_before_post"),
        ).first().asDict()
        if stats["author_mismatches"]:
            errors.append(f"{entity}: pseudonymes incoherents apres jointure")
        report["joins"][entity] = stats

    report["errors"] = errors
    report["success"] = not errors
    return report


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("archive", help="Archive ayant servi a l'import")
    ap.add_argument("--output", help="Rapport JSON agrege, sans identifiants ni textes")
    args = ap.parse_args(argv)
    manifest = read_manifest(args.archive)
    spark = get_spark("verify-dataset")
    try:
        report = verify(spark, manifest)
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("DATASET-VERIFY " + payload)
        if not report["success"]:
            raise RuntimeError("Verification du jeu en echec : " + "; ".join(report["errors"]))
    finally:
        spark.stop()
