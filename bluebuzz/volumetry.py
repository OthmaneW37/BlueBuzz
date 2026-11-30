"""Volumétrie mesurée sur Bronze, par heure d'ÉVÉNEMENT (time_us Jetstream).

    bin/job volumetry [--from 2026-11-30T17:00:00Z] [--to …] [--out /app/docs/volet1/mesures]

Indépendante des coupures réseau : après une panne, le producteur reprend au
curseur et rattrape ; compter par heure d'événement (et non d'ingestion) donne
le vrai débit du réseau Bluesky. Ne garde que les heures complètes.
Produit : évt/s par topic, taille moyenne du message brut (octets UTF-8 de
``value``), Go/jour bruts, et taille Delta de bronze.events (Parquet compressé).
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from bluebuzz.bronze import TABLE
from bluebuzz.spark import get_spark


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job volumetry")
    ap.add_argument("--from", dest="start", default=None)
    ap.add_argument("--to", dest="end", default=None)
    ap.add_argument("--out", default="/app/docs/volet1/mesures")
    args = ap.parse_args(argv)
    spark = get_spark("volumetry")
    b = (spark.table(TABLE)
         .withColumn("event_ts", F.timestamp_micros(F.get_json_object("value", "$.time_us").cast("long")))
         .withColumn("hour", F.date_trunc("hour", "event_ts"))
         .withColumn("bytes", F.octet_length("value")))
    if args.start:
        b = b.where(F.col("event_ts") >= F.lit(args.start).cast("timestamp"))
    if args.end:
        b = b.where(F.col("event_ts") < F.lit(args.end).cast("timestamp"))
    hourly = (b.groupBy("hour", "topic").agg(F.count(F.lit(1)).alias("n"), F.sum("bytes").alias("bytes"))
              .orderBy("hour", "topic").collect())
    hours = sorted({r["hour"] for r in hourly})
    totals_per_hour = {h: sum(r["n"] for r in hourly if r["hour"] == h) for h in hours}
    # heures complètes : on écarte la première et la dernière (partielles)
    full = hours[1:-1] if len(hours) > 2 else hours
    topics = sorted({r["topic"] for r in hourly})
    rows, n_hours = {}, len(full)
    for t in topics:
        sel = [r for r in hourly if r["topic"] == t and r["hour"] in full]
        n, by = sum(r["n"] for r in sel), sum(r["bytes"] for r in sel)
        rows[t] = {"events": n, "events_per_s": n / (3600 * n_hours) if n_hours else 0,
                   "avg_msg_bytes": by / n if n else 0,
                   "raw_gb_per_day": by / (3600 * n_hours) * 86400 / 1e9 if n_hours else 0}
    tn = sum(r["events"] for r in rows.values())
    rows["TOTAL"] = {"events": tn, "events_per_s": sum(r["events_per_s"] for r in rows.values()),
                     "avg_msg_bytes": sum(r["avg_msg_bytes"] * r["events"] for r in rows.values()) / tn if tn else 0,
                     "raw_gb_per_day": sum(r["raw_gb_per_day"] for r in rows.values())}
    detail = spark.sql(f"DESCRIBE DETAIL {TABLE}").select("sizeInBytes", "numFiles").first()
    total_rows = spark.table(TABLE).count()
    delta_bytes_per_row = detail["sizeInBytes"] / total_rows if total_rows else 0
    report = {"hours_used": [str(h) for h in full], "per_topic": rows,
              "per_hour_total": {str(h): totals_per_hour[h] for h in hours},
              "bronze_delta": {"size_bytes": detail["sizeInBytes"], "files": detail["numFiles"],
                               "rows": total_rows, "bytes_per_row": round(delta_bytes_per_row, 1),
                               "gb_per_day_at_measured_rate":
                                   round(delta_bytes_per_row * rows["TOTAL"]["events_per_s"] * 86400 / 1e9, 2)}}
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M")
    os.makedirs(args.out, exist_ok=True)
    with open(f"{args.out}/volumetrie_bronze_{stamp}.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, default=str)
    lines = [f"Volumétrie par heure d'événement, {n_hours} heure(s) complète(s) : "
             f"{full[0] if full else '-'} → {full[-1] if full else '-'} (UTC)", "",
             "| Topic | Événements | évt/s | Taille moy. brute (o) | Go/jour brut |", "|---|---:|---:|---:|---:|"]
    for t, x in rows.items():
        lines.append(f"| {t} | {x['events']:,} | {x['events_per_s']:.1f} | {x['avg_msg_bytes']:.0f} | "
                     f"{x['raw_gb_per_day']:.2f} |")
    bd = report["bronze_delta"]
    lines += ["", f"Bronze Delta (Parquet) : {bd['size_bytes'] / 1e9:.2f} Go pour {bd['rows']:,} lignes "
                  f"({bd['bytes_per_row']} o/ligne, {bd['files']} fichiers) → ≈ {bd['gb_per_day_at_measured_rate']} Go/jour.",
              "", "Événements par heure d'événement (toutes heures) :", ""]
    lines += [f"- {h} : {n:,}" for h, n in report["per_hour_total"].items()]
    with open(f"{args.out}/volumetrie_bronze_{stamp}.md", "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    spark.stop()
