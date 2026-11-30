"""Comparaison de deux logiques Silver (ex. v1 vs v2 après rejeu Kafka).

    bin/job compare --a v1 --b v2 [--out /app/docs/volet1/mesures]

Sur la fenêtre d'événements COMMUNE aux deux versions (event_ts), compare :
  - volumes par entité (Silver, quarantaine, filtrés) ;
  - taux de rejet par entité et par règle ;
  - différences de clés : lignes présentes dans A et absentes de B (et inversement),
    avec la raison côté B (quarantaine : règle ; sinon filtrage).
Écrit un rapport Markdown + JSON.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from bluebuzz.config import ENTITIES
from bluebuzz.logic import load_logic
from bluebuzz.silver.transform import KEYS
from bluebuzz.spark import get_spark


def window(spark, la, lb):
    bounds = []
    for lg in (la, lb):
        r = spark.table(lg.table("silver", "likes")).agg(F.min("event_ts"), F.max("event_ts")).collect()[0]
        bounds.append((r[0], r[1]))
    return max(b[0] for b in bounds), min(b[1] for b in bounds)


def main(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job compare")
    ap.add_argument("--a", default="v1")
    ap.add_argument("--b", default="v2")
    ap.add_argument("--out", default="/app/docs/volet1/mesures")
    args = ap.parse_args(argv)
    la, lb = load_logic(args.a), load_logic(args.b)
    spark = get_spark("compare")
    start, end = window(spark, la, lb)
    inwin = (F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") <= F.lit(end))
    report = {"a": la.version, "b": lb.version, "window": [str(start), str(end)], "entities": {}}
    for e in ENTITIES:
        sa = spark.table(la.table("silver", e)).where(inwin)
        sb = spark.table(lb.table("silver", e)).where(inwin)
        qa = spark.table(la.table("quarantine", e)).where(inwin)
        qb = spark.table(lb.table("quarantine", e)).where(inwin)
        key = KEYS[e] + (["rev"] if e == "posts" else [])
        only_a = sa.select(*key).subtract(sb.select(*key))
        only_b = sb.select(*key).subtract(sa.select(*key))
        n_only_a, n_only_b = only_a.count(), only_b.count()
        reasons_b = {}
        if n_only_a:
            r = (only_a.join(qb.select(*[c for c in key if c != "rev"], "rejection_reasons"),
                             [c for c in key if c != "rev"], "left")
                 .withColumn("reason", F.coalesce(F.array_join("rejection_reasons", "+"),
                                                  F.lit("filtré par la logique (non mis en quarantaine)")))
                 .groupBy("reason").count().collect())
            reasons_b = {x["reason"]: x["count"] for x in r}
        rej = {}
        for lg, q in ((la, qa), (lb, qb)):
            rej[lg.version] = {x["rule"]: x["count"] for x in
                               q.select(F.explode("rejection_reasons").alias("rule")).groupBy("rule").count().collect()}
        na, nb, nqa, nqb = sa.count(), sb.count(), qa.count(), qb.count()
        report["entities"][e] = {
            "silver": {la.version: na, lb.version: nb},
            "quarantine": {la.version: nqa, lb.version: nqb},
            "rejection_rate": {la.version: round(nqa / (na + nqa), 5) if na + nqa else None,
                               lb.version: round(nqb / (nb + nqb), 5) if nb + nqb else None},
            "rejections_by_rule": rej,
            f"only_in_{la.version}": n_only_a, f"only_in_{lb.version}": n_only_b,
            f"why_missing_in_{lb.version}": reasons_b,
        }
    os.makedirs(args.out, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M")
    base = f"{args.out}/kappa_compare_{la.version}_{lb.version}_{stamp}"
    with open(base + ".json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, default=str)
    lines = [f"# Comparaison {la.version} / {lb.version}", "",
             f"Fenêtre commune (event_ts) : {start} → {end}", "",
             f"| Entité | Silver {la.version} | Silver {lb.version} | Quarantaine {la.version} | "
             f"Quarantaine {lb.version} | Rejet {la.version} | Rejet {lb.version} | Seulement {la.version} | "
             f"Seulement {lb.version} |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for e, r in report["entities"].items():
        rr = r["rejection_rate"]
        fmt = lambda x: f"{x:.3%}" if x is not None else "n/a"
        lines.append(f"| {e} | {r['silver'][la.version]:,} | {r['silver'][lb.version]:,} | "
                     f"{r['quarantine'][la.version]:,} | {r['quarantine'][lb.version]:,} | "
                     f"{fmt(rr[la.version])} | {fmt(rr[lb.version])} | {r[f'only_in_{la.version}']:,} | "
                     f"{r[f'only_in_{lb.version}']:,} |")
    lines += ["", f"## Pourquoi des lignes {la.version} manquent dans {lb.version}", ""]
    for e, r in report["entities"].items():
        for reason, cnt in r[f"why_missing_in_{lb.version}"].items():
            lines.append(f"- {e} : {reason} → {cnt:,}")
    with open(base + ".md", "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print("COMPARE " + base + ".md")
    spark.stop()
