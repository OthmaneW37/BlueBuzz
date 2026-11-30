"""Mesure de volumétrie longue durée (volet 1).

Lit deux relevés espacés de /metrics du producteur (compteurs d'événements et
d'octets non compressés par topic) et de la taille sur disque des partitions
Kafka (compressée, via kafka-log-dirs.sh dans le conteneur ``kafka``).

    python scripts/measure_volume.py --hours 3 --out docs/volet1/mesures

Produit un JSON brut + un tableau Markdown : évt/s, taille moyenne, Go/jour.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
import urllib.request
from datetime import datetime, timezone

METRIC_RE = re.compile(r'^(bluebuzz_producer_(?:events|bytes)_total)\{topic="([^"]+)"\} ([0-9.e+]+)$')


def scrape(url: str) -> dict:
    out: dict = {"events": {}, "bytes": {}}
    with urllib.request.urlopen(url, timeout=10) as r:
        for line in r.read().decode().splitlines():
            m = METRIC_RE.match(line)
            if m:
                kind = "events" if m.group(1).endswith("events_total") else "bytes"
                out[kind][m.group(2)] = float(m.group(3))
    return out


def kafka_disk_bytes() -> dict:
    """Taille sur disque (octets, compressée zstd) par topic."""
    env = dict(os.environ, MSYS_NO_PATHCONV="1")
    raw = subprocess.run(
        ["docker", "exec", "kafka", "/opt/kafka/bin/kafka-log-dirs.sh",
         "--bootstrap-server", "localhost:9092", "--describe"],
        capture_output=True, text=True, check=True, env=env).stdout
    line = next(l for l in raw.splitlines() if l.startswith("{"))
    sizes: dict = {}
    for broker in json.loads(line)["brokers"]:
        for d in broker["logDirs"]:
            for p in d["partitions"]:
                topic = p["partition"].rsplit("-", 1)[0]
                sizes[topic] = sizes.get(topic, 0) + p["size"]
    return sizes


def snapshot(url: str) -> dict:
    return {"t": time.time(), "metrics": scrape(url), "disk": kafka_disk_bytes()}


def accumulate(snaps: list) -> tuple[dict, dict]:
    """Cumule les deltas entre relevés successifs ; tolère un redémarrage du producteur
    (compteur Prometheus remis à zéro : delta = nouvelle valeur) ou de Kafka."""
    tot = {"events": {}, "bytes": {}}
    disk: dict = {}
    for prev, cur in zip(snaps, snaps[1:]):
        for kind in ("events", "bytes"):
            for t, v in cur["metrics"][kind].items():
                p = prev["metrics"][kind].get(t, 0)
                tot[kind][t] = tot[kind].get(t, 0) + (v - p if v >= p else v)
        for t, v in cur["disk"].items():
            p = prev["disk"].get(t, 0)
            disk[t] = disk.get(t, 0) + max(0, v - p)
    a = {"t": snaps[0]["t"], "metrics": {"events": {}, "bytes": {}}, "disk": {}}
    b = {"t": snaps[-1]["t"], "metrics": tot, "disk": disk}
    return a, b


def report(a: dict, b: dict) -> dict:
    dt = b["t"] - a["t"]
    rows = {}
    for topic in sorted(b["metrics"]["events"]):
        ev = b["metrics"]["events"][topic] - a["metrics"]["events"].get(topic, 0)
        by = b["metrics"]["bytes"][topic] - a["metrics"]["bytes"].get(topic, 0)
        disk = b["disk"].get(topic, 0) - a["disk"].get(topic, 0)
        rows[topic] = {
            "events": int(ev), "events_per_s": ev / dt,
            "avg_msg_bytes": by / ev if ev else 0,
            "raw_gb_per_day": by / dt * 86400 / 1e9,
            "kafka_disk_gb_per_day": disk / dt * 86400 / 1e9,
            "compression_ratio": by / disk if disk > 0 else None,
        }
    tot_ev = sum(r["events"] for r in rows.values())
    rows["TOTAL"] = {
        "events": tot_ev, "events_per_s": tot_ev / dt,
        "avg_msg_bytes": sum(r["avg_msg_bytes"] * r["events"] for r in rows.values()) / tot_ev if tot_ev else 0,
        "raw_gb_per_day": sum(r["raw_gb_per_day"] for r in rows.values()),
        "kafka_disk_gb_per_day": sum(r["kafka_disk_gb_per_day"] for r in rows.values()),
        "compression_ratio": None,
    }
    if rows["TOTAL"]["kafka_disk_gb_per_day"]:
        rows["TOTAL"]["compression_ratio"] = rows["TOTAL"]["raw_gb_per_day"] / rows["TOTAL"]["kafka_disk_gb_per_day"]
    return {"start": a["t"], "end": b["t"], "duration_s": dt, "topics": rows}


def to_markdown(r: dict) -> str:
    fmt = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [f"Mesure du {fmt(r['start'])} au {fmt(r['end'])} ({r['duration_s']/3600:.2f} h)", "",
             "| Topic | Événements | évt/s | Taille moy. (o) | Go/jour brut | Go/jour Kafka (zstd) | Ratio |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for t, x in r["topics"].items():
        ratio = f"{x['compression_ratio']:.1f}" if x["compression_ratio"] else "n/a"
        lines.append(f"| {t} | {x['events']:,} | {x['events_per_s']:.1f} | {x['avg_msg_bytes']:.0f} | "
                     f"{x['raw_gb_per_day']:.2f} | {x['kafka_disk_gb_per_day']:.2f} | {ratio} |")
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=1.0)
    ap.add_argument("--metrics-url", default="http://localhost:9108/metrics")
    ap.add_argument("--out", default="docs/volet1/mesures")
    ap.add_argument("--every-s", type=int, default=300, help="intervalle entre relevés")
    args = ap.parse_args()
    snaps = [snapshot(args.metrics_url)]
    end = snaps[0]["t"] + args.hours * 3600
    print(f"relevé initial, mesure pendant {args.hours} h…", flush=True)
    while time.time() < end:
        time.sleep(min(args.every_s, max(1, end - time.time())))
        try:
            snaps.append(snapshot(args.metrics_url))
        except Exception as e:  # producteur/Kafka indisponible : relevé suivant
            print(f"relevé ignoré : {e!r}", flush=True)
    a, b = accumulate(snaps)
    r = report(a, b)
    r["snapshots"] = len(snaps)
    os.makedirs(args.out, exist_ok=True)
    stamp = datetime.fromtimestamp(a["t"], timezone.utc).strftime("%Y%m%dT%H%M")
    with open(f"{args.out}/volumetrie_{stamp}.json", "w", encoding="utf-8") as f:
        json.dump({"snapshots": snaps, "report": r}, f, indent=2)
    md = to_markdown(r)
    with open(f"{args.out}/volumetrie_{stamp}.md", "w", encoding="utf-8") as f:
        f.write(md)
    print(md)


if __name__ == "__main__":
    main()
