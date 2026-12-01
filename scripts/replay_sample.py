"""Réinjecte l'échantillon data/sample dans Kafka (plan B de démo si Jetstream est indisponible).

    python scripts/replay_sample.py                              # aussi vite que possible
    python scripts/replay_sample.py --speed 1                    # au rythme réel (1 h -> 1 h)
    python scripts/replay_sample.py --speed 10 --topics bsky.posts,bsky.likes
    python scripts/replay_sample.py --prefix demo.               # vers demo.bsky.* (sans mélanger)

- Les messages sont produits avec leur clé et leur valeur d'origine (JSON brut intact,
  ``time_us`` d'origine) ; l'horodatage Kafka est celui de la réinjection.
- Ils sont fusionnés par ``timestamp_ms`` d'origine (ordre global approximatif : dans un
  fichier, les partitions sont entrelacées dans l'ordre de lecture).
- Bronze les verra comme de nouveaux offsets ; Silver les dédoublonnera s'ils sont
  déjà présents (même did/collection/rkey/opération/rev) dans la fenêtre du watermark.
"""
from __future__ import annotations

import argparse
import heapq
import io
import json
import os
import time

import zstandard as zstd
from confluent_kafka import Producer


def read_file(path: str):
    with open(path, "rb") as fh:
        # read_across_frames : l'export écrit plusieurs frames zstd par fichier
        reader = io.TextIOWrapper(zstd.ZstdDecompressor().stream_reader(fh, read_across_frames=True),
                                  encoding="utf-8")
        for line in reader:
            if line.strip():
                yield json.loads(line)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="data/sample")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--speed", type=float, default=0, help="0 = max ; 1 = temps réel ; 10 = 10x")
    ap.add_argument("--topics", default=None, help="sous-ensemble (virgules)")
    ap.add_argument("--prefix", default="", help="préfixe des topics cibles")
    args = ap.parse_args()

    with open(os.path.join(args.dir, "manifest.json"), encoding="utf-8") as f:
        manifest = json.load(f)
    wanted = set(args.topics.split(",")) if args.topics else None
    # un flux par topic (ses morceaux lus dans l'ordre), puis fusion par timestamp d'origine
    per_topic = [[os.path.join(args.dir, part["file"]) for part in t["parts"] if part["messages"]]
                 for t in manifest["topics"] if t["messages"] and (wanted is None or t["topic"] in wanted)]

    def chain(paths):
        for p in paths:
            yield from read_file(p)
    stream = heapq.merge(*(chain(ps) for ps in per_topic), key=lambda r: r["timestamp_ms"])

    prod = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True,
                     "compression.type": "zstd", "linger.ms": 50})
    t0, first_ts, n, errors = time.time(), None, 0, [0]

    def cb(err, _msg):
        if err is not None:
            errors[0] += 1

    for r in stream:
        if args.speed > 0:
            first_ts = first_ts or r["timestamp_ms"]
            wait = (r["timestamp_ms"] - first_ts) / 1000 / args.speed - (time.time() - t0)
            if wait > 0:
                prod.poll(0)
                time.sleep(wait)
        while True:
            try:
                prod.produce(args.prefix + r["topic"], key=r["key"], value=r["value"].encode("utf-8"),
                             on_delivery=cb)
                break
            except BufferError:
                prod.poll(0.5)
        prod.poll(0)
        n += 1
        if n % 100_000 == 0:
            print(f"{n} messages réinjectés ({n / (time.time() - t0):.0f}/s)", flush=True)
    left = prod.flush(60)
    print(json.dumps({"messages": n, "errors": errors[0], "unflushed": left,
                      "duration_s": round(time.time() - t0, 1)}))


if __name__ == "__main__":
    main()
