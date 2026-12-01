"""Exporte un échantillon de messages Kafka réels (fenêtre temporelle) en JSONL compressé zstd.

    python scripts/export_sample.py --minutes 60 --end 2026-11-30T18:00:00Z --out data/sample

Pour chaque topic bsky.* (DLQ incluse), lit les messages dont l'horodatage Kafka est
dans [fin - minutes, fin[ et écrit ``<topic>.part-NNN.jsonl.zst`` (morceaux de
``--max-part-mb`` Mo compressés au plus : limite GitHub = 100 Mo par fichier) :
    {"topic","partition","offset","timestamp_ms","key","value"}      (value = JSON brut)
plus ``manifest.json`` (fenêtre, nombre de messages, fichiers, sha256).

Offsets de début/fin : ``AdminClient.list_offsets`` (OffsetSpec.for_timestamp).
(``Consumer.offsets_for_times`` renvoyait par intermittence FENCED/UNKNOWN_LEADER_EPOCH
sur ce broker ; l'API d'administration n'a pas ce problème.)

⚠ Données personnelles : l'échantillon contient des DID et des textes de posts réels
(publics sur Bluesky, mais soumis au RGPD). Voir docs/volet1/pseudonymisation.md.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from datetime import datetime, timezone

import zstandard as zstd
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

TOPICS = ["bsky.posts", "bsky.likes", "bsky.reposts", "bsky.follows", "bsky.deletes", "bsky.dlq"]


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def offsets(admin: AdminClient, topic: str, partitions, spec, retries: int = 10) -> dict:
    """Offsets par horodatage ; réessaie les erreurs d'epoch transitoires du broker
    (FENCED/UNKNOWN_LEADER_EPOCH, observées juste après un redémarrage de Kafka)."""
    for attempt in range(retries):
        try:
            fs = admin.list_offsets({TopicPartition(topic, p): spec for p in partitions}, request_timeout=30)
            return {tp.partition: f.result().offset for tp, f in fs.items()}
        except Exception as e:  # noqa: BLE001
            if attempt == retries - 1:
                raise
            print(f"{topic}: list_offsets a échoué ({e}), nouvel essai", flush=True)
            time.sleep(5)
            admin = AdminClient(admin_conf(admin))
    raise RuntimeError("inaccessible")


_ADMIN_CONF: dict = {}


def admin_conf(_admin) -> dict:
    return dict(_ADMIN_CONF)


class PartWriter:
    """Écrit des morceaux .jsonl.zst de taille compressée bornée."""

    def __init__(self, out_dir, topic, level, max_bytes):
        self.out_dir, self.topic, self.level, self.max_bytes = out_dir, topic, level, max_bytes
        self.parts, self.fh, self.w, self.n_in_part = [], None, None, 0
        self._open()

    def _open(self):
        name = f"{self.topic}.part-{len(self.parts):03d}.jsonl.zst"
        self.parts.append({"file": name, "messages": 0})
        self.fh = open(os.path.join(self.out_dir, name), "wb")
        self.w = zstd.ZstdCompressor(level=self.level, threads=-1).stream_writer(self.fh, closefd=False)

    def write(self, line: bytes):
        self.w.write(line)
        self.parts[-1]["messages"] += 1
        if self.parts[-1]["messages"] % 20000 == 0:
            self.w.flush(zstd.FLUSH_FRAME)
            if self.fh.tell() > self.max_bytes:
                self.close_part()
                self._open()

    def close_part(self):
        self.w.close()
        self.fh.close()
        p = os.path.join(self.out_dir, self.parts[-1]["file"])
        self.parts[-1].update(bytes=os.path.getsize(p), sha256=sha256(p))

    def close(self):
        self.close_part()
        return self.parts


def export_topic(bootstrap, topic, start_ms, end_ms, out_dir, level, max_bytes) -> dict:
    _ADMIN_CONF.update({"bootstrap.servers": bootstrap})
    admin = AdminClient(dict(_ADMIN_CONF))
    md = admin.list_topics(topic, timeout=15).topics.get(topic)
    if md is None or md.error is not None:
        return {"topic": topic, "messages": 0, "parts": []}
    parts = sorted(md.partitions)
    start = offsets(admin, topic, parts, OffsetSpec.for_timestamp(start_ms))
    stop = offsets(admin, topic, parts, OffsetSpec.for_timestamp(end_ms))     # 1er offset >= fin
    high = offsets(admin, topic, parts, OffsetSpec.latest())
    stop = {p: (stop[p] if stop[p] >= 0 else high[p]) for p in parts}
    todo = {p: (start[p], stop[p]) for p in parts if 0 <= start[p] < stop[p]}
    writer = PartWriter(out_dir, topic, level, max_bytes)
    n = 0
    if todo:
        c = Consumer({"bootstrap.servers": bootstrap, "group.id": "bluebuzz-sample-export",
                      "enable.auto.commit": False, "fetch.max.bytes": 52428800})
        c.assign([TopicPartition(topic, p, s) for p, (s, _) in todo.items()])
        remaining, idle = set(todo), 0
        while remaining and idle < 30:
            msg = c.poll(1.0)
            if msg is None:
                idle += 1
                continue
            idle = 0
            p = msg.partition()
            if msg.error() or p not in remaining:
                continue
            if msg.offset() >= todo[p][1]:
                remaining.discard(p)
                continue
            rec = {"topic": topic, "partition": p, "offset": msg.offset(), "timestamp_ms": msg.timestamp()[1],
                   "key": msg.key().decode() if msg.key() else None,
                   "value": msg.value().decode("utf-8", errors="replace")}
            writer.write((json.dumps(rec, ensure_ascii=False) + "\n").encode("utf-8"))
            n += 1
            if msg.offset() >= todo[p][1] - 1:
                remaining.discard(p)
        c.close()
        if remaining:
            print(f"⚠ {topic}: partitions incomplètes {sorted(remaining)}", flush=True)
    expected = sum(e - s for s, e in todo.values())
    return {"topic": topic, "messages": n, "expected_from_offsets": expected, "parts": writer.close()}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=60)
    ap.add_argument("--end", default=None, help="fin de fenêtre ISO 8601 (défaut : maintenant - 2 min)")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--out", default="data/sample")
    ap.add_argument("--level", type=int, default=19, help="niveau zstd (1-22)")
    ap.add_argument("--max-part-mb", type=float, default=45)
    args = ap.parse_args()
    end_ms = (int(datetime.fromisoformat(args.end.replace("Z", "+00:00")).timestamp() * 1000)
              if args.end else int((time.time() - 120) * 1000))
    start_ms = end_ms - int(args.minutes * 60_000)
    os.makedirs(args.out, exist_ok=True)
    topics = []
    for t in TOPICS:
        r = export_topic(args.bootstrap, t, start_ms, end_ms, args.out, args.level, int(args.max_part_mb * 1e6))
        topics.append(r)
        print(json.dumps({k: r[k] for k in ("topic", "messages", "expected_from_offsets") if k in r}), flush=True)
    iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()
    manifest = {"window_start": iso(start_ms), "window_end": iso(end_ms), "minutes": args.minutes,
                "kafka_timestamp_type": "CreateTime (horodatage producteur)",
                "total_messages": sum(t["messages"] for t in topics), "topics": topics,
                "format": "une ligne JSON par message : topic, partition, offset, timestamp_ms, key, value"}
    with open(os.path.join(args.out, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    print(json.dumps({k: manifest[k] for k in ("window_start", "window_end", "total_messages")}))


if __name__ == "__main__":
    main()
