"""Échantillonne les messages Kafka et déduit les schémas réels (chemins, types, fréquences).

    python scripts/sample_schemas.py --n 5000 --out docs/volet1/schemas_observes.md

Pour chaque topic, lit jusqu'à N messages depuis le début et compte, pour chaque
chemin JSON (ex. ``commit.record.reply.parent.uri``), le nombre de messages où il
apparaît et les types JSON observés. Les tableaux sont notés ``[]``.
"""
from __future__ import annotations

import argparse
import json
import os
from collections import Counter, defaultdict

from confluent_kafka import Consumer, TopicPartition

TOPICS = ["bsky.posts", "bsky.likes", "bsky.reposts", "bsky.follows", "bsky.deletes", "bsky.dlq"]


def jtype(v) -> str:
    return {dict: "object", list: "array", str: "string", bool: "bool",
            int: "int", float: "float", type(None): "null"}[type(v)]


def walk(obj, prefix: str, seen: set, types: dict) -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            p = f"{prefix}.{k}" if prefix else k
            seen.add(p)
            types[p].add(jtype(v))
            walk(v, p, seen, types)
    elif isinstance(obj, list):
        for v in obj:
            p = f"{prefix}[]"
            seen.add(p)
            types[p].add(jtype(v))
            walk(v, p, seen, types)


def sample_topic(bootstrap: str, topic: str, n: int):
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "bluebuzz-schema-sampler",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(topic, timeout=10).topics.get(topic)
    if md is None or md.error is not None:
        c.close()
        return 0, Counter(), {}, Counter()
    parts = list(md.partitions)
    per = max(1, n // len(parts))
    c.assign([TopicPartition(topic, p, 0) for p in parts])  # depuis le début
    counts, types, extra = Counter(), defaultdict(set), Counter()
    got, per_part, idle = 0, Counter(), 0
    while got < n and idle < 5:
        msg = c.poll(2.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        if per_part[msg.partition()] >= per:
            continue
        per_part[msg.partition()] += 1
        try:
            obj = json.loads(msg.value())
        except ValueError:
            extra["json_invalide"] += 1
            continue
        seen: set = set()
        walk(obj, "", seen, types)
        counts.update(seen)
        commit = obj.get("commit") or {}
        extra[f"operation={commit.get('operation')}"] += 1
        if topic == "bsky.deletes":
            extra[f"collection={commit.get('collection')}"] += 1
        rec = commit.get("record") or {}
        if topic == "bsky.posts":
            for f in rec.get("facets") or []:
                for feat in f.get("features") or []:
                    extra[f"facet:{feat.get('$type')}"] += 1
            emb = rec.get("embed")
            if isinstance(emb, dict):
                extra[f"embed:{emb.get('$type')}"] += 1
            for l in rec.get("langs") or []:
                extra[f"lang:{l}"] += 1
        got += 1
    c.close()
    return got, counts, types, extra


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=5000)
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--out", default="docs/volet1/schemas_observes.md")
    args = ap.parse_args()
    out = ["# Schémas observés dans Kafka (échantillonnage réel)", "",
           f"Échantillon : jusqu'à {args.n} messages par topic, lus depuis l'offset 0 de chaque partition.",
           "Colonne « présence » : part des messages où le chemin existe. `[]` = élément de tableau.", ""]
    for topic in TOPICS:
        got, counts, types, extra = sample_topic(args.bootstrap, topic, args.n)
        out += [f"## {topic} ({got} messages)", ""]
        if not got:
            out += ["_(aucun message)_", ""]
            continue
        out += ["| Chemin | Présence | Types |", "|---|---:|---|"]
        for path in sorted(counts):
            if "[]" in path and path.count("[]") > 2:
                continue
            out.append(f"| `{path}` | {counts[path] / got:.1%} | {', '.join(sorted(types[path]))} |")
        if extra:
            out += ["", "Répartitions :", ""]
            top = sorted(extra.items(), key=lambda kv: -kv[1])
            out += [f"- `{k}` : {v} ({v / got:.1%})" for k, v in top[:40]]
        out.append("")
        print(f"{topic}: {got} messages, {len(counts)} chemins")
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("\n".join(out))
    print("écrit :", args.out)


if __name__ == "__main__":
    main()
