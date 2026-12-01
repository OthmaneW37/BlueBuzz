"""Recapture une fenêtre passée directement depuis Jetstream (sans Kafka) au format de data/sample.

    python scripts/capture_sample.py --start 2026-11-30T17:00:00Z --end 2026-11-30T18:00:00Z

Sert à régénérer l'échantillon sur un nouveau PC : ``data/sample/`` n'est pas dans Git et
``scripts/export_sample.py`` exige que les messages soient encore dans le Kafka local.
Jetstream v1 accepte un curseur en microsecondes (``time_us``) et rejoue l'historique
récent : ~36 h sur les instances hébergées par Bluesky (doc Jetstream, vérifié le
01/12/2026 : le 30/11 17:00 UTC était encore servi 29 h plus tard). Au-delà, la
fenêtre n'est plus disponible : il faut alors capturer une heure plus récente.

Même traitement que le producteur (``ingestion.routing.route`` / ``enrich`` /
``dlq_envelope``), même format de sortie que ``export_sample.py`` :
    {"topic","partition","offset","timestamp_ms","key","value"}
Différences assumées (consignées dans manifest.json) :
- ``timestamp_ms`` = ``time_us // 1000`` (heure d'événement Jetstream) et non l'horodatage
  Kafka du producteur ; ``partition`` = null ; ``offset`` = rang du message dans le topic ;
- ``_ingest_ts`` = heure réelle de la recapture (donc ~1 jour après l'événement) ;
- la fenêtre est filtrée sur ``time_us`` (et non sur l'horodatage Kafka).
Le curseur Jetstream est inclusif : en cas de reconnexion, on repart du dernier
``time_us`` vu et on ignore les messages déjà écrits (même ``time_us`` et même texte brut).

⚠ Données personnelles : DID et textes réels (voir docs/volet1/pseudonymisation.md).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlencode

import websockets

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from ingestion.routing import ALL_TOPICS, INVALID, ROUTED, dlq_envelope, enrich, route  # noqa: E402
from scripts.export_sample import PartWriter  # noqa: E402

DEFAULT_COLLECTIONS = "app.bsky.feed.post,app.bsky.feed.like,app.bsky.feed.repost,app.bsky.graph.follow"


def iso_to_us(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1_000_000)


def us_to_iso(us: int) -> str:
    return datetime.fromtimestamp(us / 1e6, timezone.utc).isoformat()


class Capture:
    def __init__(self, args):
        self.args = args
        self.start_us, self.end_us = iso_to_us(args.start), iso_to_us(args.end)
        self.margin_us = int(args.margin_s * 1_000_000)
        os.makedirs(args.out, exist_ok=True)
        max_bytes = int(args.max_part_mb * 1e6)
        self.writers = {t: PartWriter(args.out, t, args.level, max_bytes) for t in ALL_TOPICS}
        self.counts = {t: 0 for t in ALL_TOPICS}
        self.skipped: dict[str, int] = {}
        self.out_of_window = 0
        self.last_us: int | None = None          # dernier time_us traité
        self.seen_at_last: set[str] = set()      # bruts déjà traités avec time_us == last_us
        self.reconnects = 0
        self.done = False

    def url(self) -> str:
        params = [("wantedCollections", c) for c in self.args.collections.split(",") if c.strip()]
        cursor = self.last_us if self.last_us is not None else self.start_us
        params.append(("cursor", str(cursor)))
        return f"{self.args.url}?{urlencode(params)}"

    def handle(self, raw: str) -> None:
        d = route(raw)
        evt = d.event or {}
        t_us = evt.get("time_us")
        if not isinstance(t_us, int):
            # sans time_us (JSON invalide…) : impossible de le situer dans la fenêtre
            self.skipped["without_time_us"] = self.skipped.get("without_time_us", 0) + 1
            return
        if t_us >= self.end_us + self.margin_us:
            self.done = True
            return
        if self.last_us is not None:
            if t_us < self.last_us or (t_us == self.last_us and raw in self.seen_at_last):
                return                            # déjà traité (reprise inclusive)
        if t_us < self.start_us or t_us >= self.end_us:
            self.out_of_window += 1
            self._advance(t_us, raw)
            return
        now = time.time()
        if d.status == ROUTED:
            topic, key, value = d.topic, evt["did"], enrich(raw, now, self.args.source)
        elif d.status == INVALID:
            topic = "bsky.dlq"
            key = evt.get("did") if isinstance(evt.get("did"), str) else None
            value = dlq_envelope(raw, d.reason, now, self.args.source)
        else:
            self.skipped[d.reason] = self.skipped.get(d.reason, 0) + 1
            self._advance(t_us, raw)
            return
        rec = {"topic": topic, "partition": None, "offset": self.counts[topic],
               "timestamp_ms": t_us // 1000, "key": key, "value": value}
        self.writers[topic].write((json.dumps(rec, ensure_ascii=False) + "\n").encode("utf-8"))
        self.counts[topic] += 1
        self._advance(t_us, raw)

    def _advance(self, t_us: int, raw: str) -> None:
        if t_us != self.last_us:
            self.last_us, self.seen_at_last = t_us, set()
        self.seen_at_last.add(raw)

    async def run(self) -> None:
        backoff, t0, n, last_print = 1.0, time.time(), 0, time.time()
        while not self.done:
            url = self.url()
            print(json.dumps({"connexion": url}), flush=True)
            try:
                async with websockets.connect(url, max_size=2**22, ping_interval=20,
                                              ping_timeout=30, open_timeout=30) as ws:
                    backoff = 1.0
                    async for raw in ws:
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        self.handle(raw)
                        n += 1
                        if time.time() - last_print > 15:
                            last_print = time.time()
                            print(json.dumps({"recus": n, "ecrits": sum(self.counts.values()),
                                              "position": us_to_iso(self.last_us) if self.last_us else None,
                                              "evt_s": round(n / (time.time() - t0))}), flush=True)
                        if self.done:
                            break
            except (OSError, websockets.exceptions.WebSocketException, asyncio.TimeoutError) as e:
                self.reconnects += 1
                print(json.dumps({"deconnexion": repr(e), "reprise_dans_s": backoff}), flush=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    def finish(self, duration_s: float) -> dict:
        topics = []
        for t in ALL_TOPICS:
            topics.append({"topic": t, "messages": self.counts[t], "parts": self.writers[t].close()})
        manifest = {
            "window_start": us_to_iso(self.start_us), "window_end": us_to_iso(self.end_us),
            "minutes": (self.end_us - self.start_us) / 60e6,
            "complete": self.done,
            "origin": "capture_sample.py : recapture Jetstream (curseur time_us), sans Kafka",
            "jetstream_url": self.args.url, "collections": self.args.collections,
            "captured_at": datetime.now(timezone.utc).isoformat(), "capture_duration_s": round(duration_s, 1),
            "reconnects": self.reconnects,
            "timestamp_ms": "time_us // 1000 (heure d'événement Jetstream), pas l'horodatage Kafka",
            "partition_offset": "partition = null ; offset = rang du message dans le topic",
            "ingest_ts": "_ingest_ts = heure de la recapture, pas de la réception en direct",
            "skipped": self.skipped,
            "total_messages": sum(x["messages"] for x in topics), "topics": topics,
            "format": "une ligne JSON par message : topic, partition, offset, timestamp_ms, key, value"}
        with open(os.path.join(self.args.out, "manifest.json"), "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2, ensure_ascii=False)
        return manifest


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, help="début ISO 8601 (inclus), ex. 2026-11-30T17:00:00Z")
    ap.add_argument("--end", required=True, help="fin ISO 8601 (exclue)")
    ap.add_argument("--url", default=os.environ.get("JETSTREAM_URL",
                                                    "wss://jetstream2.us-east.bsky.network/subscribe"))
    ap.add_argument("--collections", default=os.environ.get("JETSTREAM_COLLECTIONS", DEFAULT_COLLECTIONS))
    ap.add_argument("--source", default=os.environ.get("SOURCE_NAME", "jetstream2.us-east"))
    ap.add_argument("--out", default="data/sample")
    ap.add_argument("--level", type=int, default=19, help="niveau zstd (1-22)")
    ap.add_argument("--max-part-mb", type=float, default=45)
    ap.add_argument("--margin-s", type=float, default=10,
                    help="arrêt au premier événement >= fin + marge (time_us quasi monotone)")
    args = ap.parse_args()
    if os.path.exists(os.path.join(args.out, "manifest.json")):
        sys.exit(f"{args.out}/manifest.json existe déjà : choisir un autre --out (rien n'est écrasé)")
    cap, t0 = Capture(args), time.time()
    try:
        asyncio.run(cap.run())
    except KeyboardInterrupt:
        print("interrompu : manifeste écrit pour la partie capturée", flush=True)
    m = cap.finish(time.time() - t0)
    print(json.dumps({k: m[k] for k in ("window_start", "window_end", "complete", "total_messages",
                                         "capture_duration_s")}))


if __name__ == "__main__":
    main()
