"""Jetstream (Bluesky) -> Kafka, version durcie (volet 1).

Configuration par variables d'environnement (voir .env.example) :
    JETSTREAM_URL            wss://jetstream2.us-east.bsky.network/subscribe
    JETSTREAM_COLLECTIONS    liste séparée par des virgules
    KAFKA_BOOTSTRAP_SERVERS  kafka:29092 (conteneur) | localhost:9092 (hôte)
    LANG_FILTER              ex. "fr,en" (vide = pas de filtre ; posts seulement)
    SAMPLE_PCT               % de comptes gardés (100 = tout ; 10 = mode académique), voir routing
    CAPTURE_HOURS            heures d'événements à ingérer puis repos (vide = en continu)
    CURSOR_FILE              /state/cursor.json
    CAPTURE_FILE             /state/capture.json (fin de la fenêtre de capture)
    CURSOR_REWIND_S          recul à la reprise (s), défaut 1
    METRICS_PORT             9108
    SOURCE_NAME              jetstream2.us-east
    LOG_LEVEL                INFO

Lancement : python -m ingestion.producer  (ou conteneur ``producer``)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
from urllib.parse import urlencode

import websockets
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import Counter, Gauge, start_http_server

from ingestion.capture import CaptureWindow
from ingestion.cursor import CursorStore, DeliveryTracker
from ingestion.routing import (ALL_TOPICS, DLQ_TOPIC, INVALID, ROUTED,
                               dlq_envelope, enrich, route)

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
ENV = os.environ.get
JETSTREAM_URL = ENV("JETSTREAM_URL", "wss://jetstream2.us-east.bsky.network/subscribe")
COLLECTIONS = [c.strip() for c in ENV(
    "JETSTREAM_COLLECTIONS",
    "app.bsky.feed.post,app.bsky.feed.like,app.bsky.feed.repost,app.bsky.graph.follow",
).split(",") if c.strip()]
BOOTSTRAP = ENV("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
LANG_FILTER = frozenset(l.strip() for l in ENV("LANG_FILTER", "").split(",") if l.strip()) or None
SAMPLE_PCT = float(ENV("SAMPLE_PCT", "") or 100)
CAPTURE_HOURS = float(ENV("CAPTURE_HOURS", "") or 0) or None
CURSOR_FILE = ENV("CURSOR_FILE", "state/cursor.json")
CAPTURE_FILE = ENV("CAPTURE_FILE", os.path.join(os.path.dirname(CURSOR_FILE) or ".", "capture.json"))
CURSOR_REWIND_US = int(float(ENV("CURSOR_REWIND_S", "1")) * 1_000_000)
CURSOR_SAVE_EVERY_S = float(ENV("CURSOR_SAVE_EVERY_S", "2"))
METRICS_PORT = int(ENV("METRICS_PORT", "9108"))
SOURCE = ENV("SOURCE_NAME", "jetstream2.us-east")
TOPIC_PARTITIONS = int(ENV("TOPIC_PARTITIONS", "3"))
STATS_EVERY_S = float(ENV("STATS_EVERY_S", "30"))

# --------------------------------------------------------------------------- #
# Logs structurés (JSON, une ligne par événement de log)
# --------------------------------------------------------------------------- #
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {"ts": round(record.created, 3), "level": record.levelname,
                   "logger": record.name, "msg": record.getMessage()}
        payload.update(getattr(record, "extra_fields", {}))
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


log = logging.getLogger("producer")


def jlog(level: int, msg: str, **fields) -> None:
    log.log(level, msg, extra={"extra_fields": fields})


# --------------------------------------------------------------------------- #
# Métriques Prometheus (endpoint /metrics ; serveur Prometheus = volet 3)
# --------------------------------------------------------------------------- #
M_EVENTS = Counter("bluebuzz_producer_events_total", "Événements produits vers Kafka", ["topic"])
M_BYTES = Counter("bluebuzz_producer_bytes_total", "Octets (valeur non compressée) produits", ["topic"])
M_REPLIES = Counter("bluebuzz_producer_replies_total", "Posts identifiés comme réponses (record.reply)")
M_SKIPPED = Counter("bluebuzz_producer_skipped_total", "Messages ignorés", ["reason"])
M_DLQ = Counter("bluebuzz_producer_dlq_total", "Messages envoyés en DLQ", ["reason"])
M_ERRORS = Counter("bluebuzz_producer_errors_total", "Erreurs", ["type"])
M_DELIVERED = Counter("bluebuzz_producer_delivered_total", "Livraisons Kafka acquittées", ["topic"])
M_RECONNECTS = Counter("bluebuzz_producer_reconnects_total", "Reconnexions WebSocket")
M_LAG = Gauge("bluebuzz_producer_lag_seconds", "Retard : now - time_us du dernier événement reçu")
M_LAST_TIME = Gauge("bluebuzz_producer_last_event_time_seconds", "time_us du dernier événement reçu (s)")
M_SAFE_CURSOR = Gauge("bluebuzz_producer_safe_cursor_seconds", "Dernier curseur persisté (s)")
M_INFLIGHT = Gauge("bluebuzz_producer_inflight_messages", "Messages en attente d'acquittement")
M_RATE = Gauge("bluebuzz_producer_events_per_second", "Débit moyen sur la dernière fenêtre", ["topic"])


# --------------------------------------------------------------------------- #
class Ingestor:
    def __init__(self) -> None:
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "bluebuzz-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 50,
            "batch.size": 262144,
            "delivery.timeout.ms": 120000,
            "queue.buffering.max.messages": 200000,
        })
        self.tracker = DeliveryTracker()
        self.store = CursorStore(CURSOR_FILE)
        self.capture = CaptureWindow(CAPTURE_FILE, CAPTURE_HOURS)
        self.capture_done = False
        self.stop = asyncio.Event()
        self.window_counts: dict[str, int] = {}
        self.window_start = time.time()
        self.last_lag = 0.0

    # ---- Kafka ------------------------------------------------------------ #
    def ensure_topics(self) -> None:
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        existing = set(admin.list_topics(timeout=15).topics)
        missing = [t for t in ALL_TOPICS if t not in existing]
        if not missing:
            return
        futures = admin.create_topics([NewTopic(t, TOPIC_PARTITIONS, 1) for t in missing])
        for t, f in futures.items():
            try:
                f.result()
                jlog(logging.INFO, "topic créé", topic=t)
            except KafkaException as e:  # déjà créé entre-temps : OK
                jlog(logging.WARNING, "création topic", topic=t, error=str(e))

    def _on_delivery(self, seq: int | None, topic: str):
        def cb(err, msg):
            if err is not None:
                M_ERRORS.labels("delivery").inc()
                jlog(logging.ERROR, "échec de livraison", topic=topic, error=str(err))
            else:
                M_DELIVERED.labels(topic).inc()
            if seq is not None:
                self.tracker.ack(seq, err is None)
        return cb

    def _produce(self, topic: str, key: str | None, value: str, seq: int | None,
                 headers: list | None = None) -> None:
        while True:
            try:
                self.producer.produce(topic, key=key, value=value.encode("utf-8"),
                                      headers=headers, on_delivery=self._on_delivery(seq, topic))
                return
            except BufferError:  # file locale pleine : on laisse librdkafka évacuer
                M_ERRORS.labels("buffer_full").inc()
                self.producer.poll(0.5)

    # ---- Traitement d'un message ----------------------------------------- #
    def handle(self, raw: str) -> None:
        now = time.time()
        d = route(raw, LANG_FILTER, SAMPLE_PCT)
        evt = d.event or {}
        t_us = evt.get("time_us")
        if isinstance(t_us, int):
            if self.capture.reached(t_us):      # fin de la fenêtre : rien au-delà
                self.capture_done = True
                return
            self.last_lag = max(0.0, now - t_us / 1e6)
            M_LAG.set(self.last_lag)
            M_LAST_TIME.set(t_us / 1e6)

        if d.status == ROUTED:
            value = enrich(raw, now, SOURCE)
            seq = self.tracker.register(t_us)
            headers = [("bsky-is-reply", b"1")] if d.is_reply else None
            self._produce(d.topic, evt["did"], value, seq, headers)
            M_EVENTS.labels(d.topic).inc()
            M_BYTES.labels(d.topic).inc(len(value.encode("utf-8")))
            if d.is_reply:
                M_REPLIES.inc()
            self.window_counts[d.topic] = self.window_counts.get(d.topic, 0) + 1
        elif d.status == INVALID:
            M_DLQ.labels(d.reason).inc()
            # La DLQ n'entre pas dans le calcul du curseur : un message invalide
            # rejoué donnerait la même décision.
            self._produce(DLQ_TOPIC, evt.get("did") if isinstance(evt.get("did"), str) else None,
                          dlq_envelope(raw, d.reason, now, SOURCE), None)
        else:
            M_SKIPPED.labels(d.reason).inc()
        self.producer.poll(0)

    # ---- Boucles ---------------------------------------------------------- #
    def subscribe_url(self, cursor: int | None) -> str:
        params = [("wantedCollections", c) for c in COLLECTIONS]
        if cursor is not None:
            params.append(("cursor", str(max(0, cursor - CURSOR_REWIND_US))))
        return f"{JETSTREAM_URL}?{urlencode(params)}"

    async def periodic(self) -> None:
        last_saved = None
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=CURSOR_SAVE_EVERY_S)
            except asyncio.TimeoutError:
                pass
            self.producer.poll(0)
            M_INFLIGHT.set(self.tracker.inflight)
            safe = self.tracker.safe_time_us
            if safe is not None and safe != last_saved:
                self.store.save(safe)
                last_saved = safe
                M_SAFE_CURSOR.set(safe / 1e6)
            el = time.time() - self.window_start
            if el >= STATS_EVERY_S:
                rates = {k: round(v / el, 1) for k, v in self.window_counts.items()}
                for k, v in rates.items():
                    M_RATE.labels(k).set(v)
                jlog(logging.INFO, "débit", rates=rates, total=round(sum(rates.values()), 1),
                     lag_s=round(self.last_lag, 2), inflight=self.tracker.inflight)
                self.window_counts.clear()
                self.window_start = time.time()

    async def consume(self) -> None:
        backoff = 1.0
        first = True
        while not self.stop.is_set():
            cursor = self.tracker.safe_time_us or self.store.load()
            url = self.subscribe_url(cursor)
            if not first:
                M_RECONNECTS.inc()
            first = False
            jlog(logging.INFO, "connexion Jetstream", url=url, cursor=cursor)
            try:
                async with websockets.connect(url, max_size=2**22, ping_interval=20,
                                              ping_timeout=30, open_timeout=30) as ws:
                    backoff = 1.0
                    if self.tracker.failed:
                        # Les messages en échec ne seront jamais acquittés : on
                        # repart du curseur sûr (antérieur à l'échec) et on les renvoie.
                        self.tracker.reset()
                    async for raw in ws:
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        self.handle(raw)
                        if self.tracker.failed:
                            raise RuntimeError("échec de livraison Kafka : reprise au curseur sûr")
                        if self.stop.is_set() or self.capture_done:
                            break
                if self.capture_done:
                    self.producer.flush(30)
                    jlog(logging.INFO, "capture terminée : producteur au repos",
                         capture_hours=CAPTURE_HOURS, end_us=self.capture.end_us,
                         cursor=self.tracker.safe_time_us)
                    await self.stop.wait()
                    return
            except asyncio.CancelledError:
                raise
            except Exception as e:  # réseau, Kafka, etc. : on reprend au curseur sûr
                M_ERRORS.labels(type(e).__name__).inc()
                jlog(logging.WARNING, "déconnecté", error=repr(e), retry_in_s=backoff)
                self.producer.flush(30)
                try:
                    await asyncio.wait_for(self.stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, 60.0)

    def shutdown(self) -> None:
        jlog(logging.INFO, "arrêt demandé : flush Kafka")
        self.stop.set()

    async def run(self) -> None:
        self.ensure_topics()
        end = self.capture.init(self.store.load() or int(time.time() * 1e6))
        if end is not None:
            jlog(logging.INFO, "capture bornée", capture_hours=CAPTURE_HOURS, end_us=end)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.shutdown)
            except (NotImplementedError, RuntimeError):  # Windows
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(self.shutdown))
        consumer = asyncio.create_task(self.consume())
        ticker = asyncio.create_task(self.periodic())
        await self.stop.wait()
        consumer.cancel()
        try:
            await consumer
        except asyncio.CancelledError:
            pass
        remaining = self.producer.flush(30)
        await ticker
        if self.tracker.safe_time_us is not None:
            self.store.save(self.tracker.safe_time_us)
        jlog(logging.INFO, "arrêté", unflushed=remaining, cursor=self.tracker.safe_time_us)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):  # console Windows : forcer l'UTF-8
        sys.stdout.reconfigure(encoding="utf-8")
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=ENV("LOG_LEVEL", "INFO"), handlers=[handler])
    start_http_server(METRICS_PORT)
    jlog(logging.INFO, "démarrage", bootstrap=BOOTSTRAP, collections=COLLECTIONS,
         lang_filter=sorted(LANG_FILTER) if LANG_FILTER else None, sample_pct=SAMPLE_PCT,
         capture_hours=CAPTURE_HOURS, metrics_port=METRICS_PORT,
         cursor_file=CURSOR_FILE)
    asyncio.run(Ingestor().run())


if __name__ == "__main__":
    main()
