# Volet 1 : ingestion Jetstream → Kafka

Code : `ingestion/producer.py` (boucle), `ingestion/routing.py` (routage, fonctions
pures), `ingestion/cursor.py` (curseur sans trou). Conteneur `producer`.

## Source : Jetstream v1

`wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=…`

Comportement vérifié **par l'expérience** le 30/11/2026 (script de sonde, voir
historique Git). La documentation officielle (bsky.network/docs/jetstream) décrit surtout
Jetstream v2.

| Point | Constat |
|---|---|
| Paramètre `cursor` | accepte un `time_us` (µs epoch) ; reprise vérifiée à −5 min, −1 h et −30 h (la doc v2 annonce une fenêtre de 36 h pour les instances hébergées par Bluesky) |
| Inclusivité | **inclusif** : `cursor = time_us` d'un événement renvoie ce même événement (d'où des doublons à chaque reprise, gérés par Silver) |
| Curseur dans le futur | flux en direct |
| Champ `cursor` des messages | numéro de séquence, aussi accepté comme curseur |
| Filtre de collection | ne filtre que les `commit` : `identity` et `account` arrivent quand même (ignorés et comptés) |
| Suppressions | `operation = delete`, sans `record` ni `cid` |

## Routage

| Condition | Topic |
|---|---|
| `kind = commit`, `operation ∈ {create, update}`, collection post/like/repost/follow | `bsky.posts`, `bsky.likes`, `bsky.reposts`, `bsky.follows` |
| `kind = commit`, `operation = delete` (collections suivies) | `bsky.deletes` |
| `kind ∈ {identity, account, sync}` | ignoré (métrique `skipped_total{reason=kind_*}`) |
| JSON invalide, `did`/`time_us`/`rkey`/`record` manquant, opération ou collection inconnue | `bsky.dlq` : `{"reason", "raw", "_ingest_ts", "_source"}` |
| post hors `LANG_FILTER` (optionnel) | ignoré (`skipped_total{reason=lang_filtered}`) |

Clé Kafka : `did`. Valeur : le **JSON reçu, octet pour octet**, auquel on ajoute
`"_ingest_ts": <secondes epoch float>, "_source": "<instance>"` avant l'accolade finale,
sans ré-encodage. En-tête Kafka `bsky-is-reply: 1` sur les posts qui ont un
`record.reply.parent.uri` (1 046 réponses sur 2 266 posts, soit 46 %, lors du premier
test de 50 s ; taux mesuré sur Silver : voir `volumetrie.md`).

## Fiabilité

- **Producteur Kafka** : `acks=all`, `enable.idempotence=true`, `compression.type=zstd`,
  `linger.ms=50`, callback de livraison, `flush` sur SIGTERM/SIGINT. Testé : `docker
  compose stop producer` donne `unflushed: 0` et le curseur est enregistré.
- **Curseur sans trou** : on n'enregistre (toutes les 2 s, écriture atomique dans
  `/state/cursor.json`, volume `producer-state`) que le `time_us` d'un événement dont
  **tous les prédécesseurs** ont été acquittés par Kafka. En cas d'échec de livraison,
  le curseur est figé et le producteur se reconnecte depuis le dernier point sûr.
- **Reprise** : `cursor = dernier sûr − CURSOR_REWIND_S` (1 s par défaut).
  - Vérifié après un arrêt brutal (processus tué sans flush) : 574 likes en double
    autour du point de reprise, aucun trou.
  - Vérifié en conditions réelles après deux coupures : une coupure réseau d'environ
    2 h (30/11, 18:10-20:00 UTC) et un arrêt de la machine pendant la nuit (≈ 10 h).
    Les deux fois, le producteur a rattrapé depuis son curseur, avec des pointes au-delà
    de 5 000 évt/s.
- **Reconnexion** : en cas d'erreur, attente exponentielle de 1 à 60 s. Les pings
  WebSocket (20 s, timeout 30 s) détectent les connexions mortes (`keepalive ping
  timeout` observé et rattrapé automatiquement).
- **Topics** créés au démarrage s'ils manquent (3 partitions, facteur de réplication 1).

## Configuration (variables d'environnement, voir `.env.example`)

`JETSTREAM_URL`, `JETSTREAM_COLLECTIONS`, `KAFKA_BOOTSTRAP_SERVERS`, `LANG_FILTER`,
`CURSOR_FILE`, `CURSOR_REWIND_S`, `CURSOR_SAVE_EVERY_S`, `METRICS_PORT`, `SOURCE_NAME`,
`TOPIC_PARTITIONS`, `STATS_EVERY_S`, `LOG_LEVEL`.

## Métriques `/metrics` (format Prometheus, `http://localhost:9108/metrics`)

| Métrique | Type | Sens |
|---|---|---|
| `bluebuzz_producer_events_total{topic}` | counter | événements produits |
| `bluebuzz_producer_bytes_total{topic}` | counter | octets (non compressés) produits |
| `bluebuzz_producer_delivered_total{topic}` | counter | livraisons acquittées par Kafka |
| `bluebuzz_producer_replies_total` | counter | posts réponses |
| `bluebuzz_producer_skipped_total{reason}` | counter | ignorés (identity, account, filtre de langue) |
| `bluebuzz_producer_dlq_total{reason}` | counter | envoyés en DLQ |
| `bluebuzz_producer_errors_total{type}` | counter | erreurs (livraison, file pleine, réseau…) |
| `bluebuzz_producer_reconnects_total` | counter | reconnexions WebSocket |
| `bluebuzz_producer_lag_seconds` | gauge | `now − time_us` du dernier événement reçu |
| `bluebuzz_producer_events_per_second{topic}` | gauge | débit sur la dernière fenêtre (`STATS_EVERY_S`) |
| `bluebuzz_producer_safe_cursor_seconds` | gauge | dernier curseur persisté |
| `bluebuzz_producer_inflight_messages` | gauge | messages en attente d'acquittement |

Le serveur Prometheus et Grafana relèvent du volet 3. Ce volet n'expose que l'endpoint.

## Logs

Une ligne JSON par événement de log (`docker logs producer`) : démarrage, connexion
(URL et curseur), débit toutes les 30 s (`rates`, `total`, `lag_s`, `inflight`),
déconnexions avec erreur et délai de reprise, arrêt (`unflushed`, `cursor`).
