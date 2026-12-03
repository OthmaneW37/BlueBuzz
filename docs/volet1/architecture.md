# Volet 1 : architecture des flux

Architecture **Kappa** : un seul journal (Kafka) fait foi. Toute la donnée en aval
(Bronze, Silver, et la Gold du volet 2) se recalcule en relisant ce journal. Le
stockage suit le modèle **médaillon** sur Delta Lake.

## Vue d'ensemble

```mermaid
flowchart LR
    JS["Jetstream v1<br/>jetstream2.us-east.bsky.network<br/>(WebSocket, JSON)"]
    subgraph ING["Ingestion (conteneur producer)"]
        P["ingestion/producer.py<br/>routage + curseur sans trou<br/>/metrics :9108"]
        CUR[("volume producer-state<br/>cursor.json")]
    end
    subgraph K["Kafka 3.8.0 (KRaft, 1 broker, rétention 24 h)"]
        T1["bsky.posts"]; T2["bsky.likes"]; T3["bsky.reposts"]
        T4["bsky.follows"]; T5["bsky.deletes"]; DLQ["bsky.dlq"]
    end
    subgraph SP["Spark 3.5.10 standalone + Delta 3.3.3 (volume bluebuzz_lakehouse → /lakehouse)"]
        B["bronze.events<br/>brut intact, ajout seul"]
        S["silver.posts / likes / reposts / follows / deletes<br/>typé, dédoublonné, pseudonymisé"]
        Q["quarantine.*<br/>lignes rejetées + raisons"]
        QM["quality.batches / rejections / gx_results<br/>quality.table_validations / delete_propagation"]
        S2["silver_v2.* (rejeu Kappa)"]
    end
    MS[("metastore-db<br/>Postgres 18.6<br/>metastore Hive 2.3")]
    G["volet 2 : gold.*"]

    JS -->|"wantedCollections<br/>cursor=time_us"| P
    P <--> CUR
    P -->|"acks=all, idempotence, zstd<br/>clé = did"| T1 & T2 & T3 & T4 & T5
    P -->|"invalides / non routables"| DLQ
    T1 & T2 & T3 & T4 & T5 -->|"Structured Streaming<br/>checkpoint + Delta (exactement une fois)"| B
    B -->|"flux Delta<br/>watermark + GX dans foreachBatch"| S
    B --> Q
    B --> QM
    S -. "propagate-deletes (MERGE … DELETE)" .-> S
    T1 & T2 & T3 & T4 & T5 -. "replay --version v2 (startingTimestamp)" .-> S2
    SP --- MS
    S --> G
```

## Flux Silver (un micro-lot)

```mermaid
flowchart TD
    A["flux Delta bronze.events<br/>maxBytesPerTrigger 64 Mo"] --> D["dropDuplicatesWithinWatermark<br/>clé (did, collection, rkey, opération, rev)<br/>watermark 15 min sur bronze_ts, état RocksDB"]
    D --> FB["foreachBatch (lot n)"]
    FB --> E1["par entité : from_json (schéma explicite)<br/>typage, champs de nettoyage"]
    E1 --> E2["dédoublonnage dans le lot"]
    E2 --> E3["règles qualité : expression Spark par ligne<br/>+ suite GX 1.25 sur le même lot<br/>(comptes comparés : consistent)"]
    E3 -->|"rejection_reasons = []"| V["pseudonymisation HMAC-SHA256<br/>→ silver.&lt;entité&gt;"]
    E3 -->|"rejection_reasons ≠ []"| QQ["quarantine.&lt;entité&gt;"]
    E3 --> M["quality.batches / rejections / gx_results"]
    V & QQ & M --> TX["écritures Delta idempotentes<br/>txnAppId = version:table, txnVersion = n"]
```

## Composants et ports

| Service | Image | Rôle | Ports hôte |
|---|---|---|---|
| `kafka` | `apache/kafka:3.8.0` | journal Kappa, KRaft, 3 partitions par topic, rétention 24 h, rotation des segments 6 h | 9092 (`localhost:9092`) ; interne `kafka:29092` |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | consultation des topics | 8080 |
| `producer` | `bluebuzz/producer:1.1.0` (`python:3.13.5-slim-bookworm`) | Jetstream → Kafka (échantillonnage `SAMPLE_PCT`, capture bornée `CAPTURE_HOURS`) | 9108 (`/metrics`) |
| `metastore-db` | `postgres:18.6-alpine` | base du metastore Hive (catalogue Spark persistant) | aucun |
| `spark-master` | `bluebuzz/spark:3.5.10-delta3.3.3` | master standalone + drivers des jobs | 8081 (UI master), 4040-4042 (UI des applis) |
| `spark-worker` | même image | exécuteurs | 8082 (UI worker) |

Le réseau Docker commun s'appelle `bluebuzz`. Le volume `bluebuzz_lakehouse` est monté
sur `/lakehouse` dans les conteneurs Spark ; le code du dépôt est monté sur `/app`.

## Arborescence du lakehouse (`/lakehouse`)

```
/lakehouse
├── bronze/events/                 bronze.events      (partition ingest_date)
├── silver/{posts,likes,reposts,follows,deletes}/      (partition event_date)
├── quarantine/{posts,…}/          quarantine.*       (partition event_date)
├── quality/{batches,rejections,gx_results,table_validations,delete_propagation}/
├── quality/gx/                    contexte GX « file » + Data Docs (validate-silver)
├── v2/{silver,quarantine,quality}/…   sorties du rejeu (silver_v2.*, quarantine_v2.*, quality_v2.*)
├── checkpoints/{bronze,silver_v1,replay_v2_<horodatage>}/
├── warehouse/                     warehouse du metastore (tables managées éventuelles)
├── logs/                          logs des jobs de streaming (bin/stream)
└── gold/                          réservé au volet 2
```
