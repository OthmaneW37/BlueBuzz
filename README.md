# BlueBuzz : détection précoce de la viralité des posts Bluesky

Projet « Processus décisionnel Big Data » (trinôme).
Question ML : *à partir des 10 premières minutes d'engagement, un post sera-t-il dans le
top 1 % d'engagement à H+1 ?*

Architecture **Kappa** (un journal Kafka unique ; on retraite en rejouant Kafka) et
**médaillon** Bronze → Silver → Gold sur **Delta Lake**.

| Volet | Responsable | Contenu | Documentation |
|---|---|---|---|
| 1 | Othmane | ingestion Jetstream → Kafka, Bronze, Silver, qualité (GX), pseudonymisation, rejeu Kappa | [`docs/volet1/`](docs/volet1/README.md) |
| 2 | Ramzi | Gold, cube Spark SQL, features, MLlib, MLflow | [`docs/handoff/PROMPT_VOLET2_RAMZI.md`](docs/handoff/PROMPT_VOLET2_RAMZI.md) |
| 3 | Siham | Airflow, Superset, Grafana/Prometheus, OpenMetadata, RGPD | (prompt écrit en fin de volet 2) |

## Volet 1 : démarrage

Prérequis : Docker Desktop (VM ≥ 8 Go de RAM conseillés ; la stack du volet 1 en
demande environ 7,5 Go au maximum), Git, Python 3.13 (seulement pour les outils côté
hôte et les tests hors Spark). Les commandes sont pour PowerShell ou Bash, depuis la
racine du dépôt.

### 1. Configuration

```bash
cp .env.example .env
```

Dans `.env`, remplacer les deux `change-me` :

- `PSEUDO_HMAC_KEY` : clé de pseudonymisation, **la même pour toute l'équipe** (à
  transmettre hors de Git). Pour en générer une :
  `python -c "import secrets; print(secrets.token_hex(32))"`.
- `METASTORE_DB_PASSWORD` : mot de passe de la base du metastore (au choix).

Les limites mémoire (`*_MEM_LIMIT`, `SPARK_*_MEMORY`) se règlent dans le même fichier.

### 2. Lancement de la stack

```bash
docker compose build                 # images bluebuzz/producer et bluebuzz/spark (~10 min la 1re fois)
docker compose up -d                 # kafka, kafka-ui, producer, metastore-db, spark-master, spark-worker
docker compose ps                    # kafka et metastore-db doivent être "healthy"
```

- Le **producteur** se connecte à Jetstream et écrit dans Kafka (`bsky.*`). Pour le
  vérifier : `curl http://localhost:9108/metrics` (`bluebuzz_producer_events_total`) ou
  kafka-ui sur http://localhost:8080.
- **Bronze et Silver** démarrent automatiquement environ 45 s après `spark-master`
  (`AUTOSTART_STREAMS=pipeline`). État : `docker compose exec spark-master bin/stream status`.
  UI Spark : http://localhost:8081 (master) et http://localhost:4040 (application).

### 3. Vérifier que les tables se remplissent

Le premier lot Silver est écrit 2 à 5 minutes après le démarrage.

```bash
docker compose exec spark-master tail -f /lakehouse/logs/pipeline.log      # lignes "batch N traité en …"
docker compose exec -e SPARK_MODE=local spark-master bin/job sql \
  "SELECT count(*) FROM bronze.events" \
  "SELECT count(*) FROM silver.posts" \
  "SELECT entity, sum(valid_rows), sum(quarantined_rows) FROM quality.batches GROUP BY entity"
docker compose exec spark-master bin/job bronze-check        # Bronze vs Kafka : ni trou ni doublon
docker compose exec spark-master bin/job reconcile           # Silver + quarantaine + doublons ≈ Bronze
```

Depuis une autre session Spark (volet 2) : `spark.table("silver.posts")` (catalogue
persistant). Le contrat des tables est dans
[`docs/volet1/contrat_silver.md`](docs/volet1/contrat_silver.md).

### 4. Tâches batch du volet 1 (à orchestrer par le volet 3)

```bash
docker compose exec spark-master bin/job validate-silver       # GX + Data Docs (/lakehouse/quality/gx)
docker compose exec spark-master bin/job propagate-deletes     # suppressions -> Silver
docker compose exec spark-master bin/job optimize              # OPTIMIZE + Z-ORDER
docker compose exec spark-master bin/job replay --version v2 --from 2026-11-30T17:00:00Z --until 2026-11-30T18:00:00Z
docker compose exec spark-master bin/job compare --a v1 --b v2
```

### 5. Plan B sans Jetstream : réinjecter l'échantillon

`data/sample/` contient une heure réelle de messages Kafka (30/11/2026,
17:00-18:00 UTC, 1 540 952 messages, 189 Mo zstd ; voir `manifest.json`).
**Il n'est pas versionné dans Git** (données personnelles réelles) : il se transmet à
part, ou se régénère avec `scripts/export_sample.py` tant que les messages sont dans Kafka.

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # (Linux/macOS : .venv/bin/pip)
docker compose stop producer
.venv/Scripts/python scripts/replay_sample.py                # aussi vite que possible
.venv/Scripts/python scripts/replay_sample.py --speed 10     # 10x le temps réel
```

### 6. Tests

```bash
.venv/Scripts/python -m pytest                               # 28 tests hors Spark (routage, curseur, pseudonymisation)
docker compose exec spark-master bin/test-spark              # 11 tests Spark (transformations, GX, jointure, suppressions)
```

### Arrêt

```bash
docker compose exec spark-master bin/stream stop pipeline    # facultatif (arrêt propre)
docker compose stop                                          # les volumes (Kafka, lakehouse, metastore) sont conservés
```

Documentation détaillée : [`docs/volet1/`](docs/volet1/README.md).
