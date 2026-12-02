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
python scripts/init_env.py                     # crée .env, génère PSEUDO_HMAC_KEY et METASTORE_DB_PASSWORD
python scripts/init_env.py --hmac-key <clé>    # variante : reprendre la clé partagée de l'équipe
```

Le script copie `.env.example` vers `.env` et remplace les deux `change-me`. Il ne
touche jamais un secret déjà défini.

- `PSEUDO_HMAC_KEY` : clé de pseudonymisation. Sur un PC qui repart de zéro, une clé
  neuve suffit. Pour comparer des tables Silver/Gold entre machines, toute l'équipe
  doit avoir la même clé, transmise hors de Git (voir
  [`pseudonymisation.md`](docs/volet1/pseudonymisation.md)).
- `METASTORE_DB_PASSWORD` : mot de passe de la base du metastore.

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

### 2 bis. Facultatif : récupérer jusqu'à ~30 h d'historique sur un PC neuf

Sans curseur enregistré, le producteur démarre au temps réel. Jetstream conserve environ
36 h d'historique. **Avant le tout premier démarrage du producteur**, on peut écrire un
curseur dans le passé : le producteur rattrape alors depuis ce point.

```bash
docker compose build producer
docker compose run --rm --no-deps --entrypoint python producer -c "import json,time; json.dump({'time_us': int((time.time()-30*3600)*1e6)}, open('/state/cursor.json','w'))"
docker compose up -d
```

- Testé le 02/12/2026 : le fichier écrit est relu par `CursorStore.load()`.
- La reprise depuis un curseur ancien est le mécanisme normal après une coupure (19 h
  rattrapées le 02/12).
- **Coûts** :
  - le rattrapage tourne à environ 3 fois le temps réel, donc environ 10 h pour 30 h ;
  - environ 30 Go de disque par jour de données (voir `docs/volet1/volumetrie.md`).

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

`data/sample/` contient une heure réelle de messages (30/11/2026, 17:00-18:00 UTC ;
voir `manifest.json`). Premier export depuis Kafka : 1 540 952 messages, 189 Mo zstd.
Recapture Jetstream du 01/12 (fenêtre filtrée sur `time_us`) : 1 534 917 messages,
190 Mo, 0 doublon, aucune minute vide, 26 reconnexions reprises au curseur.
**Il n'est pas versionné dans Git** (données personnelles réelles). Pour l'obtenir sur
un nouveau PC :

- **recapture depuis Jetstream** (sans Kafka), tant que la fenêtre est dans
  l'historique rejouable de Jetstream (~36 h) :
  `.venv/Scripts/python scripts/capture_sample.py --start 2026-11-30T17:00:00Z --end 2026-11-30T18:00:00Z`.
  Au-delà, capturer une heure plus récente avec les mêmes options ;
- **export depuis Kafka** avec `scripts/export_sample.py` tant que les messages y
  sont (rétention 7 jours).

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # (Linux/macOS : .venv/bin/pip)
docker compose stop producer
.venv/Scripts/python scripts/replay_sample.py                # aussi vite que possible
.venv/Scripts/python scripts/replay_sample.py --speed 10     # 10x le temps réel
```

### 6. Tests

```bash
.venv/Scripts/python -m pytest                               # 31 tests hors Spark (routage, curseur, pseudonymisation, échantillon)
docker compose exec spark-master bin/test-spark              # 11 tests Spark (transformations, GX, jointure, suppressions)
```

### Arrêt

```bash
docker compose exec spark-master bin/stream stop pipeline    # facultatif (arrêt propre)
docker compose stop                                          # les volumes (Kafka, lakehouse, metastore) sont conservés
```

Documentation détaillée : [`docs/volet1/`](docs/volet1/README.md).
