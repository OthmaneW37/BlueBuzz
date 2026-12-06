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
| 3 | Siham | Airflow, Superset, Grafana/Prometheus, OpenMetadata, RGPD | (passation écrite en fin de volet 2) |

## Volets 2 et 3 : démarrer depuis le jeu de données (sans ingestion)

Le volet 1 fournit une **archive** des tables Silver, déjà nettoyées et pseudonymisées.
On n'a donc pas à relancer Jetstream → Kafka → Bronze → Silver. Elle est transmise
**hors de Git** (Drive, clé USB…), car elle contient des données personnelles
pseudonymisées (textes des posts) : elle reste dans l'équipe.

| Archive | Contenu | Taille |
|---|---|---|
| `bluebuzz-silver-20261202-12h-10pct.tar.gz` (volet 1 → volet 2) | `silver.*`, `quarantine.*`, `quality.*`. Événements du 02/12/2026 de 04:00 à 16:00 UTC, 10 % des comptes : 160 029 posts, 898 695 likes, 144 670 reposts, 73 172 follows, 46 432 deletes | 365 Mo |

```bash
git clone https://github.com/OthmaneW37/BlueBuzz && cd BlueBuzz
python scripts/init_env.py                    # .env + secrets (variante : --hmac-key <clé de l'équipe>)
# dans .env : AUTOSTART_STREAMS=              (vide : pas de pipeline d'ingestion)
docker compose build spark-master             # image bluebuzz/spark (~10 min la 1re fois)
docker compose up -d spark-master spark-worker   # + kafka et metastore-db ; PAS le producteur
# copier l'archive dans data/datasets/ (dossier ignoré par Git), puis :
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-import data/datasets/bluebuzz-silver-20261202-12h-10pct.tar.gz
docker compose exec -e SPARK_MODE=local spark-master bin/job sql "SELECT count(*) FROM silver.posts"   # 160029
```

- L'import restaure chaque table à son emplacement normal (`/lakehouse/silver/posts`…)
  et l'enregistre dans le metastore : `spark.table("silver.posts")` fonctionne comme
  si la chaîne avait tourné. L'import refuse d'écraser une table existante ; si elle
  existe mais est vide, il faut ajouter `--replace-empty`.
- **Clé HMAC** : elle n'est pas nécessaire pour travailler sur le jeu importé. Il faut
  la clé de l'équipe seulement pour y **ajouter** des données ingérées localement.
  L'import indique `same_hmac_key` (comparaison d'une empreinte, la clé n'est pas
  dans l'archive).
- **Transmettre au volet suivant** (volet 2 → volet 3) : on ré-exporte ce qui a été
  importé, plus ses propres tables :
  `bin/job dataset-export --name bluebuzz-volet2 --include 'gold.*'`, ce qui écrit
  `data/datasets/bluebuzz-volet2.tar.gz`. Sans `--from/--until` ni `--sample-pct`,
  rien n'est refiltré.
- Fonctionnement, échantillonnage et limites :
  [`docs/volet1/jeu_de_donnees.md`](docs/volet1/jeu_de_donnees.md).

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
- **Taille du jeu de données (mode académique, par défaut)** : `SAMPLE_PCT=10` (10 % des
  comptes, avec tous les likes et reposts reçus par leurs posts) et `CAPTURE_HOURS=12`
  (12 h d'événements, puis le producteur se met au repos : « capture terminée » dans
  `docker logs producer`). Soit environ 200 000 posts, 1,2 M likes et **≈ 1,7 Go** au
  total. Tout le réseau en continu (`SAMPLE_PCT=100`, `CAPTURE_HOURS=` vide) écrit
  ≈ 28 Go par jour : à éviter sur un portable. Détails :
  [`exploitation.md`](docs/volet1/exploitation.md#taille-du-jeu-de-données-mode-académique).
- **Bronze et Silver** démarrent automatiquement environ 45 s après `spark-master`
  (`AUTOSTART_STREAMS=pipeline`). État : `docker compose exec spark-master bin/stream status`.
  UI Spark : http://localhost:8081 (master) et http://localhost:4040 (application).

### 2 bis. Conseillé sur un PC neuf : capturer 12 h d'historique sans attendre 12 h

Sans curseur enregistré, le producteur démarre au temps réel : la capture de 12 h prend
alors 12 h. Jetstream conserve environ 36 h d'historique. **Avant le tout premier
démarrage du producteur**, on peut écrire un curseur 13 h dans le passé : le producteur
capture alors une fenêtre de 12 h **déjà écoulée**, à la vitesse du rattrapage, puis se
met au repos.

```bash
docker compose build producer
docker compose run --rm --no-deps --entrypoint python producer -c "import json,time; json.dump({'time_us': int((time.time()-13*3600)*1e6)}, open('/state/cursor.json','w'))"
docker compose up -d
```

- Testé le 02/12/2026 : le fichier écrit est relu par `CursorStore.load()`. La fin de
  fenêtre de capture part de ce curseur.
- Durée : elle dépend du débit servi par Jetstream (11 000 à 14 000 évt/s mesurés le
  03/12, 700 à 4 500 le 02/12), soit de 20 min à quelques heures pour 12 h.
- Garder `CAPTURE_HOURS` inférieur à environ 30 h (historique de Jetstream).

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
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-export --name <nom> \
  --from 2026-12-02T04:00:00Z --until 2026-12-02T16:00:00Z --sample-pct 10   # archive transmissible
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
  sont (rétention 24 h).

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # (Linux/macOS : .venv/bin/pip)
docker compose stop producer
.venv/Scripts/python scripts/replay_sample.py                # aussi vite que possible
.venv/Scripts/python scripts/replay_sample.py --speed 10     # 10x le temps réel
```

### 6. Tests

```bash
.venv/Scripts/python -m pytest                               # 34 tests hors Spark (routage, échantillonnage, capture, curseur, pseudonymisation, échantillon)
docker compose exec spark-master bin/test-spark              # 15 tests Spark (transformations, GX, jointure, suppressions, rattrapage, backfill, export/import du jeu)
```

### Arrêt

```bash
docker compose exec spark-master bin/stream stop pipeline    # facultatif (arrêt propre)
docker compose stop                                          # les volumes (Kafka, lakehouse, metastore) sont conservés
```

Documentation détaillée : [`docs/volet1/`](docs/volet1/README.md).
