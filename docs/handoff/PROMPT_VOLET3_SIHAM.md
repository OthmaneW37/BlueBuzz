# Passation : volet 3 de BlueBuzz (Siham)

Siham, tu prends en charge le **volet 3** du projet académique BlueBuzz (« Processus
décisionnel Big Data », trinôme). Les volets 1 (Othmane) et 2 (Ramzi) sont terminés et
vérifiés : tu disposes des tables Silver et Gold prêtes à l'emploi, du Spark Thrift Server
(JDBC), du serveur MLflow avec le modèle champion enregistré et des commandes CLI à
orchestrer.

**Lis d'abord, dans cet ordre :**
1. `README.md` (démarrage de la stack, import d'une archive de données) ;
2. `docs/volet1/contrat_silver.md` et `docs/volet1/exploitation.md` (commandes volet 1) ;
3. `docs/volet2/contrat_gold.md` (**ton contrat d'entrée Gold**) ;
4. `docs/volet2/definition_label.md`, `docs/volet2/cube_activity.md`,
   `docs/volet2/ml_evaluation.md` et `docs/volet2/predictions_streaming.md`.

---

## 1. État vérifié des volets 1 et 2

### Volet 1 (Othmane — ingestion, Silver, qualité, Kappa)
- Stack : Kafka 3.8.0 (KRaft), kafka-ui v0.7.2, producteur Jetstream Python (`ingestion/`),
  Spark 3.5.10 standalone, Delta Lake 3.3.3, metastore Hive 2.3 sur Postgres 18.6,
  Great Expectations 1.25.0.
- Jeu de référence : fenêtre `2026-12-02 04:00` → `16:00` UTC (12 h, 10 % des comptes),
  5 tables Silver pseudonymisées (HMAC-SHA256) + 5 tables quarantaine + 4 tables qualité.
- Rejeu Kappa démontré (`docs/volet1/kappa.md`).

### Volet 2 (Ramzi — Gold, cube, MLlib, MLflow, scoring streaming)
- **5 tables Gold** Delta externes sous `/lakehouse/gold/*`, enregistrées dans le metastore,
  **sans aucune colonne `text` brute** (minimisation RGPD) :
  - `gold.post_engagement` : 159 964 posts créés, 140 752 éligibles H+1, seuil P99 = 22,
    1 474 viraux (1,0472 %), 0 violation de monotonie.
  - `gold.ml_features` : 159 964 lignes, 31 variables numériques (0 valeur nulle) + 1
    catégorielle (`primary_lang`), strictement ≤ T+10 min, historique auteur causal.
  - `gold.fact_activity` : 14 350 lignes, 1 322 933 événements exactement réconciliés avec
    Silver (`post`, `like`, `repost`, `follow`, `delete`).
  - `gold.cube_activity` : 10 251 lignes (`CUBE` heure × langue × type, `ROLLUP` temps × type
    × langue, `ROLLUP` hashtags montants par heure).
  - `gold.predictions` : 156 419 prédictions produites en Structured Streaming (checkpoint
    `/lakehouse/checkpoints/gold_predictions`, `Delta MERGE` anti-doublons : 0 doublon,
    1 891 posts prédits viraux = 1,21 %).
- **MLflow 2.22.5** : service Docker `mlflow` (`http://localhost:5000`, stockage SQLite +
  artefacts sous `/lakehouse/mlflow`). Expérience `bluebuzz-virality-h1`, registre
  `bluebuzz-virality` (alias `champion` = version 2, `GBTClassifier`, `val_pr_auc = 0,8077`,
  `test_pr_auc = 0,8584`, `test_precision@100 = 0,99`, seuil `0,85`, rechargement vérifié).
- **Spark Thrift Server** : service Docker `spark-thrift` (`jdbc:hive2://spark-thrift:10000/gold`),
  démarré et vérifié par `beeline` sur `gold.fact_activity` et `gold.cube_activity`.

---

## 2. Comment récupérer les données sans rien recalculer

Deux archives te sont transmises **hors de Git** (à copier dans `data/datasets/`) :

1. **Lakehouse Silver + Gold + qualité** : `data/datasets/bluebuzz-volet2.tar.gz`
   (générée par `bin/job dataset-export --name bluebuzz-volet2 --include 'gold.*'`).
   Dans `.env`, laisse `AUTOSTART_STREAMS=` vide, lance les services de base puis importe :
   ```powershell
   docker compose up -d spark-master spark-worker spark-thrift mlflow
   docker compose exec -e SPARK_MODE=local spark-master \
     bin/job dataset-import data/datasets/bluebuzz-volet2.tar.gz
   ```
   Vérification immédiate :
   ```powershell
   docker compose exec spark-thrift /opt/spark/bin/beeline \
     -u "jdbc:hive2://127.0.0.1:10000/gold" -e "SHOW TABLES IN gold;"
   ```
2. **Registre et artefacts MLflow** : `data/datasets/bluebuzz-volet2-mlflow.tar.gz`
   (les modèles MLflow ne sont pas inclus dans `dataset-export`, ils vivent sous
   `/lakehouse/mlflow`). Restauration dans le volume `bluebuzz_lakehouse` :
   ```powershell
   docker compose exec spark-master tar -xzf /app/data/datasets/bluebuzz-volet2-mlflow.tar.gz -C /lakehouse
   docker compose restart mlflow
   ```
   Vérifier ensuite `http://localhost:5000` : l'expérience `bluebuzz-virality-h1` et le modèle
   enregistré `bluebuzz-virality` (alias `champion`, v2) doivent apparaître.

---

## 3. Commandes CLI à orchestrer (Airflow) et fréquences recommandées

Toutes les commandes batch se lancent via `spark-master` (avec `SPARK_MODE=local` si le
streaming tourne sur le worker, ou en standalone selon la RAM disponible) :

| Job | Commande (`docker compose exec ... spark-master ...`) | Fréquence conseillée | Volet |
|---|---|---|---|
| Propagation des suppressions | `bin/job propagate-deletes` | Horaire | 1 |
| Validation qualité GX batch | `bin/job validate-silver` | Quotidienne | 1 |
| Réconciliation Bronze/Silver | `bin/job reconcile --json` | Horaire / Quotidienne | 1 |
| Maintenance Delta (`OPTIMIZE`) | `bin/job optimize` | Quotidienne | 1 |
| Calcul `gold.post_engagement` | `bin/job gold-engagement` | Horaire ou Quotidienne | 2 |
| Calcul `gold.ml_features` | `bin/job gold-features` | Quotidienne (après `gold-engagement`) | 2 |
| Calcul cube `gold.fact_activity` + `cube_activity` | `bin/job gold-cube` | Horaire ou Quotidienne | 2 |
| Réentraînement MLlib + MLflow | `bin/job ml-train --weight-mode sqrt` | Quotidienne / Hebdomadaire | 2 |
| Rattrapage scoring `gold.predictions` | `bin/job gold-predict --available-now --clock wall` | Optionnel (si mode continu arrêté) | 2 |
| Purge RGPD (`VACUUM`) | À implémenter au volet 3 (rétention par couche) | Quotidienne / Hebdomadaire | 3 |

Jobs de streaming continu (lancés par `bin/stream start <job>` ou `AUTOSTART_STREAMS`) :
- `pipeline` (Bronze + Silver, volet 1) ;
- `gold-predict` (`bin/job gold-predict --clock wall --trigger "60 seconds"`, volet 2).

---

## 4. Ports et endpoints exposés

| Service | Port hôte | Port interne | Rôle / Endpoint |
|---|---:|---:|---|
| `kafka` | `9092` | `29092` | Broker Kafka KRaft |
| `kafka-ui` | `8080` | `8080` | UI inspection Kafka |
| `producer` | `9108` | `9108` | Métriques Prometheus `/metrics` (débit, reconnexions, curseur) |
| `spark-master` | `8081`, `4040-4042` | `7077`, `8081` | Master Spark + UI drivers |
| `spark-worker` | `8082` | `8082` | UI worker Spark |
| `spark-thrift` | `10000` | `10000` | **JDBC HiveServer2** (`hive://spark-thrift:10000/gold`) pour Superset |
| `mlflow` | `5000` | `5000` | **UI + API MLflow** (`/health`, expériences, registre de modèles) |

---

## 5. Ton périmètre (volet 3)

1. **Docker Compose final avec `profiles:`** : ajouter tes services dans la section `VOLET 3`
   de `docker-compose.yml` en utilisant des profils (`airflow`, `bi`, `monitoring`,
   `governance`) pour maîtriser la RAM (~8 Go sur portable).
2. **Orchestration Airflow** :
   - DAG batch quotidien/horaire chaînant `propagate-deletes` → `validate-silver` →
     `gold-engagement` → `gold-features` → `gold-cube` → `optimize` (+ DAG de
     réentraînement `ml-train` et maintenance/rétention `VACUUM`).
3. **Visualisation BI (Superset)** :
   - Connexion JDBC à `spark-thrift:10000/gold` ;
   - Tableaux de bord métier : posts à fort potentiel (`gold.predictions`), performance réelle
     vs prédite (`gold.predictions` joint à `gold.post_engagement`), volume par heure et langue
     (`gold.fact_activity`), hashtags montants (`gold.cube_activity`), qualité Silver
     (`quality.batches`, `quality.rejections`).
4. **Supervision (Prometheus + Grafana)** :
   - Scrape du producteur (`producer:9108/metrics`), lag Kafka (exporter Kafka), état des
     services et alertes temps réel.
5. **Gouvernance (OpenMetadata)** :
   - Catalogue des tables `bronze`, `silver` et `gold`, lignage Bronze → Silver → Gold,
     tags de données personnelles (`PII.Pseudonymized` sur `did`/`uri`, `PII.Text` sur
     `silver.posts.text`, absence de texte en Gold).
6. **Sécurité & RGPD** :
   - Rôles/droits d'accès par couche, politique de rétention par couche Delta + `VACUUM`,
     procédure d'effacement sur demande (droit à l'effacement propagé jusqu'à Gold si demandé),
     registre des traitements et mini-AIPD (`docs/volet3/`).
7. **Démo en direct** : scénario bout-en-bout pour la soutenance (calée au 22/12).

---

## 6. Règles de travail et points d'attention

- **Ne modifie pas** les logiques Silver (volet 1) ni Gold/ML (volet 2) sans besoin documenté.
- **Versions épinglées**, aucun secret dans Git (`.env` ignoré, `.env.example` à jour).
- **Données personnelles** : ne jamais commiter `data/`, les archives `.tar.gz` ni la clé HMAC.
- **Budget RAM** : avec tous les services (Kafka, Spark, Thrift, MLflow + Airflow, Superset,
  Grafana, OpenMetadata), les `profiles:` Docker Compose sont indispensables pour démarrer
  uniquement les briques nécessaires selon le scénario de démo.
- **Docker Desktop sous Windows** : ne jamais faire « Reset to factory defaults » (efface le
  volume `bluebuzz_lakehouse`). Procédure de dépannage dans `docs/volet1/exploitation.md`.
- **Travail en branches/commits** : commits clairs sous ton identité Git, sans `Co-Authored-By`,
  avec vérification réelle de chaque service avant de documenter.
