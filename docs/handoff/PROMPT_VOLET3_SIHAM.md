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

