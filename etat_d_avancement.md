# État d’avancement — BlueBuzz, volet 2

**Responsable :** Ahmed Rayane Ramzi  
**Dernière mise à jour :** 10 décembre 2026  
**Dépôt :** [OthmaneW37/BlueBuzz](https://github.com/OthmaneW37/BlueBuzz)  
**Branche de travail :** `main`

## Contexte du projet

BlueBuzz est un projet trinôme de processus décisionnel Big Data. Son objectif métier est
d’aider une équipe média ou communication à repérer tôt les publications Bluesky qui
pourraient devenir virales, afin de pouvoir les amplifier, les modérer ou y répondre.

La question prédictive est : **à partir de l’engagement reçu pendant les dix premières minutes,
un post fera-t-il partie du top 1 % d’engagement à H+1 ?** L’architecture retenue est Kappa
avec couches médaillon (`Jetstream → Kafka → Spark Structured Streaming → Delta Lake Bronze →
Silver → Gold`).

| Volet | Responsable | Périmètre |
|---|---|---|
| 1 | Othmane Moussawi | Ingestion Jetstream, Kafka, Bronze/Silver, qualité Great Expectations, pseudonymisation et rejeu Kappa. |
| 2 | Ahmed Rayane Ramzi | Gold, cube Spark SQL, variables ML, modèles MLlib, suivi MLflow, scoring streaming et passation. |
| 3 | Siham Bouharfe | Airflow, Superset, Grafana/Prometheus, OpenMetadata, gouvernance et RGPD. |

## Données et environnement

Jeu importé (`bluebuzz-silver-20261202-12h-10pct.tar.gz`, fenêtre `2026-12-02 04:00–16:00` UTC,
10 % des comptes, 14 tables) : `silver.posts` (160 029), `silver.likes` (898 695),
`silver.reposts` (144 670), `silver.follows` (73 172), `silver.deletes` (46 432).

Versions épinglées et vérifiées : Spark 3.5.10, Delta Lake 3.3.3, Python 3.10.12,
Great Expectations 1.25.0, **MLflow 2.22.5**, NumPy 2.2.6, pandas 2.3.3.

## Bilan complet du volet 2 (terminé et vérifié)

1. **Environnement et contrôle Silver** : image construite, jeu importé et vérifié par
   `bin/job verify-dataset` (14/14 tables conformes, 0 doublon, 0 nul critique, 140 752
   créations éligibles H+1). Suite complète `tests/spark` du volet 1 revalidée (**15/15**).
2. **Définition métier et schémas Gold** : règles figées dans
   [definition_label.md](docs/volet2/definition_label.md) et 5 tables Delta externes déclarées
   sous `/lakehouse/gold/*` (`bluebuzz/gold/tables.py`, zéro colonne `text` brute pour le RGPD).
3. **`gold.post_engagement`** (`bin/job gold-engagement`) : 159 964 posts créés, 140 752
   éligibles H+1, seuil P99 global = 22, 1 474 viraux (1,0472 %, ex æquo inclus), 89 151 posts
   éligibles à 0 engagement (63,34 %), 0 violation de monotonie (`5m ≤ 10m ≤ 30m ≤ 60m`).
4. **`gold.ml_features`** (`bin/job gold-features`) : 159 964 lignes, 31 variables numériques
   (**0 valeur nulle**) + 1 catégorielle (`primary_lang`), strictement ≤ T+10 min, historique
   auteur causal (`time_us < post.time_us`), correction `app.bsky.embed.gallery`, zéro texte.
5. **Cube analytique & Spark Thrift Server** (`bin/job gold-cube` + service `spark-thrift`) :
   - `gold.fact_activity` : 14 350 lignes, **1 322 933 événements** exactement réconciliés.
   - `gold.cube_activity` : 10 251 lignes (`CUBE` heure × langue × type, `ROLLUP` temps × type
     × langue, `ROLLUP` hashtags montants par heure).
   - **Spark Thrift Server** exposé sur le port `10000` (`jdbc:hive2://spark-thrift:10000/gold`),
     vérifié par `beeline`.
6. **MLlib + MLflow** (`bin/job ml-train` + service `mlflow` sur le port `5000`) :
   - Split chronologique strict avec deux embargos de 60 min (Train `04:00–10:00`, Val
     `11:00–12:30`, Test `13:30–15:00`), seuil P99 calculé sur Train uniquement (`20`).
   - Pondération amortie `sqrt` (`pos_weight = 9,87`) : le **`GBTClassifier`** dépasse la
     baseline heuristique `engagement_10m` sur validation (`val_pr_auc = 0,8077` vs `0,8053`,
     `val_P@100 = 0,99` vs `0,95`) et atteint sur test `PR-AUC = 0,8584`, `P@50 = 1,00`,
     `P@100 = 0,99`, `P@top1% = 0,9267`.
   - Champion enregistré dans le registre MLflow sous `bluebuzz-virality@champion` (v2,
     seuil `0,85`), rechargement vérifié (`reload_verified: true`).
7. **Scoring en continu `gold.predictions`** (`bin/job gold-predict`, Structured Streaming) :
   - Flux Delta `silver.posts` (`ignoreDeletes=true`), checkpoint
     `/lakehouse/checkpoints/gold_predictions`, maturité T+12 min, `Delta MERGE` idempotent.
   - **156 419 prédictions**, **0 doublon**, 1 891 posts prédits viraux (1,21 %), reprise à
     chaud vérifiée (`rows_merged_in_run = 0`).
8. **Passation et exports (hors Git)** :
   - Contrat Gold vérifié : [contrat_gold.md](docs/volet2/contrat_gold.md).
   - Passation Volet 3 : [PROMPT_VOLET3_SIHAM.md](docs/handoff/PROMPT_VOLET3_SIHAM.md).
   - Archives générées dans `data/datasets/` : `bluebuzz-volet2.tar.gz` (Silver + Gold +
     qualité) et `bluebuzz-volet2-mlflow.tar.gz` (base SQLite + artefacts MLflow).

## Références du dépôt

- [Définition du label et règles Gold](docs/volet2/definition_label.md)
- [Contrat Gold](docs/volet2/contrat_gold.md)
- [Mesures `post_engagement`](docs/volet2/post_engagement.md) · [Mesures `ml_features`](docs/volet2/ml_features.md) · [Cube & Thrift Server](docs/volet2/cube_activity.md) · [Évaluation MLlib/MLflow](docs/volet2/ml_evaluation.md) · [Scoring streaming](docs/volet2/predictions_streaming.md)
- [Passation du volet 3 (Siham)](docs/handoff/PROMPT_VOLET3_SIHAM.md)
