# Contrat d'interface Gold (volet 2 → volet 3)

Les tables Gold sont des **tables Delta externes** enregistrées dans le metastore Hive
(`metastore-db`), stockées sous `/lakehouse/gold/<nom>`. Elles sont lisibles depuis toute
session Spark (`spark.table("gold.post_engagement")`) et exposées en **JDBC** via le service
**Spark Thrift Server** (`spark-thrift:10000`, base `gold`).

Leur schéma de référence est défini dans `bluebuzz/gold/tables.py` (`GOLD_TABLES`) et vérifié
par `tests/spark/test_gold_tables.py`.

## Règles communes

- **Minimisation RGPD** : **aucune colonne `text` (texte brut) ni aucun DID en clair** ne
  figure dans la couche Gold. Les colonnes `did` et `uri` conservent les pseudonymes
  HMAC-SHA256 de Silver.
- **Horloge de référence** : toutes les fenêtres (T+5, T+10, T+30, T+60, tranches horaires)
  sont calculées sur `event_ts` (UTC Jetstream), jamais sur `created_at`.
- **Correction médias** : `has_media` inclut `app.bsky.embed.gallery` (contournement du
  comportement Silver v1).
- **Langues absentes** : `primary_lang` vaut `'unknown'` lorsque `silver.posts.langs` est
  vide ou nul (ou `'n/a'` pour les événements non-posts dans `fact_activity`).
- **Suppressions (`silver.deletes`)** : Gold fige l'engagement observé au moment du calcul.
  La propagation RGPD du droit à l'effacement et la purge `VACUUM` sur Delta relèvent du
  volet 3.

## Inventaire et effectifs vérifiés (jeu 12 h / 10 %, `2026-12-02 04:00–16:00` UTC)

| Table | Emplacement Delta | Partition | Lignes vérifiées | Usage principal (volet 3) |
|---|---|---|---:|---|
| `gold.post_engagement` | `/lakehouse/gold/post_engagement` | `event_date` | 159 964 | Suivi de viralité H+1, comparaison réel vs prédit |
| `gold.ml_features` | `/lakehouse/gold/ml_features` | `event_date` | 159 964 | Réentraînement périodique MLlib (Airflow) |
| `gold.fact_activity` | `/lakehouse/gold/fact_activity` | `event_date` | 14 350 | Volume par heure, langue et type d'événement (Superset) |
| `gold.cube_activity` | `/lakehouse/gold/cube_activity` | — | 10 251 | Agrégats `CUBE`/`ROLLUP` et hashtags montants (Superset) |
| `gold.predictions` | `/lakehouse/gold/predictions` | `event_date` | 156 419 | Posts à fort potentiel détectés à T+10, suivi modèle |

## Schémas des 5 tables

### 1. `gold.post_engagement` (clé unique : `uri`)

| Colonne | Type | Sens |
|---|---|---|
| `uri`, `did`, `rkey` | `STRING` | Identifiants pseudonymisés du post créé (`operation = 'create'`) |
| `event_ts`, `event_date` | `TIMESTAMP`, `DATE` | Création UTC Jetstream et clé de partition |
| `primary_lang` | `STRING` | Code BCP-47 en minuscule ou `unknown` |
| `is_reply`, `is_quote`, `has_media`, `has_link` | `BOOLEAN` | Indicateurs structurels dérivés |
| `text_length` | `INT` | Longueur du post en caractères |
| `likes_{5,10,30,60}m`, `reposts_{5,10,30,60}m` | `BIGINT` | Compteurs complets reçus sur `[0, W]` min |
| `replies_{5,10,30,60}m`, `quotes_{5,10,30,60}m` | `BIGINT` | Indicateurs complémentaires (~10 % du réseau, hors label) |
| `engagement_{5,10,30,60}m` | `BIGINT` | `likes_Wm + reposts_Wm` |
| `is_h1_eligible` | `BOOLEAN` | `true` si observé ≥ 60 min (`event_ts < window_end - 60m`) |
| `viral_threshold_h1` | `BIGINT` | Seuil P99 appliqué (`22` globalement sur les 140 752 éligibles) |
| `is_viral_h1` | `INT` | `1` si éligible et `engagement_60m >= seuil`, `0` sinon, `NULL` si non éligible |
| `window_start`, `window_end`, `gold_ts` | `TIMESTAMP` | Bornes de la fenêtre et instant de calcul |

### 2. `gold.ml_features` (clé unique : `uri`, strictement ≤ T+10 min)

- Identifiants & temps : `uri`, `did`, `event_ts`, `event_date`, `feature_cutoff_ts` (`event_ts + 10 min`).
- Engagement T+5 / T+10 & dynamique (13 colonnes) : `likes_5m`, `reposts_5m`, `engagement_5m`,
  `likes_10m`, `reposts_10m`, `engagement_10m`, `delta_likes_5_10`, `delta_reposts_5_10`,
  `delta_engagement_5_10`, `engagement_velocity_10m`, `engagement_accel_5_10`,
  `repost_ratio_10m`, `early_momentum_ratio`.
- Structure & temporalité (14 colonnes) : `text_length`, `hashtags_count`, `mentions_count`,
  `links_count`, `has_link`, `has_media`, `has_embed`, `is_reply`, `is_quote`, `primary_lang`,
  `lang_count`, `hour_utc`, `hour_sin`, `hour_cos`.
- Historique auteur strictement causal `< event_ts` (5 colonnes) : `author_prev_posts_count`,
  `author_prev_likes_received`, `author_prev_reposts_received`, `author_prev_follows_gained`,
  `author_prev_avg_engagement`.
- Colonnes cibles/métadonnées (exclues des features) : `engagement_60m`, `is_h1_eligible`,
  `is_viral_h1`, `gold_ts`.

### 3. `gold.fact_activity`

| Colonne | Type | Sens |
|---|---|---|
| `event_hour`, `event_date` | `TIMESTAMP`, `DATE` | Troncature horaire UTC et date de partition |
| `event_type` | `STRING` | `post` \| `like` \| `repost` \| `follow` \| `delete` |
| `primary_lang`, `hashtag` | `STRING` | Langue / 1er hashtag pour `post` (`none` si absent), `n/a` sinon |
| `is_reply`, `has_media` | `BOOLEAN` | Attributs du post (`false` pour autres types) |
| `event_count`, `distinct_actors` | `BIGINT` | Comptages strictement additifs (`SUM(event_count) = 1 322 933`) |
| `gold_ts` | `TIMESTAMP` | Horodatage de calcul |

### 4. `gold.cube_activity`

| Colonne | Type | Sens |
|---|---|---|
| `cube_type` | `STRING` | `cube_core` (`CUBE`), `rollup_time_type` (`ROLLUP`), `top_hashtag_hour` (`ROLLUP` hashtags explosés) |
| `event_hour`, `primary_lang`, `event_type`, `hashtag` | `TIMESTAMP`, `STRING` | Dimensions (`NULL` sur les lignes de sous-totaux/totaux) |
| `grouping_id` | `INT` | Masque `GROUPING_ID` Spark SQL (`7` = grand total sur `cube_core`) |
| `event_count` | `BIGINT` | Volume agrégé |
| `gold_ts` | `TIMESTAMP` | Horodatage de calcul |

### 5. `gold.predictions` (clé unique : `uri`, écrite par Delta `MERGE`)

| Colonne | Type | Sens |
|---|---|---|
| `uri`, `did` | `STRING` | Identifiants pseudonymisés du post scoré |
| `post_event_ts`, `scored_at_ts`, `event_date` | `TIMESTAMP`, `DATE` | Création du post, instant de scoring et partition |
| `likes_5m`, `reposts_5m`, `engagement_5m`, `likes_10m`, `reposts_10m`, `engagement_10m` | `BIGINT` | Engagement observé au moment du scoring T+10 |
| `viral_probability` | `DOUBLE` | Probabilité prédite de classe 1 (`[0, 1]`) |
| `predicted_viral` | `INT` | `1` si `viral_probability >= decision_threshold`, sinon `0` |
| `decision_threshold` | `DOUBLE` | Seuil F1 validation enregistré dans MLflow (`0.85` en v2) |
| `model_name`, `model_version`, `model_run_id` | `STRING` | Traçabilité exacte vers le registre MLflow |
| `scoring_mode` | `STRING` | `streaming` |

## Interfaces CLI et services du volet 2

- Batch Gold : `bin/job gold-engagement`, `bin/job gold-features`, `bin/job gold-cube`
- ML & MLflow : `bin/job ml-train` → UI/API MLflow sur `http://mlflow:5000` (hôte `localhost:5000`)
- Streaming prédictions : `bin/job gold-predict [--available-now] [--clock dataset|wall]`
- SQL JDBC (Superset) : `spark-thrift:10000` (`jdbc:hive2://spark-thrift:10000/gold`)
