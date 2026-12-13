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

