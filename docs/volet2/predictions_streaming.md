# Scoring en continu `gold.predictions` (Structured Streaming)

## Architecture et garanties

Le job `bin/job gold-predict` (`bluebuzz/gold/predict.py`) lit le flux Delta `silver.posts`
en **Spark Structured Streaming** (`ignoreDeletes=true`, `ignoreChanges=true` pour tolérer
`propagate-deletes`), maintient un checkpoint persistant sous
`/lakehouse/checkpoints/gold_predictions` et applique `foreachBatch` :

1. **Fenêtre de maturité (`--maturity-minutes 12`)** : seuls les posts âgés d'au moins
   **12 minutes** (fenêtre T+10 + ~2 min de latence Jetstream → Silver mesurée au volet 1)
   sont scorés. Les posts trop récents restent en attente et sont pris au micro-lot suivant.
2. **Modèle MLflow versionné** : chargement du champion depuis le registre
   `models:/bluebuzz-virality@champion` ; chaque prédiction enregistre `model_name`,
   `model_version`, `model_run_id`, `decision_threshold` et `scored_at_ts`.
3. **Prévention des doublons (idempotence)** : anti-jointure sur `gold.predictions.uri`
   combinée à un **`Delta MERGE INTO gold.predictions ON t.uri = s.uri WHEN NOT MATCHED INSERT *`**.
   Une reprise après arrêt ou rejeu de micro-lot produit **0 doublon**.

## Commandes d'exploitation

```powershell
# Rattrapage sur les données disponibles (mode dataset / batch-like)
docker compose exec -e SPARK_MODE=local -e SPARK_DRIVER_MEMORY=1g spark-master \
  bin/job gold-predict --available-now --clock dataset --maturity-minutes 12 \
  --output docs/volet2/mesures/predictions_stats.json

# Mode continu en direct (horloge murale, micro-lots toutes les 60 s)
docker compose exec spark-master bin/stream start gold-predict
```

*(Pour le lancement direct sans `bin/stream` : `bin/job gold-predict --clock wall --trigger "60 seconds"`).*

## Mesures vérifiées (jeu 12 h / 10 %)

Source brute : [predictions_stats.json](mesures/predictions_stats.json).

| Indicateur | Valeur vérifiée |
|---|---:|
| Table / Emplacement | `gold.predictions` (`/lakehouse/gold/predictions`) |
| Checkpoint | `/lakehouse/checkpoints/gold_predictions` |
| Modèle appliqué | `bluebuzz-virality` v`2` (`champion`, `run_id = 4d310992...`, seuil `0,85`) |
| Prédictions totales / URIs uniques | **156 419** / **156 419** (**0 doublon**) |
| Posts prédits viraux (`predicted_viral = 1`) | **1 891** (**1,2089 %**) |
| Probabilité moyenne / maximale | 0,0458 / 0,9804 |
| Reprise à chaud (2e exécution sur même checkpoint) | `batches_processed = 0`, `rows_merged_in_run = 0`, `duplicate_uris = 0` |
