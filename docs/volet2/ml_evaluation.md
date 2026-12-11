# Évaluation chronologique MLlib et suivi MLflow

## Infrastructure MLflow

- **Version épinglée** : `mlflow==2.22.5` (dans `spark/requirements.txt`, compatible avec
  `numpy==2.2.6`, `pandas==2.3.3`, `great_expectations==1.25.0`, `delta-spark==3.3.3`).
- **Service Docker** : `mlflow` sur le port **`5000`** (`http://localhost:5000`, interne
  `http://mlflow:5000`), persistant dans le volume `bluebuzz_lakehouse` sous
  `/lakehouse/mlflow/mlflow.db` (SQLite) et `/lakehouse/mlflow/artifacts/`.
- **Expérience** : `bluebuzz-virality-h1`.
- **Registre de modèles** : `bluebuzz-virality`, alias **`champion`**.

## Protocole anti-fuite

Commande d'exécution :

```powershell
docker compose exec -e SPARK_MODE=local -e SPARK_DRIVER_MEMORY=1g spark-master \
  bin/job ml-train --weight-mode sqrt --output docs/volet2/mesures/ml_train_results.json
```

| Ensemble | Fenêtre `event_ts` (UTC) | Lignes | Positifs (seuil train P99 = 20) | Taux positif |
|---|---|---:|---:|---:|
| **Train** | `04:00` → `10:00` | 65 223 | 663 | 1,0165 % |
| *Embargo 1* | `10:00` → `11:00` (60 min) | — | — | — |
| **Validation** | `11:00` → `12:30` | 20 837 | 232 | 1,1134 % |
| *Embargo 2* | `12:30` → `13:30` (60 min) | — | — | — |
| **Test** | `13:30` → `15:00` | 27 272 | 423 | 1,5510 % |

- Les deux embargos de **60 minutes** garantissent qu'aucun label observé à H+1 d'une période
  ne chevauche la période suivante.
- Le seuil viral P99 (`20`) est calculé **uniquement sur Train**.
- Le modèle champion et le seuil de décision probabiliste sont choisis **uniquement sur
  Validation** (`val_pr_auc` et F1 validation), jamais sur Test.

## Comparaison des modèles (pondération amortie `sqrt`, `pos_weight = 9,87`)

Source brute : [ml_train_results.json](mesures/ml_train_results.json).

| Modèle | Val PR-AUC | Val P@100 | Val F1 | Test PR-AUC | Test ROC-AUC | Test P@50 | Test P@100 | Test P@top1% | Test F1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Baseline heuristique (`engagement_10m`) | 0,8053 | 0,95 | 0,7231 | **0,8838** | 0,9931 | 1,00 | 1,00 | 0,9597 | 0,7855 |
| `LogisticRegression` (MLlib) | 0,7373 | 0,86 | 0,6845 | 0,8372 | **0,9947** | 0,98 | 0,99 | 0,8791 | 0,7581 |
| **`GBTClassifier` (MLlib, champion)** | **0,8077** | **0,99** | **0,7320** | 0,8584 | 0,9835 | **1,00** | **0,99** | 0,9267 | 0,7540 |

## Enseignements et limites documentées

1. **Traitement du déséquilibre (`balanced` vs `sqrt`)** : une pondération inverse complète
   (`pos_weight = 97,38`, version 1 dans MLflow) saturait les probabilités (`seuil = 0,95`,
   `val_pr_auc = 0,7852` pour GBT et `0,6522` pour LR). La pondération amortie
   `sqrt(N_neg / N_pos) = 9,87` (version 2) améliore simultanément la calibration et la PR-AUC
   des deux modèles MLlib et permet au `GBTClassifier` de dépasser la baseline heuristique sur
   la validation (`0,8077` vs `0,8053`, `P@100 = 0,99` vs `0,95`).
2. **Force du signal précoce et dérive diurne** : la baseline `engagement_10m` reste très
   compétitive sur le test (`0,8838`), car l'engagement cumulé des 10 premières minutes est
   fortement corrélé à H+1. Par ailleurs, la montée d'activité de l'après-midi fait passer la
   proportion de posts ≥ 20 de `1,02 %` (matin) à `1,55 %` (13h30–15h00) : en production, un
   réentraînement périodique (orchestré par Airflow au volet 3) ou un seuil glissant par heure
   permettrait de compenser cette dérive diurne.
3. **Registre et rechargement vérifié** : le champion `GBTClassifier` est enregistré sous
   `models:/bluebuzz-virality@champion` (version `2`, `decision_threshold = 0.85`), et son
   rechargement via `mlflow.spark.load_model` a été vérifié en fin d'entraînement
   (`reload_verified: true`).
