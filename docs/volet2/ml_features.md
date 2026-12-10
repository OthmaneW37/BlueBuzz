# Table `gold.ml_features` (variables ≤ T+10 min, sans fuite)

## Commande d'exécution

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job gold-features \
  --output docs/volet2/mesures/ml_features_stats.json
```

Table Delta externe stockée sous `/lakehouse/gold/ml_features` (partitionnée par `event_date`),
enregistrée dans le metastore (`gold.ml_features`).

## Variables explicatives (strictement disponibles à T+10 min)

Aucune colonne `text` brute n'est présente (minimisation RGPD). Aucune variable n'utilise
d'événement postérieur à `event_ts + 10 MINUTES`.

| Famille | Variables (31 numériques + 1 catégorielle) |
|---|---|
| Engagement précoce T+5 / T+10 | `likes_5m`, `reposts_5m`, `engagement_5m`, `likes_10m`, `reposts_10m`, `engagement_10m` |
| Dynamique / vitesse T+5 → T+10 | `delta_likes_5_10`, `delta_reposts_5_10`, `delta_engagement_5_10`, `engagement_velocity_10m`, `engagement_accel_5_10`, `repost_ratio_10m`, `early_momentum_ratio` |
| Structure du post (dérivées) | `text_length`, `hashtags_count`, `mentions_count`, `links_count`, `has_link`, `has_media` (avec correction `gallery`), `has_embed`, `is_reply`, `is_quote`, `lang_count`, `primary_lang` (`unknown` si absent) |
| Temporalité cyclique | `hour_utc`, `hour_sin`, `hour_cos` |
| Historique auteur causal (`< event_ts`) | `author_prev_posts_count`, `author_prev_likes_received`, `author_prev_reposts_received`, `author_prev_follows_gained`, `author_prev_avg_engagement` |

L'historique auteur est calculé sur une timeline unifiée (posts, likes reçus, reposts reçus,
follows gagnés) avec fenêtre `rangeBetween(unboundedPreceding, -1)` sur `time_us`, ce qui
garantit l'exclusion stricte de tout événement simultané ou postérieur à la naissance du post.

## Mesures vérifiées (jeu 12 h / 10 %)

Source brute : [ml_features_stats.json](mesures/ml_features_stats.json).

| Contrôle | Valeur vérifiée |
|---|---:|
| Lignes totales / URIs uniques | 159 964 / 159 964 |
| Lignes éligibles H+1 | 140 752 |
| Valeurs nulles dans les 31 features numériques | **0** |
| Violations de delta négatif (`10m < 5m`) | **0** |
| Colonne `text` brute présente | **Non** (`false`) |
| Moyenne `engagement_10m` | 0,6599 |
| Moyenne `author_prev_posts_count` / `author_prev_likes_received` | 24,02 / 28,54 |
| Posts avec média / réponses | 29 985 / 67 842 |
| Top langues | `en` (73 685), `unknown` (25 511), `ja` (24 054), `es` (6 154), `de` (5 215), `fr` (3 515) |

## Vérification manuelle

```powershell
docker compose exec spark-master bin/test-spark -k "test_ml_features or test_feature_contract"
```
