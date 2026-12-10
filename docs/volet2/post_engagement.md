# Table `gold.post_engagement` et labellisation H+1

## Commande d'exécution

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job gold-engagement \
  --window-start 2026-12-02T04:00:00Z \
  --window-end 2026-12-02T16:00:00Z \
  --output docs/volet2/mesures/post_engagement_stats.json
```

La table Delta externe est écrite sous `/lakehouse/gold/post_engagement`, partitionnée par
`event_date`, et enregistrée dans le metastore Hive (`gold.post_engagement`).

## Contrôles et mesures vérifiées (jeu 12 h / 10 %)

Source brute : [post_engagement_stats.json](mesures/post_engagement_stats.json).

| Indicateur | Valeur vérifiée |
|---|---:|
| Fenêtre analysée (`event_ts` UTC) | `2026-12-02 04:00` → `16:00` |
| Borne d'éligibilité H+1 | `< 2026-12-02 15:00:00` UTC |
| Posts créés (`total_posts` / `unique_uris`) | 159 964 / 159 964 (0 doublon) |
| Posts éligibles H+1 (`is_h1_eligible = true`) | 140 752 |
| Seuil P99 (`viral_threshold_h1`) | 22 (`p99_eligible = 22.0`) |
| Posts viraux (`is_viral_h1 = 1`) | 1 474 (**1,0472 %** des éligibles, ex æquo inclus) |
| Posts éligibles à 0 engagement (`engagement_60m = 0`) | 89 151 (**63,34 %**) |
| Médiane / P90 / Max `engagement_60m` (éligibles) | 0 / 3 / 1 747 |
| Violations de monotonie (`5m ≤ 10m ≤ 30m ≤ 60m`) | **0** |

## Vérification manuelle

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job sql \
  "SELECT count(*) AS total, sum(CAST(is_h1_eligible AS INT)) AS eligibles, sum(CASE WHEN is_viral_h1 = 1 THEN 1 ELSE 0 END) AS viraux FROM gold.post_engagement"
docker compose exec spark-master bin/test-spark -k test_post_engagement
```
