# Cube analytique (`gold.fact_activity`, `gold.cube_activity`) et Spark Thrift Server

## Exécution

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job gold-cube \
  --output docs/volet2/mesures/cube_activity_stats.json
```

Les deux tables Delta externes sont écrites sous `/lakehouse/gold/fact_activity` (partitionnée
par `event_date`) et `/lakehouse/gold/cube_activity`, enregistrées dans le metastore Hive.

## Modélisation OLAP

1. **`gold.fact_activity`** (table de faits additive, sans texte brut) :
   - Agrège les 5 flux Silver (`post`, `like`, `repost`, `follow`, `delete`) au grain
     `(event_hour, event_date, event_type, primary_lang, hashtag, is_reply, has_media)`.
   - Pour les posts (`operation = 'create'`), `hashtag` contient le premier hashtag minuscule
     (`none` si absent) afin de préserver la stricte additivité de `SUM(event_count)`.
2. **`gold.cube_activity`** (matérialisation `CUBE` et `ROLLUP` Spark SQL) :
   - `cube_core` : `GROUP BY CUBE (event_hour, primary_lang, event_type)` avec `GROUPING_ID`.
   - `rollup_time_type` : `GROUP BY ROLLUP (event_hour, event_type, primary_lang)`.
   - `top_hashtag_hour` : `GROUP BY ROLLUP (event_hour, hashtag)` sur tous les hashtags
     distincts explosés par post (`COUNT(*) >= 2` au détail, sous-totaux conservés) pour
     détecter les hashtags montants.

## Mesures vérifiées (jeu 12 h / 10 %)

Source brute : [cube_activity_stats.json](mesures/cube_activity_stats.json).

| Indicateur | Valeur vérifiée |
|---|---:|
| Lignes `gold.fact_activity` | 14 350 |
| Total événements `fact_activity` (`post` / `like` / `repost` / `follow` / `delete`) | **1 322 933** (`159 964` / `898 695` / `144 670` / `73 172` / `46 432`) |
| Lignes `gold.cube_activity` (`cube_core` / `rollup_time_type` / `top_hashtag_hour`) | **10 251** (`1 509` / `720` / `8 022`) |
| Grand total `cube_core` (`grouping_id = 7`) | **1 322 933** (écart = 0) |

## Exposition JDBC : Spark Thrift Server

Le service `spark-thrift` (ajouté dans `docker-compose.yml`, script `bin/thrift-server`)
démarre `HiveThriftServer2` sur le port **`10000`** connecté au metastore Hive Postgres et au
volume `/lakehouse`.

```powershell
docker compose up -d spark-thrift
docker compose exec spark-thrift /opt/spark/bin/beeline \
  -u "jdbc:hive2://127.0.0.1:10000/gold" \
  -e "SHOW TABLES IN gold; SELECT cube_type, count(*) AS rows FROM gold.cube_activity GROUP BY cube_type;"
```

URI JDBC interne (pour Superset dans le volet 3) : `hive://spark-thrift:10000/gold`
(ou `jdbc:hive2://spark-thrift:10000/gold`).
