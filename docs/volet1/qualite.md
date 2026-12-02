# Volet 1 : qualité des données (Great Expectations)

## Où et comment

1. **À l'entrée de Silver, en continu** (`foreachBatch` du job Silver, chaque lot et
   chaque entité). Deux formes équivalentes de chaque règle, construites depuis le même
   catalogue (`bluebuzz/quality/rules.py`) et la même configuration
   (`conf/silver_logic/<version>.yaml`) :
   - une **expression Spark** évaluée ligne à ligne. Elle remplit
     `rejection_reasons ARRAY<STRING>` et sert au routage : les lignes sans raison vont
     dans `silver.<entité>`, les autres dans `quarantine.<entité>` ;
   - une **expectation GX 1.25** exécutée sur le même lot (contexte GX éphémère créé une
     fois au démarrage du job ; API `context.data_sources.add_spark`,
     `add_dataframe_asset`, `add_batch_definition_whole_dataframe`,
     `ValidationDefinition.run(batch_parameters={"dataframe": df})`). C'est la
     validation « officielle » du lot.

   Pour chaque règle, `quality.gx_results.consistent` indique si `unexpected_count` (GX)
   est égal au nombre de lignes rejetées par l'expression Spark. Pourquoi deux formes ?
   GX 1.x renvoie des comptes et des échantillons, mais ne fournit pas, pour un DataFrame
   Spark, une liste fiable et complète des lignes en échec qui permette de router chaque
   ligne. La cohérence des deux est vérifiée à chaque lot, et par le test
   `test_gx_counts_match_spark_counts`.
2. **En batch, sur les tables Silver publiées** : `bin/job validate-silver`. Le
   contexte GX « file » est dans `/lakehouse/quality/gx`, avec des **Data Docs** HTML.
   Le code de sortie vaut 0 si tout passe et 1 sinon (pour l'orchestrateur du volet 3).
   Résumé dans `quality.table_validations`.

## Règles à l'entrée de Silver (logique v1)

Convention GX : une expectation de format (regex, ensemble de valeurs, bornes) ignore
les valeurs NULL. Les règles Spark font de même, et chaque absence est couverte par une
règle `*_not_null` distincte.

| Règle | Entités | Contrôle | Expectation GX |
|---|---|---|---|
| `json_schema` | toutes | message JSON analysable | `ExpectColumnValuesToBeInSet(_json_ok, [True])` |
| `did_not_null` | toutes | `did` présent | `ExpectColumnValuesToNotBeNull(did_raw)` |
| `did_format` | toutes | `^did:[a-z]+:[A-Za-z0-9._:%-]+$` | `ExpectColumnValuesToMatchRegex(did_raw)` |
| `rkey_not_null` | toutes | `rkey` présente | `ExpectColumnValuesToNotBeNull(rkey)` |
| `time_us_not_null` | toutes | horodatage Jetstream présent | `ExpectColumnValuesToNotBeNull(event_ts)` |
| `record_present` | posts, likes, reposts, follows | `record` présent (création / mise à jour) | `ExpectColumnValuesToNotBeNull(record)` |
| `created_at_parseable` | idem | `createdAt` analysable (ISO 8601) | `ExpectColumnValuesToNotBeNull(created_at)` |
| `created_at_not_too_old` | idem | `createdAt ≥ 2023-01-01` (avant Bluesky : aberrant) | `ExpectColumnValuesToBeBetween(created_at, min)` |
| `created_at_not_future` | idem | `createdAt ≤ event_ts + 600 s` | `ExpectColumnValuesToBeBetween(created_at_skew_s, max=600)` |
| `langs_valid` | posts | codes BCP-47 (`^[A-Za-z]{2,3}(-[A-Za-z0-9]{1,8})*$`), 3 au plus | `ExpectColumnValuesToBeBetween(langs_invalid_count, 0, 0)` |
| `subject_uri_not_null` | likes, reposts | `subject.uri` présent | `ExpectColumnValuesToNotBeNull(subject_uri_raw)` |
| `subject_uri_format` | likes, reposts | `at://did:…/<collection>/<rkey>` | `ExpectColumnValuesToMatchRegex(subject_uri_raw)` |
| `follow_subject_not_null` | follows | sujet présent | `ExpectColumnValuesToNotBeNull(subject_did_raw)` |
| `follow_subject_format` | follows | sujet au format DID | `ExpectColumnValuesToMatchRegex(subject_did_raw)` |
| `collection_not_null` / `collection_known` | deletes | collection présente et suivie | `NotBeNull` / `ToBeInSet` |
| `key_unique` | toutes | clé unique dans le lot, après dédoublonnage | `ExpectCompoundColumnsToBeUnique` |

v2 ajoute `created_at_not_backdated` (`createdAt ≥ event_ts − 86 400 s`), et un **filtre**
de langue sur les posts (`en`, `fr`, `ja`). Les posts filtrés ne sont pas des erreurs :
ils sont comptés dans `quality_v2.batches.filtered_rows`, pas mis en quarantaine.

## Validation batch des tables Silver (`validate-silver`)

Pour chaque table : liste **ordonnée** des colonnes conforme au contrat, `did` non nul
et au format HMAC (64 caractères hexadécimaux), `rkey` et `event_ts` non nuls, `uri` au
format `at://<hmac>/…`, clé unique, `created_at` non nul et ≥ 2023-01-01, plus des
règles propres à chaque entité (`subject_uri`, `subject_did`, `operation`,
`target_entity`…).

```bash
docker compose exec spark-master bin/job validate-silver                 # toutes les tables
docker compose exec spark-master bin/job validate-silver --date 2026-11-30
```

## Taux de rejet observés

Requêtes :

```bash
docker compose exec -e SPARK_MODE=local spark-master bin/job sql \
  "SELECT entity, rule, sum(rejected_rows) rej, sum(checked_rows) chk,
          round(100*sum(rejected_rows)/sum(checked_rows),4) pct
   FROM quality.rejections GROUP BY 1,2 HAVING rej > 0 ORDER BY 1, 3 DESC"
```

### Mesure du 02/12/2026 (second PC, logique v1)

128 lots Silver, traités du 01/12 22:31 au 02/12 19:52 UTC : une soirée en direct, puis
le rattrapage d'un arrêt de 19 h. Ils représentent **5 563 611 lignes en entrée**
(événements du 01/12 vers 22:20 au 02/12 vers 02:00 UTC).

| Entité | Entrée | Valides | Quarantaine | % rejeté |
|---|---:|---:|---:|---:|
| posts | 626 205 | 625 344 | 861 | 0,137 |
| likes | 3 820 297 | 3 814 991 | 5 306 | 0,139 |
| reposts | 602 734 | 601 882 | 852 | 0,141 |
| follows | 300 881 | 300 284 | 597 | 0,198 |
| deletes | 213 494 | 213 494 | 0 | 0 |
| **Total** | **5 563 611** | **5 555 995** | **7 616** | **0,137** |

Détail par règle (`quality.rejections`, seules les règles avec au moins un rejet) :

| Entité | Règle | Rejets | Contrôlées | % |
|---|---|---:|---:|---:|
| follows | `created_at_not_future` | 597 | 300 881 | 0,198 |
| likes | `created_at_not_future` | 5 306 | 3 820 297 | 0,139 |
| posts | `created_at_not_future` | 840 | 626 205 | 0,134 |
| posts | `created_at_not_too_old` | 21 | 626 205 | 0,003 |
| reposts | `created_at_not_future` | 852 | 602 734 | 0,141 |

Constats :
- Presque tous les rejets viennent d'une **horloge client en avance** : `createdAt` est
  plus de 10 min après l'instant vu par le relais. Les 21 autres sont des posts datés
  d'avant 2023. Aucun message n'a été rejeté pour un JSON invalide, un DID mal formé ou
  un sujet absent.
- Aucun doublon dans les lots (`in_batch_duplicates` = 0). Les doublons de reconnexion
  sont absorbés par le dédoublonnage à watermark (voir `bin/job reconcile`).
- **GX et Spark sont cohérents sur les 7 040 résultats** de `quality.gx_results`
  (`consistent` toujours vrai). `gx_success` est faux dès qu'au moins une ligne d'un lot
  est rejetée : c'est le cas de la plupart des lots likes/posts/reposts (par exemple
  128 sur 128 pour likes). Ces lignes partent en quarantaine, le lot n'échoue pas.
- Ordre de grandeur identique à celui du premier PC (30/11-01/12 : 0,14 à 0,17 %).
