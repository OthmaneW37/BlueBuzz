# Contrat d'interface Silver (volet 1 → volet 2)

Les tables Silver sont des tables **Delta externes** enregistrées dans le metastore
(Postgres `metastore-db`). Depuis n'importe quelle session Spark lancée dans l'image
`bluebuzz/spark`, on les lit avec `spark.table("silver.posts")`. Le schéma ci-dessous
est la référence. Il est défini dans `bluebuzz/tables.py` (`SILVER_DDL`) et l'ordre des
colonnes est contrôlé par `bin/job validate-silver` (`ExpectTableColumnsToMatchOrderedList`).

## Règles communes

- **Identifiants pseudonymisés** : toute colonne `did` ou `*_did` contient le
  HMAC-SHA256 (hexadécimal, 64 caractères) du DID Bluesky. Toute URI `at://…` a son
  autorité remplacée par ce même HMAC : `at://<hmac>/<collection>/<rkey>`. Aucun DID en
  clair ne sort de Silver. La clé est la même partout, donc **les jointures restent
  exactes**.
- **Temps** : `event_ts` (TIMESTAMP UTC) = `time_us` Jetstream, c'est-à-dire l'instant
  où le relais a vu l'événement. C'est **l'horloge de référence** pour les fenêtres
  (T+5/10/30/60 min). `created_at` (= `record.createdAt`) est l'horloge du client : elle
  peut être fausse, et elle est contrôlée par la qualité.
- **Partitionnement** : `event_date` (DATE UTC de `event_ts`) pour toutes les tables
  Silver et quarantaine.
- **Unicité** : la clé métier est unique par construction (dédoublonnage avec
  watermark + dans le lot), contrôlée par GX en batch (`ExpectCompoundColumnsToBeUnique`).
  Seule limite : un doublon qui arriverait plus de 15 min (en temps d'événement) après
  l'original. Jetstream ne produit des doublons qu'au moment des reconnexions (quelques
  secondes).
- **Suppressions** : `bin/job propagate-deletes` retire de Silver les enregistrements
  supprimés par leur auteur. Entre deux exécutions, une ligne supprimée peut encore
  être présente. Les versions Delta antérieures restent lisibles en *time travel* tant
  que `VACUUM` n'est pas lancé (volet 3).
- **Colonnes techniques** (toutes les tables, dans cet ordre, en fin de schéma) :
  `ingest_ts` TIMESTAMP (réception par le producteur), `source` STRING (instance
  Jetstream), `kafka_topic` STRING, `kafka_partition` INT, `kafka_offset` BIGINT
  (lignage vers Bronze/Kafka), `logic_version` STRING (`v1`), `silver_ts` TIMESTAMP
  (écriture Silver), `event_date` DATE.
- **Vérification** : noms, ordre et types des colonnes des 5 tables comparés à
  `DESCRIBE TABLE silver.*` le 01/12/2026 : identiques.

## `silver.posts` : un post par ligne (et une ligne par mise à jour)

Clé : `(did, rkey, rev)`. `operation` ∈ {`create`, `update`}. Pour l'état courant d'un
post, prendre la ligne de plus grand `rev` (TID triable). Pour la « naissance » d'un
post, filtrer `operation = 'create'`.

| Colonne | Type | Sens |
|---|---|---|
| did | STRING | auteur (HMAC) |
| rkey | STRING | clé d'enregistrement du post |
| uri | STRING | `at://<did>/app.bsky.feed.post/<rkey>` : **clé de jointure** avec `likes.subject_uri` et `reposts.subject_uri` |
| cid | STRING | hash de contenu |
| rev | STRING | révision du dépôt (TID, triable) |
| operation | STRING | `create` / `update` |
| event_ts | TIMESTAMP | instant de l'événement (référence) |
| time_us | BIGINT | même instant en µs epoch |
| created_at | TIMESTAMP | `record.createdAt` (client) |
| text | STRING | texte brut (peut contenir des @handles : donnée personnelle) |
| text_length | INT | nombre de caractères (points de code) |
| langs | ARRAY<STRING> | codes BCP-47 déclarés (0 à 3) |
| hashtags | ARRAY<STRING> | facettes `#tag`, en minuscules, distinctes |
| mentions_count | INT | facettes `#mention` |
| links_count | INT | facettes `#link` |
| has_link | BOOLEAN | facette lien ou embed `app.bsky.embed.external` |
| has_media | BOOLEAN | embed images/vidéo (y compris `recordWithMedia`) |
| embed_type | STRING | `$type` de l'embed (NULL si aucun) |
| is_reply | BOOLEAN | `record.reply.parent.uri` présent |
| reply_parent_uri | STRING | post parent (HMAC) |
| reply_root_uri | STRING | racine du fil (HMAC) |
| quote_uri | STRING | post cité (`embed.record` / `recordWithMedia`), HMAC |
| + colonnes techniques | | |

## `silver.likes` et `silver.reposts` : une action par ligne

Clé : `(did, rkey)`. Schéma identique pour les deux tables.

| Colonne | Type | Sens |
|---|---|---|
| did | STRING | auteur du like/repost (HMAC) |
| rkey, uri, cid, rev | STRING | identifiants de l'enregistrement |
| event_ts, time_us, created_at | | voir ci-dessus |
| subject_uri | STRING | objet visé (HMAC) : **joindre sur `silver.posts.uri`** |
| subject_cid | STRING | |
| subject_did | STRING | auteur de l'objet visé (HMAC) |
| subject_collection | STRING | `app.bsky.feed.post` dans la très grande majorité des cas ; d'autres collections sont possibles (ex. like d'un fil personnalisé `app.bsky.feed.generator`) |
| subject_rkey | STRING | |
| + colonnes techniques | | |

## `silver.follows`

Clé : `(did, rkey)`. Colonnes : `did` (qui suit), `rkey`, `uri`, `cid`, `rev`,
`event_ts`, `time_us`, `created_at`, `subject_did` (compte suivi, HMAC), plus les
colonnes techniques.

## `silver.deletes` : suppressions d'enregistrements

Clé : `(did, collection, rkey)`. Colonnes : `did`, `rkey`, `uri` (enregistrement
supprimé, HMAC), `collection`, `target_entity` (`posts|likes|reposts|follows`), `rev`,
`event_ts`, `time_us`, plus les colonnes techniques. Une suppression ne porte ni
`record` ni `created_at`.

## Tables annexes

- `quarantine.<entité>` : `entity`, `rejection_reasons ARRAY<STRING>`, `did` (HMAC),
  `rkey`, `collection`, `operation`, `rev`, `event_ts`, `created_at_str` (brut),
  coordonnées Kafka (pour retrouver le message brut dans `bronze.events`), `ingest_ts`,
  `logic_version`, `quarantine_ts`, `event_date`.
- `quality.batches` : volumes par lot et par entité (entrées, doublons dans le lot,
  valides, quarantaine, filtrés, succès GX, durée).
- `quality.rejections` : lignes rejetées par lot, entité et règle.
- `quality.gx_results` : résultat de chaque expectation GX par lot, avec
  `spark_rejected` et `consistent` (comptes GX = comptes Spark).
- `quality.table_validations` : résultats de `validate-silver` (batch, Data Docs).
- `quality.delete_propagation` : journal de `propagate-deletes`.
- `bronze.events` : `key`, `value` (JSON brut **non pseudonymisé**), `topic`,
  `partition`, `offset`, `kafka_timestamp`, `ingest_ts`, `source`, `bronze_ts`,
  `ingest_date` (partition). **À ne pas utiliser** pour les features (DID en clair).

## Exemple : engagement d'un post (jointure like → post sur DID pseudonymisés)

```python
from pyspark.sql import functions as F
posts = spark.table("silver.posts").where("operation = 'create'")
likes = spark.table("silver.likes").where("subject_collection = 'app.bsky.feed.post'")

likes_10min = (likes.alias("l")
    .join(posts.alias("p"), F.col("l.subject_uri") == F.col("p.uri"))
    .where(F.col("l.event_ts") <= F.col("p.event_ts") + F.expr("INTERVAL 10 MINUTES"))
    .groupBy("p.uri", "p.did")
    .agg(F.count("*").alias("likes_10min")))
```

L'égalité `likes.subject_did = posts.did` est garantie pour une jointure réussie
(même HMAC). C'est vérifié par le test `test_like_to_post_join_after_pseudonymization`.

## Latence et volumétrie

Voir `volumetrie.md`. Latence nominale de bout en bout (Jetstream → Silver) en régime
établi : le délai du producteur (≈ 2 s), le déclencheur Bronze (30 s), le déclencheur
Silver (60 s) et la durée d'un lot Silver. Les valeurs mesurées sont dans
`volumetrie.md`.
