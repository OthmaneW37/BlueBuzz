# Volet 1 : choix techniques et versions

Toutes les versions ci-dessous sont **épinglées** dans le dépôt et ont été vérifiées le
30/11/2026, soit sur la source officielle (Maven Central, PyPI, Docker Hub, docs Delta
Lake et Great Expectations), soit par exécution réelle (`bin/job smoke`, tests). Les
volets 2 (MLlib, MLflow) et 3 (Airflow) réutilisent l'image `bluebuzz/spark`.

## Versions

| Composant | Version | Où c'est épinglé | Vérification |
|---|---|---|---|
| Kafka (broker, KRaft) | 3.8.0 | `docker-compose.yml` | en service |
| kafka-ui | v0.7.2 | `docker-compose.yml` | même identifiant d'image que l'ancien `:latest` |
| Python (producteur, hôte) | 3.13.5 | `ingestion/Dockerfile`, `.venv` | |
| confluent-kafka / websockets / prometheus-client | 2.16.2 / 17.4 / 0.26.0 | `ingestion/requirements.txt` | |
| Image Spark de base | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` | `spark/Dockerfile` | Docker Hub (tag publié le 29/11/2026) |
| Spark / Scala / Java / Python (image) | 3.5.10 / 2.12 / 17 / 3.10.12 | image | `bin/job smoke` |
| Delta Lake | 3.3.3 (`delta-spark_2.12`, `delta-storage`) | `spark/Dockerfile` | table de compatibilité Delta : 3.3.x ↔ Spark 3.5.x ; pom Delta 3.3.3 compilé contre Spark 3.5.6 ; tests OK sur 3.5.10 |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.10` (+ `kafka-clients` 3.4.1, `spark-token-provider-kafka-0-10` 3.5.10, `commons-pool2` 2.11.1) | `spark/Dockerfile` | pom Maven de spark-sql-kafka 3.5.10 ; client 3.4.1 compatible broker 3.8.0 (compatibilité bidirectionnelle des clients Kafka) |
| Metastore | client Hive 2.3.9 (fourni par Spark) ; schéma Hive 2.3.0 officiel ; Postgres 18.6 ; JDBC `postgresql` 42.7.15 | `spark/metastore/`, compose | `smoke-read` depuis une nouvelle session |
| Great Expectations | 1.25.0 (Python ≥ 3.10) | `spark/requirements.txt` | 11 tests Spark dont cohérence GX/Spark |
| pandas / numpy (installés par GX) | 2.3.3 / 2.2.6 | `spark/requirements.lock` | |
| PyYAML / pytest | 6.0.4 / 9.2.0 | `spark/requirements.txt` | |

`spark/requirements.lock` contient le `pip freeze` complet de l'image.

**Pourquoi Spark 3.5 et pas 4.x :** c'est l'exigence du sujet, et l'écosystème du
volet 3 (Airflow et ses providers) cible encore massivement Spark 3.5. Delta 3.3.x est la
dernière ligne Delta construite pour Spark 3.5. Les lignes 4.x de Delta exigent Spark 4.

**Pourquoi des jars intégrés à l'image** plutôt que `--packages` à l'exécution : un
démarrage hors ligne et reproductible. Le DNS de Docker Desktop a été instable pendant
le développement, et une résolution Maven à chaque lancement aurait fait échouer les
jobs. Les jars sont résolus une fois par Ivy au build (`spark/install_jars.sh`), avec
les dépendances transitives exactes, et seuls ceux absents de `/opt/spark/jars` sont
copiés.

**pyspark n'est pas installé par pip** : l'image fournit `/opt/spark/python` (dans le
`PYTHONPATH`). `delta-spark` est installé avec `--no-deps`, sinon pip tirerait un
second pyspark.

**À vérifier par le volet 2 (non testé ici) :** `pyspark.ml` (MLlib) avec numpy 2.2.6,
et la version de MLflow compatible avec Python 3.10.

## Garantie « aucune perte, aucun doublon » dans Bronze

Pour chaque micro-lot, la source Kafka de Structured Streaming écrit **d'abord** les
plages d'offsets du lot dans le *offset log* du checkpoint
(`/lakehouse/checkpoints/bronze/offsets/<n>`). Le lot est ensuite exécuté, et le puits
Delta valide l'écriture dans **une transaction atomique** qui porte l'identifiant de
la requête et le numéro de lot. Le lot n'est marqué terminé (*commit log*) qu'après
cette validation.

- **Crash avant la transaction Delta** : au redémarrage, le lot `n` est rejoué avec
  exactement les mêmes offsets (lus dans le checkpoint). Rien n'a été écrit, donc rien
  n'est perdu ni dupliqué.
- **Crash après la transaction Delta mais avant le commit log** : le lot `n` est
  rejoué, mais le puits Delta voit dans le journal de la table que la transaction
  `(queryId, n)` est déjà validée. Il ignore donc la réécriture (puits idempotent).
- **Les offsets sont contigus** dans une partition (pas de transactions Kafka) :
  `count = count(distinct offset) = max − min + 1` prouve qu'il n'y a ni trou ni doublon.

Vérifié par `bin/job bronze-check` sur 6 837 903 lignes et 15 partitions (0 trou,
0 doublon, chaque partition commence à l'offset 0 de Kafka).

**Limite** : la garantie vaut tant que les offsets lus sont encore dans Kafka. Si Bronze
est arrêté plus longtemps que la rétention (24 h depuis le 03/12, 168 h auparavant), `failOnDataLoss=true` fait échouer
le job de façon visible au lieu de perdre silencieusement des données.

## Silver : choix

- **Une seule requête de streaming pour les 5 entités** : le `foreachBatch` répartit
  par topic. Il y a un seul checkpoint, et une seule lecture de Bronze par lot.
- **Dédoublonnage** : `dropDuplicatesWithinWatermark` (Spark ≥ 3.5) sur
  `(did, collection, rkey, opération, rev)` avec un watermark de 15 min, puis un
  dédoublonnage résiduel dans le lot. La clé inclut l'opération et `rev`, pour ne pas
  confondre une création, sa mise à jour et sa suppression (qui partagent `did`,
  `collection` et `rkey`). Les doublons visés sont ceux de Jetstream : le curseur est
  inclusif, donc un même commit est reçu deux fois à chaque reconnexion.
- **État du dédoublonnage dans RocksDB** : avec le state store par défaut (en mémoire
  JVM), les exécuteurs de 1 Go tombaient en `OutOfMemoryError` pendant les rattrapages.
  RocksDB garde l'état hors heap, sur disque, avec une mémoire bornée (256 Mo).
- **Écritures idempotentes** (`txnAppId`/`txnVersion`) : un `foreachBatch` peut être
  rejoué après un crash. Delta ignore alors les écritures déjà validées pour ce numéro
  de lot. C'est testé dans `test_batch_processor_and_delete_propagation`.
- **Pas de MERGE en continu** : sur un portable, un MERGE par lot sur des tables de
  plusieurs dizaines de millions de lignes serait trop coûteux. Les suppressions sont
  propagées par un job batch séparé (`propagate-deletes`).

## Ressources (portable, VM Docker de 7,7 Go)

| Service | Limite (`.env`) | Remarque |
|---|---|---|
| kafka | 1 Go (heap 512 Mo) | |
| kafka-ui | 384 Mo | facultatif |
| producer | 256 Mo | ~110-150 Mo observés |
| metastore-db | 256 Mo | |
| spark-master | 2,5 Go | master + **drivers** (mode client) |
| spark-worker | 3 Go, dont 2 Go de heap pour les exécuteurs | le reste couvre le hors heap JVM, RocksDB et les processus Python (UDF) |

Mode recommandé : `bin/stream start pipeline`, qui fait tourner Bronze et Silver dans
**une seule** application Spark (un driver et un exécuteur de 1,5 Go). C'est environ
2 Go de moins qu'avec deux applications séparées. Mesuré : avec deux applications, les
deux conteneurs Spark plafonnaient à leur limite.
