# Volet 1 : volumétrie, stockage et latence

Toutes les valeurs ci-dessous ont été **mesurées** sur la stack du dépôt, sur le second
PC, le 02/12/2026. Les sorties brutes sont dans `mesures/`. Une valeur reprise du
premier PC est signalée comme telle.

## 1. Méthode

| Mesure | Source | Commande | Fichier brut |
|---|---|---|---|
| Débit réel du réseau, taille des messages | `bronze.events`, compté par **heure d'événement** (`time_us` Jetstream) | `bin/job volumetry --to 2026-12-02T02:00:00Z` | `mesures/volumetrie_bronze_20261202T1955.*` |
| Compression Kafka, débit du producteur | relevés de `/metrics` du producteur + taille des segments Kafka (`kafka-log-dirs.sh`) toutes les 120 s | `python scripts/measure_volume.py --hours 1 --every-s 120` | `mesures/volumetrie_20261202T1919.*` |
| Taille Delta Bronze/Silver | `DESCRIBE DETAIL` + `count(*)` | voir §4 | ce document |
| Latence | colonnes `time_us`, `ingest_ts`, `silver_ts` de Silver | requête du §5 | ce document |

Compter par heure d'événement rend la mesure **indépendante des coupures**. Après un
arrêt, le producteur reprend à son curseur et rattrape ; chaque heure d'événement finit
donc complète dans Bronze. Les 3 heures retenues ont justement été rattrapées en partie
après un arrêt de 19 h (§6). `measure_volume.py` mesure en revanche ce que le producteur
écrit **pendant** la mesure. Lancée pendant ce rattrapage, elle donne le débit de
rattrapage, pas celui du réseau. Ses rapports octets bruts / octets disque (la
compression) restent valables.

## 2. Débit réel du réseau Bluesky (posts, likes, reposts, follows, suppressions)

3 heures complètes d'événements, du 01/12 23:00 au 02/12 02:00 UTC
(4 238 714 événements) :

| Topic | Événements | évt/s | Taille moy. brute (o) | Go/jour brut |
|---|---:|---:|---:|---:|
| bsky.likes | 2 906 829 | 269,2 | 614 | 14,28 |
| bsky.posts | 478 660 | 44,3 | 1 003 | 3,84 |
| bsky.reposts | 459 748 | 42,6 | 633 | 2,33 |
| bsky.follows | 226 923 | 21,0 | 507 | 0,92 |
| bsky.deletes | 166 554 | 15,4 | 285 | 0,38 |
| **Total** | **4 238 714** | **392,5** | **641** | **21,75** |

- Taille brute = octets UTF-8 du message Kafka : JSON Jetstream + `_ingest_ts` et
  `_source` ajoutés par le producteur.
- **≈ 34 M événements par jour** au débit mesuré.
- Le débit varie avec l'heure. Événements par heure : 1 519 866 (23:00), 1 385 933
  (00:00), 1 332 915 (01:00). Au premier PC, l'heure du 30/11 17:00-18:00 UTC en
  comptait 1 540 952, et le débit en direct se situait entre 380 et 430 évt/s. Ces
  3 heures de nuit (UTC) se situent plutôt dans le haut de la journée (voir ci-dessous).

**Profil sur 35 heures complètes** (01/12 23:00 → 03/12 09:00 UTC, mesuré le 03/12,
`mesures/volumetrie_bronze_20261203T1021.*`) : 42 279 040 événements, sans aucune heure
vide malgré deux coupures (19 h et 21 h) rattrapées depuis le curseur.

| Topic | évt/s (moyenne 35 h) |
|---|---:|
| bsky.likes | 227,6 |
| bsky.posts | 39,6 |
| bsky.reposts | 35,1 |
| bsky.follows | 19,6 |
| bsky.deletes | 13,6 |
| **Total** | **335,5**, soit **≈ 29 M événements par jour** |

Le cycle quotidien est net : maximum ≈ 1,57 M événements par heure (16:00-21:00 UTC,
après-midi aux États-Unis), minimum ≈ 0,81 M (09:00 UTC), soit un rapport d'environ 2.
Les 3 heures du tableau ci-dessus (23:00-02:00 UTC) sont au-dessus de la moyenne ; les
valeurs par jour de ce document, calculées sur 392,5 évt/s, sont donc des **majorants**
d'environ 17 %.

## 3. Compression Kafka (zstd, côté producteur)

1 h de relevés (31 relevés, 4 184 988 messages écrits pendant le rattrapage) :

| Topic | Octets bruts / octets disque Kafka |
|---|---:|
| bsky.likes | 3,53 |
| bsky.reposts | 2,55 |
| bsky.posts | 2,49 |
| bsky.follows | 2,43 |
| bsky.deletes | 1,89 |
| **Total** | **3,08** |

Les likes, très répétitifs (mêmes clés JSON, mêmes collections), se compressent le
mieux. Les suppressions, courtes et faites surtout d'identifiants, le moins bien.
Le débit de cette heure (1 162 évt/s en moyenne) est celui du **rattrapage**,
environ 2,9 fois le temps réel. Il ne s'agit pas du débit du réseau.

## 4. Stockage par jour, au débit mesuré (392,5 évt/s)

| Couche | Taille unitaire mesurée | Go/jour | Remarque |
|---|---|---:|---|
| JSON brut (référence) | 641 o/évt | 21,8 | n'est stocké nulle part tel quel |
| Kafka (zstd) | 21,75 / 3,08 | **≈ 7,1** | rétention 24 h depuis le 03/12 (7 jours avant : ≈ 50 Go en régime établi) |
| Bronze Delta (Parquet) | 295,2 o/ligne (1,72 Go pour 5 827 279 lignes) | **≈ 10,0** | conservé sans limite (rétention : volet 3) |
| Silver Delta (5 tables) | 387,2 o/ligne (2,23 Go pour 5 760 144 lignes) | **≈ 13,1** | mesuré **avant** `optimize` (929 fichiers par table) |

Détail Silver (lignes des 3 heures du §2, taille par ligne sur toute la table) :

| Table | o/ligne | lignes/s | Go/jour |
|---|---:|---:|---:|
| silver.likes | 397,2 | 268,1 | 9,20 |
| silver.posts | 425,9 | 44,1 | 1,62 |
| silver.reposts | 423,9 | 42,4 | 1,55 |
| silver.follows | 276,3 | 20,9 | 0,50 |
| silver.deletes | 146,1 | 15,4 | 0,19 |

- Une ligne Silver est **plus lourde** qu'une ligne Bronze, alors qu'elle contient moins
  d'information. Les identifiants pseudonymisés sont des HMAC hexadécimaux de
  64 caractères : aléatoires, ils ne se compressent presque pas, contrairement aux DID
  en clair (`did:plc:…`) et au JSON répétitif.
- `optimize` réduit le nombre de fichiers, mais les anciennes versions restent sur
  disque tant que `VACUUM` n'est pas lancé (volet 3). L'espace physique occupé dépasse
  donc la taille Delta courante.
- **Capacité disque** : Kafka, Bronze et Silver écrivent au total **≈ 30 Go/jour** au
  démarrage, et Kafka se stabilise vers 50 Go après 7 jours. Le 02/12 au soir, le
  disque C: du second PC n'avait plus que **≈ 49 Go libres**, et le disque virtuel de
  Docker occupait 29 Go (images 15,9 Go, volumes 9,8 Go, cache de build 7,5 Go). **Ne
  pas laisser la stack tourner plusieurs jours sans surveiller l'espace disque.** Le
  03/12, après 35 h de données, C: n'avait plus que 11 Go libres (`docker_data.vhdx` à
  78 Go ; dans la VM : Kafka 8,2 Go, Bronze 13 Go, Silver 11 Go).
- **Décision du 03/12 : mode académique par défaut** (`exploitation.md`, section
  « Taille du jeu de données ») : 10 % des comptes (12,1 % des octets mesurés) pendant
  12 h, soit **≈ 1,7 Go au total**, et rétention Kafka de 24 h avec rotation des
  segments toutes les 6 h. Les mesures de ce document restent celles du réseau entier.

## 5. Latence de bout en bout (Jetstream → Silver)

Mesurée sur les lignes écrites **en direct**, sans retard à rattraper : événements du
01/12 de 22:40 à 00:03 UTC, soit 2 102 232 lignes Silver. `time_us` est l'instant vu
par le relais Jetstream, `ingest_ts` la réception par le producteur, `silver_ts`
l'écriture dans Silver.

| Table | Lignes | Producteur p50 / p99 (s) | Kafka → Silver p50 / p95 (s) | **Bout en bout p50 / p95 / p99 (s)** | Max (s) |
|---|---:|---|---|---|---:|
| posts | 244 026 | 0,2 / 0,6 | 64,0 / 92,3 | **64,2 / 92,5 / 103,0** | 155,8 |
| likes | 1 434 678 | 0,2 / 0,6 | 69,6 / 96,9 | **69,8 / 97,1 / 110,5** | 159,8 |
| reposts | 227 196 | 0,2 / 0,6 | 73,7 / 101,2 | **73,9 / 101,4 / 118,1** | 163,3 |
| follows | 111 873 | 0,2 / 0,6 | 78,6 / 106,9 | **78,8 / 107,1 / 162,7** | 200,9 |
| deletes | 84 459 | 0,2 / 0,5 | 80,1 / 107,9 | **80,3 / 108,1 / 153,7** | 205,6 |

- La latence vient presque entièrement de Spark. Le producteur ajoute 0,2 s en médiane.
  Côté Spark, elle se décompose ainsi :
  - attente du déclencheur Bronze (30 s) ;
  - attente du déclencheur Silver (60 s) ;
  - durée du lot Silver (20 à 45 s mesurés).
- L'écart entre tables vient de l'ordre de traitement dans un lot : posts, likes,
  reposts, follows, puis deletes. Chaque table est écrite à la suite.
- **Conséquence pour le volet 2** : un post est visible dans Silver environ 1 à 2 min
  après sa création. Ses likes des 10 premières minutes sont tous dans Silver environ
  12 min après la création du post (p99 : environ 2 min de délai). Un scoring à T+10
  doit donc attendre environ 2 min de plus, ou travailler sur `event_ts` avec un
  watermark de cet ordre.

Requête (exécutée avec `bin/job sql`, une par table) :

```sql
SELECT count(*),
       percentile_approx((unix_micros(ingest_ts) - time_us) / 1e6, 0.5)              AS producteur_p50,
       percentile_approx((unix_micros(silver_ts) - unix_micros(ingest_ts)) / 1e6, 0.5) AS spark_p50,
       percentile_approx((unix_micros(silver_ts) - time_us) / 1e6, array(0.5, 0.95, 0.99)) AS bout_en_bout
FROM silver.likes
WHERE event_ts >= '2026-12-01 22:40:00' AND event_ts < '2026-12-02 00:03:00'
```

## 6. Rattrapage après un arrêt de 19 h (02/12)

Le PC a été éteint du 02/12 00:05 au 02/12 19:19 UTC. Au redémarrage :

- le producteur reprend à son curseur (`lag_s` = 69 000 s, soit 19,2 h) ;
- débit de rattrapage du producteur : 900 à 4 500 évt/s selon le débit servi par
  Jetstream, 1 162 évt/s en moyenne sur 1 h, soit environ 2,9 fois le temps réel ;
- Silver suit à 2 600 à 6 200 lignes/s (lots de 95 000 à 230 000 lignes en 29 à
  37 s). Ce n'est pas le goulot : il suit le producteur ;
- pendant le rattrapage, `bin/job bronze-check` donne 0 trou et 0 doublon sur les
  15 partitions. `bin/job reconcile` donne un écart de 0,0 % sur les 5 topics
  (6 153 489 lignes Bronze considérées = 15 056 doublons + 6 129 948 Silver + 8 485
  quarantaine).

## 7. Contenu des posts (`silver.posts`, 625 344 lignes, 01/12 22:20 → 02/12 02:00 UTC)

| Indicateur | Valeur |
|---|---:|
| réponses (`is_reply`) | 47,2 % |
| citations (`quote_uri` non NULL) | 7,8 % |
| sans `langs` | 11,2 % |
| avec média (`has_media`) | 15,3 % |
| mises à jour (`operation = 'update'`) | 0,118 % |

La part sans `langs` varie selon la période : 21,7 % mesurés au premier PC (30/11).
Le volet 2 doit donc prévoir une catégorie « langue inconnue ».

## 8. Reproduire

```bash
docker compose exec -e SPARK_MODE=local spark-master bin/job volumetry --from 2026-12-01T23:00:00Z --to 2026-12-02T02:00:00Z
.venv/Scripts/python scripts/measure_volume.py --hours 1 --every-s 120 --out docs/volet1/mesures
docker compose exec -e SPARK_MODE=local spark-master bin/job reconcile
```

Si le conteneur `spark-master` manque de marge mémoire (le pipeline y tourne), lancer
le même job dans un conteneur à part, sur le même réseau et le même volume :

```bash
docker run --rm --network bluebuzz -m 2g -v bluebuzz_lakehouse:/lakehouse -v "${PWD}:/app" -w /app \
  -e SPARK_MODE=local -e SPARK_DRIVER_MEMORY=1200m -e METASTORE_DB_PASSWORD=<valeur de .env> \
  bluebuzz/spark:3.5.10-delta3.3.3 bin/job volumetry
```

Ajouter `-e PSEUDO_HMAC_KEY=… -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092` pour `reconcile`.
