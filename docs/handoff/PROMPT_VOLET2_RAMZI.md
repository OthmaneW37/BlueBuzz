# Prompt de passation : volet 2 de BlueBuzz (Ramzi)

À coller tel quel dans Claude Code, à la racine du dépôt cloné.

---

Tu prends en charge le **volet 2** du projet académique BlueBuzz (« Processus
décisionnel Big Data », trinôme). Le volet 1 (Othmane) est terminé : il fournit des
tables Silver propres, pseudonymisées et documentées. Ton travail commence **à partir de
Silver** et s'arrête avant l'orchestration et la visualisation (volet 3, Siham).

**Lis d'abord, dans cet ordre :**
1. `README.md` (démarrage de la stack, **import du jeu de données**) ;
2. `docs/volet1/contrat_silver.md` (**ton contrat d'entrée**) et
   `docs/volet1/jeu_de_donnees.md` (le jeu que tu reçois : fenêtre, échantillon, limites) ;
3. `docs/volet1/volumetrie.md` (débits, latence, volumes) ;
4. `docs/volet1/exploitation.md` (commandes, ressources, incidents) ;
5. `docs/volet1/qualite.md`, `pseudonymisation.md`, `kappa.md` ;
6. `docs/ETAT_AVANCEMENT_VOLET1.md` (ce qui a été vérifié, et comment).

## 1. Contexte

- **Sujet** : détection précoce de la viralité des posts Bluesky.
- **Question ML** : à partir des 10 premières minutes d'engagement d'un post, sera-t-il
  dans le **top 1 % d'engagement à H+1** ?
- **Architecture imposée** : **Kappa** (un journal Kafka unique ; on retraite en
  rejouant Kafka) et **médaillon** Bronze → Silver → **Gold** sur **Delta Lake**.
- **Exigences du volet 2** (minimum attendu par l'enseignant) :
  - des tables **Gold** métier ;
  - un **cube Spark SQL** (CUBE/ROLLUP) ;
  - au moins un **modèle Spark MLlib** entraîné et évalué, avec du feature engineering ;
  - un suivi **MLflow**.

## 2. Ce que le volet 1 fournit (faits vérifiés)

Tout ce qui suit a été exécuté et mesuré sur la stack du dépôt. Les preuves sont dans
`docs/ETAT_AVANCEMENT_VOLET1.md`.

**Stack (versions épinglées)**
- Kafka 3.8.0 (KRaft), kafka-ui v0.7.2, producteur Python (`ingestion/`).
- Spark 3.5.10 standalone (1 master + 1 worker), Delta Lake 3.3.3,
  spark-sql-kafka 3.5.10.
- Metastore Hive 2.3 sur Postgres 18.6. Les tables sont des tables Delta **externes**
  sous `/lakehouse` (volume Docker `bluebuzz_lakehouse`).
- Image `bluebuzz/spark:3.5.10-delta3.3.3` : Python 3.10.12, numpy 2.2.6, pandas
  2.3.3, Great Expectations 1.25.0. **MLflow n'est pas installé** : c'est à toi de
  l'ajouter (version épinglée, dans `spark/Dockerfile` ou dans un service à part).
- **MLlib + numpy 2.2.6** : vérifié le 02/12/2026 dans l'image sur des données
  synthétiques (2 000 lignes) : `LogisticRegression` et `GBTClassifier` s'entraînent,
  `BinaryClassificationEvaluator(metricName="areaUnderPR")` fonctionne. Non vérifié sur
  de vraies features.
- **Thrift Server** : présent dans l'image (`/opt/spark/sbin/start-thriftserver.sh`,
  jar `spark-hive-thriftserver_2.12-3.5.10`, `hive-jdbc-2.3.9`). Il n'a **jamais été
  démarré** avec ce metastore : à vérifier par toi.

**Données**
- Le producteur lit Jetstream (posts, likes, reposts, follows, et les suppressions de
  ces 4 collections) et écrit dans 5 topics Kafka `bsky.*` (zstd, `acks=all`,
  idempotent, rétention 24 h). Il reprend à son curseur après une coupure
  (reprise vérifiée après des arrêts de 2 h, 10 h, 19 h et 21 h).
- **Mode académique par défaut** (03/12) : `SAMPLE_PCT=10` (10 % des comptes, par
  hachage du DID, identique sur tous les PC) et `CAPTURE_HOURS=12` (12 h d'événements,
  puis le producteur se met au repos). Conséquences pour toi :
  - chaque post gardé a ses **likes et reposts complets** (gardés selon l'auteur du
    post visé, quel que soit l'auteur du like) ;
  - les **réponses et citations** suivent leur propre auteur : celles reçues par un post
    ne sont qu'un échantillon d'environ 10 %. Fonde plutôt l'engagement (et le label) sur
    likes + reposts, ou documente ce biais ;
  - les comptages globaux (posts par heure, etc.) valent environ 10 % du réseau.
  Détails et mesures : `docs/volet1/exploitation.md`, section « Taille du jeu de données ».
- `bronze.events` : copie brute de Kafka (exactement une fois, vérifié par
  `bin/job bronze-check` : 0 trou, 0 doublon). **DID en clair : ne pas l'utiliser.**
- 5 tables **Silver** : `silver.posts`, `silver.likes`, `silver.reposts`,
  `silver.follows`, `silver.deletes`. Elles sont alimentées en continu par le job
  `pipeline` (déclencheur Bronze 30 s, Silver 60 s), dédoublonnées, pseudonymisées
  (HMAC-SHA256) et contrôlées par Great Expectations à chaque lot. Les lignes rejetées
  vont dans `quarantine.*`, les statistiques dans `quality.*`.
- `bin/job reconcile` : Bronze = Silver + quarantaine + doublons (écart mesuré 0,0 %,
  y compris pendant l'écriture continue).
- **Incident du 03/12, corrigé** : pendant un rattrapage rapide, le dédoublonnage
  (watermark sur l'heure d'événement) a écarté 14,9 M lignes. Le watermark porte
  désormais sur `bronze_ts` (test de non-régression). Sur le PC d'Othmane, Silver est
  **incomplet** pour les heures d'événement du 02/12 16:00 au 03/12 08:00 UTC ; il est
  complet du 01/12 22:00 au 02/12 15:00. Sur un PC neuf, rien de tout ça ne te concerne.
  Si tu dois reconstituer une fenêtre : `bin/job backfill` (voir
  `docs/volet1/exploitation.md`).
- Taux de rejet : 0,137 % (5,56 M lignes, voir `docs/volet1/qualite.md`). Il s'agit
  presque uniquement de `created_at` en avance de plus de 10 min sur `event_ts`
  (horloge client).

**Volumétrie et latence** (détail dans `docs/volet1/volumetrie.md`)

- **≈ 392 évt/s** (3 heures complètes mesurées, 01/12 23:00 → 02/12 02:00 UTC), soit
  environ 34 M d'événements par jour :

  | Topic | évt/s |
  |---|---:|
  | likes | 269 |
  | posts | 44 |
  | reposts | 43 |
  | follows | 21 |
  | deletes | 15 |

  Le débit varie selon l'heure : 380 à 430 évt/s observés.
- **Stockage, réseau entier** : Kafka (zstd, ×3,1) ≈ 7 Go/jour ; Bronze ≈ 8-10 Go/jour ;
  Silver ≈ 13 Go/jour (avant `optimize`). C'est trop pour un portable : d'où le mode
  académique (10 % des comptes, 12 h), **≈ 1,7 Go au total**. Les débits ci-dessus sont
  ceux du réseau entier (avant échantillonnage).
- **Latence Jetstream → Silver** (en direct) : médiane 64 à 80 s, p95 92 à 108 s, p99
  103 à 163 s selon la table. Les likes des 10 premières minutes d'un post sont donc
  tous dans Silver environ 12 min après sa création. Un scoring à T+10 doit tenir
  compte de ces environ 2 min.
- **Posts** (01-02/12) : 47 % de réponses, 7,8 % de citations, 15 % avec média, 11 %
  sans `langs`.

## 3. Contrat d'entrée (résumé de `contrat_silver.md`)

- Lecture depuis n'importe quelle session Spark de l'image :
  `spark.table("silver.posts")`.
- **Horloge de référence : `event_ts`** (horodatage Jetstream). `created_at` est
  l'horloge du client, elle peut être fausse. Toutes les fenêtres T+5/10/30/60 et H+1
  doivent se calculer sur `event_ts`.
- Partition : `event_date` (date UTC de `event_ts`). Filtre toujours dessus.
- `did`, `*_did` et l'autorité des URI `at://…` sont des HMAC (64 caractères
  hexadécimaux). Les jointures restent exactes, car la même clé est utilisée partout.
- `silver.posts` : une ligne par création **et** par mise à jour (`operation` ∈
  {create, update}, clé `(did, rkey, rev)`). Pour la naissance d'un post :
  `operation = 'create'`.
- `silver.likes` / `silver.reposts` : `subject_uri` = `silver.posts.uri` ; filtrer
  `subject_collection = 'app.bsky.feed.post'`.
- Réponses : `silver.posts.is_reply`, `reply_parent_uri`, `reply_root_uri`. Citations :
  `quote_uri`.

Exemple vérifié par le test `test_like_to_post_join_after_pseudonymization` :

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

## 4. Ton périmètre (volet 2)

**Conventions du dépôt** :
- jobs PySpark dans `bluebuzz/`, enregistrés dans `bluebuzz/cli.py` et lancés par
  `docker compose exec spark-master bin/job <commande>` ;
- tables Delta **externes** enregistrées dans le metastore (voir `bluebuzz/tables.py`
  et `register_table` dans `bluebuzz/spark.py`). Pour Gold : base `gold`, chemins sous
  `/lakehouse/gold/` (emplacement prévu dans `docker-compose.yml`) ;
- tests Spark dans `tests/spark/`, lancés par `bin/test-spark` ; tests hors Spark dans
  `tests/`, lancés par `pytest` ;
- documentation dans `docs/volet2/` ; mesures brutes dans `docs/volet2/mesures/`.

**Avoir les données : importe le jeu du volet 1 (recommandé, pas d'ingestion)**.
Othmane te transmet hors de Git l'archive
`bluebuzz-silver-20261202-12h-10pct.tar.gz` (365 Mo). Elle contient `silver.*`,
`quarantine.*` et `quality.*` pour les événements du 02/12/2026 de 04:00 à 16:00 UTC,
avec 10 % des comptes : 160 029 posts, 898 695 likes, 144 670 reposts, 73 172 follows et
46 432 deletes.
- Procédure : `README.md`, section « Volets 2 et 3 : démarrer depuis le jeu de données »
  (`AUTOSTART_STREAMS=` vide, `docker compose up -d spark-master spark-worker` sans le
  producteur, puis `bin/job dataset-import`).
- Échantillonnage et limites : `docs/volet1/jeu_de_donnees.md`. **Lis les limites avant
  de définir le label** :
  - les likes et reposts reçus par un post du jeu sont **complets** ;
  - les réponses et citations reçues ne représentent qu'environ 10 % ;
  - 52 % des likes visent un post publié avant 04:00, donc absent du jeu ;
  - un post publié après 15:00 n'a pas H+1 complet.
- C'est assez pour un label « top 1 % à H+1 » : 140 804 posts publiés entre 04:00 et
  15:00 (mesuré, dont 59 250 réponses), donc environ 1 400 positifs. C'est aussi assez pour un split temporel,
  par exemple entraînement sur 04:00-12:00 et test sur 12:00-15:00.

*Alternative* : capturer toi-même 12 h (`README.md`, §2 bis : curseur 13 h dans le passé
**avant** le premier démarrage du producteur, 10 % des comptes, ≈ 1,7 Go). Ne mélange pas
cette capture avec le jeu importé : les comptes échantillonnés diffèrent et, sans la même
`PSEUDO_HMAC_KEY`, les pseudonymes aussi. L'échantillon `data/sample/` (1 h, réseau
entier) sert aux tests et au plan B, pas à l'entraînement. Ne repasse au réseau entier
(`SAMPLE_PCT=100`) qu'en connaissance de cause : ≈ 28 Go par jour.

1. **Gold `post_engagement`** : pour chaque post créé, l'engagement à T+5, T+10, T+30
   et T+60 min (likes, reposts, réponses, citations), calculé sur `event_ts`.
2. **Label « top 1 % à H+1 »** : définis et documente précisément :
   - la mesure d'engagement retenue ;
   - la population (posts observés pendant au moins 1 h, langues, réponses incluses ou
     non) ;
   - la période de référence du percentile (par heure, par jour ou globale).
3. **Gold `ml_features`** : uniquement des features disponibles **à T+10 min** (pas de
   fuite d'information) : engagement à T+5/T+10, vitesse, caractéristiques du post
   (longueur, médias, liens, hashtags, langue, réponse/citation), historique de
   l'auteur calculé **avant** le post.
4. **Modèles MLlib** :
   - `LogisticRegression` et `GBTClassifier` ;
   - **split temporel** (pas de split aléatoire) ;
   - classes très déséquilibrées (1 %) : pondération ou sous-échantillonnage, à
     justifier ;
   - métriques : **PR-AUC** et **précision au top-k**.
5. **MLflow** : suivi des runs (paramètres, métriques, artefacts) et **registre de
   modèles**.
6. **Gold `predictions`** : scoring **en continu** (Structured Streaming) des posts qui
   atteignent T+10 min.
7. **Gold `fact_activity`** + cube : CUBE/ROLLUP heure × langue × type d'événement ×
   hashtag, exposé par le **Spark Thrift Server** (JDBC). Aucun dashboard : c'est le
   volet 3.
8. Le contrat Gold (`docs/volet2/contrat_gold.md`, sur le modèle de
   `contrat_silver.md`) et la documentation de tes choix (`docs/volet2/`).
9. **Dernière étape obligatoire** : `docs/handoff/PROMPT_VOLET3_SIHAM.md` (voir §7).

## 5. Hors périmètre : volet 3 (Siham), à ne pas faire même partiellement

Airflow et les DAG, Superset, Grafana, serveur Prometheus, OpenMetadata,
rétention/`VACUUM`, effacement RGPD sur demande, registre des traitements, AIPD, et les
services Docker correspondants.

Toi, tu exposes seulement des **interfaces** : commandes CLI (sur le modèle de
`bin/job …`), schémas Gold documentés, éventuellement des métriques.

Ne modifie pas la logique Silver. Si tu as besoin d'une colonne qui manque, documente
le besoin. Un changement de Silver passe par une nouvelle version de logique et un
rejeu Kappa (`docs/volet1/kappa.md`).

## 6. Règles de travail (obligatoires)

1. Explore le dépôt, propose un plan et **attends la validation** avant d'écrire du
   code.
2. Avance par étapes :
   - exécute réellement ;
   - vérifie (logs, comptages, lecture des tables) ;
   - résume ;
   - donne la commande exacte pour que l'utilisateur vérifie lui-même ;
   - fais un commit Git clair.
3. N'invente jamais un format, une option, une API ni une compatibilité. Vérifie dans
   la documentation officielle ou par un test, et dis-le si tu ne peux pas vérifier.
4. Versions épinglées. Ne change pas de version sans le justifier.
5. Ne supprime, n'écrase ni ne renomme aucun fichier existant sans montrer le
   changement et attendre la confirmation.
6. Pas de secret en dur (`.env` ignoré par Git, `.env.example` à jour).
7. Commits sous l'identité Git de l'utilisateur, **sans** ligne `Co-Authored-By`. Ne
   pousse que sur demande.

## 7. Obligation : écrire `docs/handoff/PROMPT_VOLET3_SIHAM.md`

Sur le même modèle que ce fichier, un prompt autonome pour le Claude Code de Siham,
avec :
- le contexte et l'état **vérifié** des volets 1 et 2 ;
- les contrats Silver et Gold ;
- les commandes CLI à orchestrer et leur fréquence (celles du volet 1 sont dans
  `docs/volet1/exploitation.md`) ;
- les ports et les endpoints `/metrics` ;
- le périmètre du volet 3 :
  - compose final avec profils ;
  - DAG Airflow de bout en bout ;
  - Superset ;
  - Grafana/Prometheus ;
  - OpenMetadata ;
  - sécurité ;
  - RGPD (effacement, rétention/`VACUUM`, registre, AIPD) ;
  - démo en direct ;
- les mêmes règles de travail ;
- les points d'attention ;
- **comment Siham obtient les données sans rien recalculer**. Tu exportes ton lakehouse
  avec
  `docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-export --name bluebuzz-volet2 --include 'gold.*'`
  (ajoute les autres bases que tu crées, par exemple `'features.*'`). Tu lui transmets
  `data/datasets/bluebuzz-volet2.tar.gz` hors de Git. Elle l'importe avec
  `bin/job dataset-import` (procédure du `README.md`). Tes tables Gold doivent être des
  tables Delta **sous `/lakehouse`** (`/lakehouse/gold/...`), sinon l'export les
  refuse. Les modèles MLflow (artefacts, registre) ne sont **pas** dans l'archive :
  documente comment les transmettre.

Relis-le ensuite comme quelqu'un qui découvre le dépôt.

## 8. Points d'attention connus

- **Ressources** (VM Docker d'environ 8 Go, worker Spark avec 2 Go de heap) : pendant
  que le pipeline tourne, un job en mode standalone attend des ressources. Lance les
  batchs avec `docker compose exec -e SPARK_MODE=local spark-master bin/job …`
  (`local[*]` dans le conteneur master, limité par `SPARK_MASTER_MEM_LIMIT`). Prévois
  la RAM de MLflow et du Thrift Server, et ajuste `.env` si la machine le permet.
- **Suppressions** : `bin/job propagate-deletes` retire de Silver les posts et les likes
  supprimés par leur auteur (y compris les « unlike »). Les comptes d'engagement
  recalculés plus tard peuvent donc **baisser**. Choisis et documente si Gold fige
  l'engagement observé ou suit les suppressions. Les versions antérieures restent
  lisibles en *time travel* tant que `VACUUM` n'est pas lancé.
- `has_media` ne compte pas `app.bsky.embed.gallery` (environ 0,4 % des posts).
  Contournement : `has_media OR embed_type = 'app.bsky.embed.gallery'`.
- Le champ `via` des likes et reposts (le repost par lequel l'objet a été vu, environ
  14 % / 23 %) est **absent de Silver v1**. Il est utile pour la viralité et serait un
  bon candidat pour une logique v3 avec rejeu Kappa.
- 11 à 22 % des posts n'ont pas de `langs` selon la période (11,2 % le 01-02/12, 21,7 %
  le 30/11) : prévois une catégorie « langue inconnue ». Les `update` de posts sont
  rares (0,04 à 0,12 %).
- **Fenêtre H+1 et bords de données** : un post n'a un label que s'il a été observé
  pendant au moins 1 h. Exclus la dernière heure et les périodes de coupure (le
  producteur rattrape au curseur, donc les données en heure d'événement sont
  complètes, mais vérifie avec `bin/job volumetry`).
- **Clé HMAC** : chaque PC qui repart de zéro génère sa clé (`scripts/init_env.py`).
  Les pseudonymes diffèrent donc d'une machine à l'autre. Pour comparer des tables
  entre machines, partagez la même `PSEUDO_HMAC_KEY` hors de Git (`--hmac-key`).
- **Échantillon** `data/sample/` (1 h réelle) : pas dans Git (données personnelles).
  Il se recapture avec `scripts/capture_sample.py` (voir `README.md`, §5).
- **Docker Desktop sous Windows** peut refuser de démarrer après un arrêt du PC (sockets
  laissés dans `%LOCALAPPDATA%`). **Ne jamais choisir « Reset to factory defaults »**,
  qui efface les volumes. La procédure est dans `docs/volet1/exploitation.md`.
