# Prompt de reprise : volet 1 de BlueBuzz (à coller dans Claude Code sur le nouveau PC)

---

Tu reprends le **volet 1** du projet académique BlueBuzz (« Processus Décisionnel
BigData », trinôme), commencé sur un autre PC et interrompu car la machine était trop
lente. Le dépôt cloné contient tout le code, la documentation et l'historique Git.

**Lis d'abord, dans cet ordre :** `docs/ETAT_AVANCEMENT_VOLET1.md` (ce qui est fait,
vérifié, non vérifié, et ce qui reste), `README.md` (démarrage), puis `docs/volet1/`
(surtout `choix_techniques.md`, `contrat_silver.md`, `exploitation.md`).

## Contexte (résumé)

- Sujet : détection précoce de la viralité des posts Bluesky. Question ML (volet 2) :
  à partir des 10 premières minutes d'engagement, un post sera-t-il dans le top 1 %
  d'engagement à H+1 ?
- Architecture imposée : **Kappa** (un journal Kafka unique, retraitement par rejeu)
  et **médaillon** Bronze → Silver → Gold sur **Delta Lake**.
- Périmètre du volet 1 (Othmane) : ingestion Jetstream → Kafka ; Bronze ; Silver avec
  Great Expectations à l'entrée ; pseudonymisation et propagation des suppressions ;
  démonstration du rejeu Kappa ; OPTIMIZE ; contrats d'interface ; **prompt de
  passation pour le volet 2**.
- **Hors périmètre, à ne pas faire même partiellement** :
  - volet 2 (Ramzi) : Gold, engagement, cube, features, MLlib, MLflow ;
  - volet 3 (Siham) : Airflow et DAG, Superset, Grafana, Prometheus (serveur),
    OpenMetadata, rétention/`VACUUM`, effacement RGPD sur demande, registre, AIPD, et
    leurs services Docker.

  On expose seulement des interfaces : commandes CLI `bin/job …`, `/metrics`, schémas
  documentés.

## Stack (déjà en place dans le dépôt)

- Kafka 3.8.0 (KRaft), kafka-ui v0.7.2, producteur Python 3.13.5
  (`ingestion/producer.py`), Spark 3.5.10 standalone (1 master + 1 worker), Delta 3.3.3,
  spark-sql-kafka 3.5.10, Great Expectations 1.25.0, metastore Hive 2.3 sur Postgres
  18.6. Image `bluebuzz/spark:3.5.10-delta3.3.3` (`spark/Dockerfile`).
- Jobs : `docker compose exec spark-master bin/job <commande>` (voir `bin/job --help`) ;
  streaming supervisé : `bin/stream start|stop|status pipeline` (Bronze + Silver dans une
  seule appli, relancé automatiquement par `AUTOSTART_STREAMS=pipeline`).
- Tests : `.venv/Scripts/python -m pytest` (hors Spark) et
  `docker compose exec spark-master bin/test-spark`.

## Règles de travail (obligatoires, inchangées)

1. Explore le dépôt et l'état, propose un plan des étapes restantes et **attends ma
   validation** avant d'écrire du code.
2. Avance par étapes : exécute réellement, vérifie (logs, comptages, lecture des
   tables), résume, donne la commande exacte pour que je vérifie moi-même, puis fais un
   commit Git clair.
3. N'invente jamais un format, une option, une API ni une compatibilité : vérifie dans
   la doc officielle ou par un test. Si tu ne peux pas vérifier, dis-le.
4. Versions épinglées. Ne change pas de version sans le justifier.
5. Ne supprime, n'écrase ni ne renomme aucun fichier existant sans me montrer le
   changement et attendre ma confirmation.
6. Pas de secret en dur (`.env` ignoré par Git, `.env.example` à jour).
7. Commits sous mon identité Git, **sans** ligne `Co-Authored-By`. Ne pousse que quand
   je le demande.

## Première chose à faire

1. Copier `.env.example` vers `.env` et y mettre **la même `PSEUDO_HMAC_KEY` que sur
   l'ancien PC** (je te la fournirai) et un `METASTORE_DB_PASSWORD`. Ajuster les
   limites RAM à la machine (`SPARK_WORKER_MEM_LIMIT`, `SPARK_WORKER_MEMORY`,
   `SPARK_MASTER_MEM_LIMIT`, `PIPELINE_EXECUTOR_MEMORY`, `PIPELINE_CORES`…).
2. `docker compose build && docker compose up -d` ; vérifier `docker compose ps`,
   `curl localhost:9108/metrics`, `bin/stream status`, puis le 1er lot Silver dans
   `/lakehouse/logs/pipeline.log`.
3. Si `data/sample/` a été copié : vérifier son intégrité (`pytest tests/test_sample.py`).

## Ce qui reste (détail dans `docs/ETAT_AVANCEMENT_VOLET1.md`)

1. Exécuter et corriger si besoin les commandes écrites mais pas vérifiées :
   `validate-silver` (corrigée, jamais réussie), `optimize`, `reconcile`, `volumetry`.
2. Mesure longue de volumétrie (≥ 3 h sans coupure) + `bin/job volumetry`. Créer
   `docs/volet1/volumetrie.md` (évt/s, taille moyenne, Go/jour par topic, compression
   Kafka, taille Delta, latence Jetstream → Silver).
3. Compléter les taux de rejet observés dans `docs/volet1/qualite.md` ; vérifier
   `contrat_silver.md` contre `DESCRIBE TABLE`.
4. Test de bout en bout chiffré (producteur → Kafka → Bronze → Silver, avec `reconcile`).
5. Optionnel, à me proposer d'abord : refaire la démo Kappa sur le nouveau PC
   (`bin/job replay --version v2 --from … --until …` + `compare`) pour actualiser les
   chiffres de `docs/volet1/kappa.md`.
6. **Dernière étape obligatoire** : écrire `docs/handoff/PROMPT_VOLET2_RAMZI.md`, un
   prompt autonome pour le Claude Code de Ramzi, qui contient :
   - le contexte projet et les exigences du volet 2 : au moins un modèle Spark MLlib
     entraîné et évalué avec feature engineering, un cube Spark SQL, des tables Gold
     métier, un suivi MLflow ;
   - l'état réel du volet 1 (faits vérifiés uniquement) ;
   - le contrat Silver (`docs/volet1/contrat_silver.md`) avec latence, volumétrie et
     exemple de jointure like → post ;
   - son périmètre :
     - Gold : `post_engagement` à T+5/10/30/60 min, `ml_features`, `fact_activity`
       (CUBE/ROLLUP heure × langue × type d'événement × hashtag), `predictions` ;
     - label « top 1 % à H+1 » ;
     - LogisticRegression + GBTClassifier, split temporel, PR-AUC, précision au top-k ;
     - MLflow (suivi + registre) ;
     - scoring en continu ;
     - exposition du cube via le Spark Thrift Server, sans dashboards ;
   - le hors périmètre (volet 3) ;
   - les mêmes règles de travail ;
   - **l'obligation pour lui d'écrire à son tour `docs/handoff/PROMPT_VOLET3_SIHAM.md`**
     sur le même modèle (contexte, état des volets 1 et 2, contrats Silver/Gold,
     commandes CLI à orchestrer, ports et `/metrics`, périmètre du volet 3 : compose
     final avec profils, DAG Airflow de bout en bout, Superset, Grafana, OpenMetadata,
     sécurité, RGPD, démo en direct ; règles ; points d'attention).

   Mentionne-y les points d'attention connus : `embed.gallery` non compté dans
   `has_media`, champ `via` absent de Silver, posts sans `langs`, MLlib + numpy 2.2.6
   non vérifiés.

   Relis ensuite ce prompt comme quelqu'un qui découvre le dépôt.

---
