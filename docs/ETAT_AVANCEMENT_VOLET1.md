# Volet 1 : état d'avancement (arrêt du 01/12/2026 sur le premier PC)

Le travail a été interrompu volontairement : le portable était trop lent (VM Docker de
7,7 Go). Il reprend sur un PC plus puissant avec `docs/handoff/PROMPT_REPRISE_VOLET1.md`.
Ce fichier distingue ce qui est **fait et vérifié**, ce qui est **écrit mais pas
vérifié**, et ce qui **reste à faire**.

## Fait et vérifié (exécuté réellement, chiffres mesurés)

| Étape | Livrable | Preuve |
|---|---|---|
| 2. Producteur durci | `ingestion/` (routage, curseur sans trou, `acks=all` + idempotence + zstd, DLQ, `/metrics`, logs JSON), conteneur `producer` | 22 tests ; arrêt propre `unflushed: 0` ; reprise sans trou après arrêt brutal (574 doublons, 0 trou) ; rattrapages réels après une coupure réseau d'environ 2 h et un arrêt de la machine d'environ 10 h |
| Compose | réseau `bluebuzz`, volumes nommés, limites RAM dans `.env`, Kafka persistant (`KAFKA_LOG_DIRS`, l'ancienne config écrivait dans `/tmp`), kafka-ui épinglé | en service |
| 3. Spark + Delta | image `bluebuzz/spark:3.5.10-delta3.3.3` (Spark 3.5.10, Delta 3.3.3, spark-sql-kafka 3.5.10, GX 1.25.0, metastore Hive sur Postgres 18.6) | `bin/job smoke` (tâches exécutées sur le worker, Delta, Kafka) + `smoke-read` (table relue depuis une nouvelle session) ; mode `local[*]` OK |
| 4. Bronze | `bronze.events` (Kafka → Delta, ajout seul, checkpoint) | `bin/job bronze-check` : 6 837 903 lignes, 15 partitions, 0 trou, 0 doublon |
| 5. Silver | 5 tables `silver.*`, schémas explicites, dédoublonnage (watermark, RocksDB), pseudonymisation HMAC, quarantaine, `quality.*` | tourne en continu (`bin/stream start pipeline`) ; ≈ 4,6 M lignes traitées ; rejets ≈ 0,14-0,17 % (surtout `created_at_not_future`) ; cohérence GX/Spark sur toutes les règles |
| 5. Suppressions | `bin/job propagate-deletes` | exécuté : 3 679 posts, 8 710 likes, 2 521 reposts et 1 899 follows retirés de Silver (297 s) |
| 6. GX en streaming | règles Spark ligne à ligne + suite GX par lot | test `test_gx_counts_match_spark_counts` + `quality.gx_results.consistent` |
| 7. Rejeu Kappa | `bin/job replay --version v2 --from … --until …`, `bin/job compare` | 1 535 624 événements uniques rejoués en 936 s (1 640 évt/s) ; comparaison v1/v2 entièrement expliquée (`docs/volet1/kappa.md`) |
| 8. Échantillon | `data/sample/` : 1 540 952 messages réels (30/11, 17:00-18:00 UTC), 189 Mo zstd, morceaux de moins de 48 Mo + `manifest.json` ; `scripts/replay_sample.py` | export = offsets Kafka attendus, topic par topic ; tests d'intégrité (sha256, relecture complète) |
| Tests | 31 tests hors Spark + 11 tests Spark | tous verts (`pytest`, `bin/test-spark`) |
| Docs | `docs/volet1/` : architecture (Mermaid), choix techniques et versions, ingestion, contrat Silver, qualité, pseudonymisation, Kappa, exploitation ; `README.md` (démarrage) | rédigées |

## Écrit mais PAS encore vérifié

- `bin/job validate-silver` (validation GX batch + Data Docs) : **1er essai en échec**
  (`gx.checkpoints` au lieu de `gx.checkpoint`). C'est corrigé d'après l'API vérifiée
  dans l'image (`gx.checkpoint.UpdateDataDocsAction`, `gx.Checkpoint(name,
  validation_definitions, actions, result_format)`), mais **pas relancé**.
- `bin/job optimize` (OPTIMIZE + Z-ORDER) : lancé, résultat non relevé avant l'arrêt.
- `bin/job reconcile` (Kafka ≈ Bronze ≈ Silver + quarantaine + doublons) : **jamais exécuté**.
- `bin/job volumetry` (volumétrie par heure d'événement depuis Bronze) : **jamais exécuté**.
- `AUTOSTART_STREAMS` (relance automatique du pipeline au démarrage de `spark-master`) :
  vérifié une fois (pipeline relancé après le redémarrage de Docker).

## Reste à faire

1. Sur le nouveau PC : `docker compose build && docker compose up -d`, puis vérifier
   que le pipeline tourne. Les volumes Docker ne sont pas transférés : Kafka, Bronze et
   Silver repartent de zéro. L'échantillon `data/sample/` permet de réinjecter une heure
   réelle (`scripts/replay_sample.py`).
2. Exécuter et corriger si besoin : `validate-silver`, `optimize`, `reconcile`,
   `volumetry`. Relancer `bin/test-spark`.
3. **Mesure longue de volumétrie** (au moins 3 h, producteur à jour, sans coupure) :
   `python scripts/measure_volume.py --hours 3` et `bin/job volumetry`. Écrire
   `docs/volet1/volumetrie.md` (évt/s, taille moyenne, Go/jour par topic, compression
   Kafka, taille Delta, latence Jetstream → Silver, part des réponses). **Ce fichier
   n'existe pas encore** ; il est référencé par d'autres docs.
   Repères déjà mesurés : ≈ 380-430 évt/s en direct (likes ≈ 265-285, posts ≈ 44-50,
   reposts ≈ 41-45, follows ≈ 20-33, deletes ≈ 10-40) ; message brut moyen ≈ 614 o
   (posts ≈ 970, likes ≈ 613) ; heure du 30/11 17:00-18:00 = 1 540 952 messages.
4. Compléter `docs/volet1/qualite.md` (section « Taux de rejet observés ») avec les
   chiffres de `quality.rejections`, et vérifier `contrat_silver.md` contre
   `DESCRIBE TABLE silver.*`.
5. Test de bout en bout chiffré (producteur → Kafka → Bronze → Silver, avec `reconcile`)
   et ses résultats dans la doc.
6. **Étape 9** : écrire `docs/handoff/PROMPT_VOLET2_RAMZI.md` (cahier des charges §10)
   à partir des faits vérifiés.
7. Décider si `data/sample/` va dans Git (voir plus bas), puis pousser.

## Points d'attention connus

- **`data/sample/` n'est PAS poussé sur GitHub** (189 Mo de données personnelles réelles :
  DID et textes). Il faut le copier à la main (clé USB, Drive privé) ou décider
  explicitement de le versionner (Git LFS ou dépôt privé).
- **Clé HMAC** : `.env` n'est pas versionné. Réutiliser la même `PSEUDO_HMAC_KEY` sur
  le nouveau PC et dans toute l'équipe, sinon les pseudonymes changent.
- `has_media` ne compte pas `app.bsky.embed.gallery` (0,4 % des posts, découvert après
  coup). Contournement pour le volet 2 : `has_media OR embed_type = 'app.bsky.embed.gallery'`.
- Les likes et reposts ont un champ `via` (14 % / 23 %), le repost par lequel l'objet a
  été vu, **absent de Silver v1**. Il est utile pour la viralité : bon candidat pour une
  logique v3 (changement de schéma + rejeu Kappa).
- 21,7 % des posts n'ont pas de `langs`. Les `update` de posts sont rares (≈ 0,04 %).
- Ressources : sur 7,7 Go, Silver traite ≈ 1 300-2 000 lignes/s en rattrapage ; le
  rejeu exige de mettre le pipeline en pause. Sur un PC plus puissant, augmenter
  `SPARK_WORKER_*`, `PIPELINE_*` et `SPARK_MASTER_MEM_LIMIT` dans `.env`.
- Kafka peut renvoyer des erreurs d'epoch transitoires (`FENCED_LEADER_EPOCH`) juste
  après un redémarrage brutal. Les scripts d'export réessaient.
