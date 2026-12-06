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

## Reprise sur le second PC (01/12/2026, soir) : vérifié

Volumes Docker neufs (Kafka, Bronze et Silver repartis de zéro), `.env` créé par
`scripts/init_env.py` avec une **clé HMAC neuve** (l'ancienne n'a pas été transmise ;
sans conséquence puisque Silver est recalculé, voir `volet1/pseudonymisation.md`).
Docker Desktop : VM de 7,6 Go, 12 CPU ; réglages RAM de `.env.example` inchangés.

| Commande | Résultat |
|---|---|
| `docker compose build && up -d` | OK. **Bug trouvé et corrigé** : sur un volume neuf, `/lakehouse/logs` n'existait pas et l'autostart échouait sans rien lancer (`spark/entrypoint.sh` crée maintenant le dossier). Relance automatique revérifiée après `docker compose up -d --force-recreate spark-master spark-worker` : pipeline supervisé en moins de 2 min |
| Échantillon `data/sample/` | **recapturé depuis Jetstream** (`scripts/capture_sample.py`, curseur `time_us`, fenêtre encore servie 29 h après) : 1 534 917 messages, 190 Mo, 0 doublon, aucune minute vide, 26 reconnexions ; `pytest tests/test_sample.py` vert |
| `bin/job validate-silver` | **OK** (exit 0, 70 s) : 5/5 tables validées, 0 attente en échec ; Data Docs générés |
| `bin/job optimize` | **OK** (exit 0, 86 s) : 11 tables compactées (ex. `bronze.events` 495 → 1 fichier) ; le streaming n'a pas été perturbé |
| `bin/job bronze-check` | **OK** : 15 partitions, 0 trou, 0 doublon (734 533 lignes) |
| `bin/job reconcile` | **OK** : écart 0,0 % (734 533 considérées = 733 688 Silver + 845 quarantaine + 0 doublon) |
| `bin/job volumetry` | **Bug trouvé et corrigé** : avec moins de 3 heures distinctes, des heures partielles étaient divisées par 3 600 s (débit sous-estimé de moitié). Il signale maintenant « aucune heure complète » et calcule le débit sur la durée observée : 428 évt/s sur 32 min |
| `pytest` (hôte, Python 3.12) / `bin/test-spark` | 31 tests verts / 11 tests verts |

Toutes les commandes batch s'exécutent avec `-e SPARK_MODE=local` pendant que le
pipeline tourne : avec 2 Go de heap sur le worker, un job en mode standalone attendrait
des ressources.

## Séance du 02/12/2026 (soir) : vérifié

| Étape | Résultat |
|---|---|
| Redémarrage après 19 h d'arrêt | Docker Desktop 4.69.0 plantait au démarrage à cause de sockets laissés dans `%LOCALAPPDATA%`. Corrigé sans perte : dossiers renommés, volumes intacts (procédure dans `volet1/exploitation.md`). Producteur reparti **exactement à son curseur** (`lag_s` = 69 000 s), pipeline relancé automatiquement |
| Volumétrie (point 3) | `docs/volet1/volumetrie.md` écrit. Sur 3 heures d'événements complètes : **392,5 évt/s**, 641 o par message, 21,75 Go/jour bruts. Kafka zstd ×3,08 (≈ 7,1 Go/jour), Bronze ≈ 10 Go/jour, Silver ≈ 13 Go/jour (avant `optimize`) |
| Latence (point 3) | mesurée sur les données écrites en direct : Jetstream → Silver **p50 64 à 80 s, p95 92 à 108 s** selon la table ; producteur 0,2 s |
| Taux de rejet (point 4) | `qualite.md` complété : **0,137 %** sur 5,56 M lignes, presque tout en `created_at_not_future` ; GX = Spark sur les 7 040 résultats |
| `bin/job volumetry` | **Bug corrigé** : l'heure de bord était écartée même quand `--to` tombe pile sur une heure couverte par les données |
| `bin/job reconcile` | **Bug corrigé** : course entre les comptages quand Silver écrit en même temps (+1,6 % artificiel sur les likes). Après correction, **écart 0,0 % sur les 5 topics en plein rattrapage** |
| Test de bout en bout (point 5), à mi-rattrapage | `bronze-check` : 15 partitions, 0 trou, 0 doublon. `reconcile` : 6 153 489 lignes Bronze = 15 056 doublons + 6 129 948 Silver + 8 485 quarantaine |
| MLlib + numpy 2.2.6 | vérifié dans l'image (données synthétiques) : LogisticRegression, GBTClassifier, PR-AUC OK. Thrift Server présent dans l'image, jamais démarré |
| Amorçage d'historique | `README.md` §2 bis : curseur à « maintenant − 30 h » sur un PC neuf, testé sur un volume jetable |
| Prompt volet 2 (point 6) | `docs/handoff/PROMPT_VOLET2_RAMZI.md` écrit et relu |

Les batchs ont tourné dans un conteneur séparé (`docker run … bluebuzz/spark…`,
commande dans `volumetrie.md` §8). Le conteneur `spark-master`, qui héberge le pipeline,
n'avait plus que ≈ 800 Mo de marge.

## Séance du 03/12/2026 : vérifié

| Étape | Résultat |
|---|---|
| Relance après 21 h d'arrêt (08:02 UTC) | Docker Desktop reparti sans incident ; producteur repris à son curseur (02/12 10:49), rattrapage à 11 000-14 000 évt/s, temps réel à 08:37 ; Bronze à jour à 09:20, Silver à 09:59 |
| `bronze-check` (point 5, final) | 43 332 035 lignes, 15 partitions, **0 trou, 0 doublon** |
| `reconcile` (point 5, final) | **−34,4 %** : 14 928 590 lignes écartées par le watermark du dédoublonnage pendant le rattrapage (cause et correctif : `volet1/exploitation.md`, incidents). Heures d'événement touchées : 02/12 16:00 → 03/12 08:00 UTC. Rien n'est perdu dans Bronze |
| Correctif du dédoublonnage | watermark sur `bronze_ts` au lieu de `time_us` ; test `test_dedup_watermark_survives_catchup_skew` (échoue sans le correctif) ; pipeline relancé sur son checkpoint, 0 ligne écartée ensuite |
| `bin/job backfill` | écrit et testé (`test_backfill_fills_only_missing_events`) ; **non lancé** sur les 15 M lignes (≈ 6 Go) pour garder une taille académique |
| Volumétrie 35 h (point 3) | 335,5 évt/s en moyenne (≈ 29 M/jour), cycle quotidien de 0,81 à 1,57 M événements par heure, aucune heure vide (`volumetrie.md` §2) |
| Mode académique | disque C: à 11 Go libres. Producteur 1.1.0 : `SAMPLE_PCT=10` (12,1 % des octets mesurés sur l'heure réelle de `data/sample/`) et `CAPTURE_HOURS=12`, testés contre un Kafka jetable ; rétention Kafka 24 h + rotation 6 h (configuration vérifiée). Le producteur est **arrêté** sur ce PC |
| Tests | 34 hors Spark, 13 Spark : tous verts |

## Reste à faire

Les points 1 à 6 ci-dessous sont **faits** (sections précédentes). Le point 5 a révélé
l'incident du 03/12, corrigé ; Silver reste incomplet sur ce PC pour la fenêtre
indiquée (reconstituable avec `bin/job backfill`, à décider).

- **Fait le 06/12/2026 : jeu de données transmissible** (`bin/job dataset-export` /
  `dataset-import`, [jeu_de_donnees.md](volet1/jeu_de_donnees.md)).
  - Archive `data/datasets/bluebuzz-silver-20261202-12h-10pct.tar.gz` (365 Mo, hors
    Git) : 02/12 04:00-16:00 UTC, 10 % des comptes, 1,32 M lignes Silver.
  - Fenêtre choisie là où Silver représente au moins 99,25 % de Bronze, heure par
    heure.
  - Import vérifié dans un environnement vierge (volume et metastore neufs) : 14 tables
    avec les bons nombres de lignes.
  - Le volet 2 n'a plus besoin de l'ingestion ; le backfill n'est donc plus nécessaire
    pour lui.
- Facultatif, avec confirmation (suppression) : libérer l'espace de ce PC. Kafka (8 Go)
  ne sera purgé qu'à la prochaine rotation de segments, donc à la prochaine écriture.
  Repartir de zéro en mode académique libérerait ≈ 33 Go dans la VM ; il faut ensuite
  compacter `docker_data.vhdx` pour rendre la place à Windows.

**Arrêt du 02/12/2026, 00:05 UTC** (PC éteint, `bin/stream stop pipeline` puis
`docker compose stop` ; les volumes sont conservés). La mesure de 3 h
(`measure_volume.py`) a été interrompue après environ 1 h 10 ; elle n'écrit son rapport
qu'à la fin, donc il faut la relancer. Pour reprendre : `docker compose up -d` (le
producteur rattrape depuis son curseur, tant que l'arrêt dure moins de ~36 h, la
fenêtre rejouable de Jetstream), attendre la fin du rattrapage, puis reprendre au
point 3. `bin/job volumetry` compte par heure d'événement dans Bronze : les heures
rattrapées sont donc comptées, la coupure ne fausse pas cette mesure.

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
- **Clé HMAC** : `.env` n'est pas versionné. Sur un PC qui repart de zéro, une clé
  neuve suffit (`scripts/init_env.py`). Pour comparer des tables Silver/Gold entre
  machines, toute l'équipe doit partager la même `PSEUDO_HMAC_KEY` (`--hmac-key`).
- **Espace disque** : réseau entier ≈ 28-30 Go/jour (Kafka + Bronze + Silver, voir
  `volet1/volumetrie.md`) ; le 03/12, il ne restait que 11 Go libres sur C:. D'où le
  **mode académique par défaut** (10 % des comptes, 12 h, ≈ 1,7 Go au total).
- **Docker Desktop (Windows)** : après un arrêt du PC, il peut planter au démarrage
  (sockets orphelins). **Ne jamais cliquer « Reset to factory defaults »**, qui efface
  les volumes. La procédure est dans `volet1/exploitation.md`.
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
