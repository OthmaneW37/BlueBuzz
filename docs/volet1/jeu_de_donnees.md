# Volet 1 : jeu de données transmissible (export / import)

Ce document explique comment le volet 2 (puis le volet 3) obtient les tables Silver
**sans relancer l'ingestion**. Le volet 1 exporte une fenêtre de Silver dans une archive
`.tar.gz`. Le volet suivant l'importe dans un lakehouse neuf, et les tables portent les
mêmes noms (`silver.posts`…) que si la chaîne avait tourné chez lui.

Code : `bluebuzz/dataset.py` (`bin/job dataset-export`, `bin/job dataset-import`).
Tests : `tests/spark/test_dataset.py`.

## Archive actuelle (volet 1 → volet 2)

| | |
|---|---|
| Fichier | `bluebuzz-silver-20261202-12h-10pct.tar.gz` (364 885 650 octets), avec `….manifest.json` |
| Fenêtre | `event_ts` dans [2026-12-02 04:00, 2026-12-02 16:00[ UTC (12 h : creux de la nuit puis montée de l'après-midi) |
| Échantillon | 10 % des comptes (règles ci-dessous) |
| Produite le | 06/12/2026 en 92 s, depuis le commit `1ccbab8` (+ code du jeu de données) |
| `silver.posts` / `likes` / `reposts` / `follows` / `deletes` | 160 029 / 898 695 / 144 670 / 73 172 / 46 432 |
| `quarantine.posts` / `likes` / `reposts` / `follows` / `deletes` | 81 / 627 / 146 / 54 / 0 |
| `quality.batches` / `rejections` / `gx_results` / `table_validations` | 2 255 / 22 414 / 24 669 / 5 (flux complet, non échantillonné) |

**Pourquoi cette fenêtre.** Silver a été comparé à Bronze heure par heure (heure
d'événement). De 01/12 22:00 à 02/12 15:59, Silver + quarantaine représente **99,25 à
100 %** de Bronze : l'écart correspond aux doublons Jetstream et aux suppressions déjà
propagées. À partir de 02/12 16:00, Silver est incomplet (91 % puis moins de 1 %) à cause
de l'incident du 03/12 ([exploitation.md](exploitation.md)). La fenêtre se termine donc
à 16:00.

**Ordre de grandeur.** Rapporté au volume complet mesuré (`volumetrie.md`), on a environ
9,4 % des posts et 9,1 % des likes de la fenêtre.

**Vérification de l'import** (06/12) dans un environnement vierge : volume Docker vide,
metastore Postgres neuf initialisé avec le schéma Hive du dépôt, même image Spark.
- `dataset-import` a restauré les 14 tables en 51 s, avec exactement les nombres de
  lignes du manifeste, et `same_hmac_key: true`.
- Depuis une **nouvelle** session Spark, `SHOW TABLES IN silver` liste les 5 tables.
- La jointure `silver.likes.subject_uri = silver.posts.uri` donne 433 492 likes sur
  898 695, portant sur 42 390 comptes.

## Règles d'échantillonnage

Le tirage se fait **par compte**, sur le DID déjà pseudonymisé :
`bucket(x) = conv(substr(sha2(x, 256), 1, 15), 16, 10) % 10000`, et une ligne est
gardée si `bucket < pct × 100`.

| Table | Colonne tirée | Conséquence |
|---|---|---|
| `silver.posts` | `did` (auteur) | tous les posts des comptes retenus |
| `silver.likes`, `silver.reposts` | `subject_did` (auteur de l'objet visé) | **tous** les likes et reposts reçus par les posts des comptes retenus : compteurs d'engagement complets |
| `silver.follows` | `subject_did` (compte suivi) | tous les nouveaux abonnés des comptes retenus |
| `silver.deletes` | `did` retenu, ou `uri` d'une ligne exportée | suppressions utiles pour `propagate-deletes` sur le jeu |
| `quarantine.*` | `did` (lignes sans DID gardées) | |
| `quality.*` | aucune | copie intégrale |

- C'est le même principe que `SAMPLE_PCT` du producteur ([ingestion/routing.py](../../ingestion/routing.py)),
  mais pas les mêmes comptes : le producteur hache le DID en clair, l'export hache le
  pseudonyme. Mélanger ce jeu avec une ingestion locale ne donne donc pas un échantillon
  cohérent.
- **Idempotent** : ré-exporter un jeu déjà échantillonné au même pourcentage ne change
  rien (testé).
- `bucket` (Spark) est égal à sa référence Python (testé).

## Limites à connaître (volet 2)

- **Likes sur des posts absents du jeu** : 52 % des likes visent un post publié avant
  04:00 (ou un objet qui n'est pas un post, par exemple un feed). Pour suivre un post de
  sa publication à H+1, il faut partir de `silver.posts` (posts publiés dans la fenêtre)
  et lui joindre les likes et reposts. Un post publié après 15:00 n'a pas H+1 complet
  dans le jeu, puisque la fenêtre s'arrête à 16:00. Il reste 140 804 posts publiés
  entre 04:00 et 15:00 (dont 59 250 réponses), soit environ 1 400 positifs pour un
  label « top 1 % ».
- **Réponses et citations reçues** : elles sont des posts, donc tirées sur **leur
  auteur**. Pour un post retenu, on n'a qu'environ 10 % des réponses et citations
  reçues. Likes et reposts reçus sont, eux, complets.
- **Comptes globaux** : ils représentent environ 10 % du réseau. Il faut extrapoler (× 10)
  ou raisonner en proportions.
- **Pas d'historique Delta** : chaque table exportée est une table neuve (une version).
  Les lignes déjà supprimées par `propagate-deletes` ne sont pas récupérables.
- **Pas de Bronze ni de Kafka** : il est impossible de rejouer (Kappa) à partir du jeu.
  La démonstration de rejeu reste celle du volet 1 ([kappa.md](kappa.md)).

## Données personnelles

- Bronze (DID en clair) n'est jamais exporté. Les DID et URIs du jeu sont pseudonymisés
  (HMAC-SHA256).
- **Les textes des posts sont présents** (`silver.posts.text`) et peuvent contenir des
  `@handles` ou des noms. Le jeu reste donc une donnée personnelle **pseudonymisée** au
  sens du RGPD ([pseudonymisation.md](pseudonymisation.md)).
- L'archive circule **dans l'équipe uniquement**, hors de Git (`data/` est dans
  `.gitignore`), et ne doit pas être publiée.
- La clé HMAC n'est pas dans l'archive. Le manifeste contient seulement `key_check`,
  soit les 16 premiers caractères hexadécimaux de HMAC(clé, constante), qui permettent
  de vérifier qu'on a la même clé sans la révéler.

## Procédures

### Recevoir le jeu (volet 2 ou 3)

Voir le [README](../../README.md#volets-2-et-3--démarrer-depuis-le-jeu-de-données-sans-ingestion) :
`AUTOSTART_STREAMS=` vide dans `.env`, `docker compose up -d spark-master spark-worker`
(sans le producteur), archive dans `data/datasets/`, puis :

```bash
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-import data/datasets/<nom>.tar.gz
```

- L'import vérifie **avant de déplacer quoi que ce soit** qu'aucune table cible n'existe
  déjà (dans le metastore ou sur disque). Il n'écrase jamais de données.
- `--replace-empty` remplace des tables qui existent mais sont **vides**, par exemple
  après un démarrage de la pipeline sur un Kafka vide.
- L'archive est extraite dans `/lakehouse/import_staging/`, qui est vidé à la fin, même
  en cas d'erreur. Les entrées d'archive hors du répertoire cible et les liens sont
  refusés.

### Transmettre au volet suivant (volet 2 → volet 3)

```bash
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-export --name bluebuzz-volet2 --include 'gold.*'
```

- Sans `--from`, `--until` ni `--sample-pct`, `silver.*`, `quarantine.*` et `quality.*`
  sont ré-exportés **tels quels**. `--include` ajoute des tables copiées en entier
  (`db.table` ou `'db.*'`, plusieurs valeurs possibles).
- Les tables incluses doivent être des tables Delta **sous `/lakehouse`** (par exemple
  `/lakehouse/gold/...`). Une table managée hors de `/lakehouse` est refusée avec un
  message explicite.
- Un nom d'archive déjà utilisé est refusé (pas d'écrasement).

### Refaire un export depuis le volet 1

```bash
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-export --name <nom> \
  --from 2026-12-02T04:00:00Z --until 2026-12-02T16:00:00Z --sample-pct 10 [--no-quality]
```

- Chaque table est réécrite sous `/lakehouse/export/<nom>/`, avec un fichier par
  partition `event_date`. Cette étape demande environ 0,4 Go temporaires dans le volume.
- L'ensemble est ensuite archivé dans `data/datasets/<nom>.tar.gz` (gzip niveau 1 : le
  Parquet est déjà compressé), puis le répertoire temporaire est supprimé.
