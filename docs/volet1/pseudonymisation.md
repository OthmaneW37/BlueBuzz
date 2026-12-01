# Volet 1 : pseudonymisation

## Principe

Dans Silver (et en quarantaine), chaque DID Bluesky est remplacé par :

```
pseudo(did) = HMAC-SHA256(clé = PSEUDO_HMAC_KEY, message = did UTF-8), en hexadécimal (64 caractères)
```

La même fonction s'applique :
- au `did` de l'auteur de chaque enregistrement ;
- à l'autorité des URIs `at://<did>/<collection>/<rkey>` (`uri`, `subject_uri`,
  `reply_parent_uri`, `reply_root_uri`, `quote_uri`) ; la collection et la rkey sont
  conservées ;
- au sujet des follows (`subject_did`) et à l'auteur de l'objet aimé ou reposté
  (`subject_did`).

Code : `bluebuzz/pseudo.py` (référence Python), `bluebuzz/silver/transform.py`
(`pseudonymize`, `finalize`).

## Propriétés

- **Déterministe** pour une clé donnée, donc **les jointures sont préservées**
  (like → post, repost → post, réponse → parent, follow → compte). Pour l'efficacité,
  `uri` et `subject_uri` sont reconstruites en SQL à partir du DID déjà pseudonymisé
  (un seul HMAC par DID). Leur égalité avec la référence Python `pseudo_uri()` est testée.
- **Non réversible sans la clé** : contrairement à un simple SHA-256, on ne peut pas
  retrouver un DID en hachant une liste de DID publics (attaque par dictionnaire) sans
  connaître la clé.
- **Ré-identifiable avec la clé** : le responsable du traitement peut calculer
  `pseudo(did)` d'un DID connu et retrouver ses lignes. C'est ce qu'il faut pour
  l'**effacement sur demande** (volet 3). Il s'agit donc de **pseudonymisation** au sens
  du RGPD, pas d'anonymisation : les données Silver restent des données personnelles.
- **Rotation de clé** : changer la clé change tous les pseudonymes. Il faut alors
  recalculer Silver (rejeu Kappa depuis Kafka ou retraitement de Bronze) et les tables
  aval.

## Gestion de la clé

- La clé est dans `.env` (`PSEUDO_HMAC_KEY`, ignoré par Git). Elle est générée par
  `python -c "import secrets; print(secrets.token_hex(32))"`. Le job refuse de démarrer
  si elle vaut `change-me` ou est vide.
- Elle est transmise **uniquement** aux conteneurs Spark (variable d'environnement), et
  pas à Kafka, au producteur ni à kafka-ui.
- Les UDF la lisent dans l'environnement de l'exécuteur : elle n'apparaît ni dans la
  configuration Spark, ni dans les plans de requête (UI Spark), ni dans les logs.
- **Toute l'équipe doit utiliser la même clé** pour que les pseudonymes soient stables
  entre les volets. Elle se transmet hors de Git.
- **Nouveau PC** : `python scripts/init_env.py` crée `.env` et génère une clé neuve
  (ou `--hmac-key <clé>` pour reprendre la clé de l'équipe). Il ne modifie jamais un
  secret déjà défini. Une clé neuve ne pose pas de problème sur un PC qui repart de
  zéro : Kafka, Bronze et `data/sample` contiennent les DID en clair, et Silver est
  recalculé localement avec la clé de ce PC. Elle n'est gênante que si l'on compare ou
  déplace des tables Silver/Gold entre machines : il faut alors partager une seule clé.
- **Clé perdue** : c'est une rotation de clé (voir plus haut). Générer une nouvelle
  clé, puis recalculer Silver par rejeu Kappa ou à partir de Bronze. Les anciens
  pseudonymes ne pourront plus être reliés à un DID.

## Ce qui n'est PAS pseudonymisé (points d'attention RGPD pour le volet 3)

- **Kafka** et **`bronze.events`** contiennent les messages **bruts** (DID en clair,
  textes), comme l'exige « Bronze = données brutes sans perte ». Il faut les traiter
  comme des données personnelles : rétention (7 jours pour Kafka ; à définir pour Bronze
  par le volet 3), accès restreint.
- **`text`** dans `silver.posts` : texte libre, qui peut contenir des `@handles`, des
  noms ou des liens. Les facettes `#mention` (qui contiennent des DID) ne sont **pas**
  copiées dans Silver, seulement comptées (`mentions_count`).
- **L'échantillon `data/sample/`** contient des messages bruts réels (DID et textes).
- **Time travel Delta** : après `propagate-deletes`, les lignes supprimées restent
  lisibles dans les versions antérieures tant que `VACUUM` n'est pas exécuté (volet 3).

## Tests

- `tests/test_pseudo.py` (hors Spark) : HMAC identique à la bibliothèque standard
  (`hmac`), déterminisme, sensibilité à la clé, URIs, refus de la clé par défaut,
  préservation de la jointure like → post.
- `tests/spark/test_silver.py::test_like_to_post_join_after_pseudonymization` : 3 likes
  joints au post après pseudonymisation dans Spark, `subject_did = posts.did`, aucun
  `did:plc` en clair dans les tables produites, URIs SQL = référence Python.
