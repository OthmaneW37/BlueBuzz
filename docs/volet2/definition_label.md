# Définition métier du label viral et règles de construction Gold

Ce document fige les choix métier et techniques du volet 2 avant la construction des tables
`gold.*` et l'entraînement des modèles MLlib. Il s'appuie sur le contrat d'entrée
[contrat_silver.md](../volet1/contrat_silver.md), les limites du jeu
[jeu_de_donnees.md](../volet1/jeu_de_donnees.md) et le diagnostic `verification_silver.json`.

## 1. Question prédictive

> À partir de l'engagement reçu pendant les **10 premières minutes** suivant la publication
> d'un post Bluesky et de ses caractéristiques disponibles à T+10, ce post fera-t-il partie
> du **top 1 % d'engagement à H+1 (T+60 min)** ?

## 2. Horloge de référence et fenêtres d'observation

- **Horloge unique** : `event_ts` (horodatage UTC Jetstream). `created_at` (horloge client)
  n'est jamais utilisé pour le calcul des fenêtres.
- **Naissance d'un post** : lignes de `silver.posts` avec `operation = 'create'`. Les mises à
  jour (`operation = 'update'`, 65 lignes sur 160 029) sont exclues de la table des posts
  évalués afin de garantir l'unicité sur `uri`.
- **Événements d'engagement** : `silver.likes` et `silver.reposts` filtrés sur
  `subject_collection = 'app.bsky.feed.post'` et joints sur `subject_uri = post.uri`.
- **Exclusion des horodatages antérieurs** : un événement d'engagement est retenu dans une
  fenêtre de durée `W` (5, 10, 30 ou 60 minutes) uniquement si :
  `0 <= (action.event_ts - post.event_ts) <= W`.
  Cela écarte explicitement les anomalies d'horloge relais (`events_before_post = 1` observé
  dans le diagnostic Silver).
- **Conservation des posts sans engagement** : la construction part de tous les posts créés
  via des jointures gauches (`LEFT JOIN`), car **63,34 %** des posts éligibles n'ont aucun
  like ni repost à H+1.

## 3. Mesure d'engagement retenue

- **Score d'engagement principal** :
  `engagement_Wm = likes_Wm + reposts_Wm` (pour `W` ∈ {5, 10, 30, 60} minutes, pondération 1:1).
- **Justification liée à l'échantillonnage** : dans le jeu `10 %` par compte, les likes et
  reposts sont tirés sur `subject_did` (l'auteur du post visé) : les compteurs reçus par
  chaque post retenu sont donc **complets**. À l'inverse, les réponses et citations reçues
  sont tirées sur leur propre auteur (~10 % seulement sont présentes).
- **Indicateurs complémentaires** : les réponses (`replies_Wm`) et citations (`quotes_Wm`)
  observées dans le jeu sont calculées à titre informatif dans `gold.post_engagement`, mais
  **exclues** du score servant au label viral.

## 4. Population éligible et règle du top 1 %

- **Population** : tous les posts créés (`operation = 'create'`), toutes langues confondues
  (les posts sans `langs` sont normalisés en `"unknown"`) et réponses incluses (`is_reply`
  est conservé comme variable explicative plutôt que d'écarter ~47 % du flux).
- **Éligibilité H+1 (`is_h1_eligible`)** : un post est éligible à la labellisation uniquement
  s'il dispose d'une heure complète d'observation dans la fenêtre disponible :
  `post.event_ts < window_end - INTERVAL 60 MINUTES`.
  Pour le jeu importé (`[2026-12-02 04:00, 2026-12-02 16:00[` UTC), les posts éligibles sont
  ceux publiés avant `2026-12-02 15:00:00` UTC (**140 752 créations**). Les posts publiés dans
  la dernière heure (`[15:00, 16:00[`) restent présents dans `gold.post_engagement` avec
  `is_h1_eligible = false` et `is_viral_h1 = NULL`.
- **Calcul du seuil top 1 % (`viral_threshold`)** :
  - Dans `gold.post_engagement` (bilan global sur la fenêtre batch), le seuil de référence
    est le 99e percentile exact (`percentile(engagement_60m, 0.99)`) sur les posts éligibles.
  - Lors de l'entraînement ML (`bin/job ml-train`), pour **éliminer toute fuite temporelle**,
    le seuil utilisé pour définir la cible d'entraînement et d'évaluation est calculé
    **uniquement sur la période d'entraînement** (`train`), puis appliqué tel quel à la
    validation et au test.
- **Traitement des ex æquo** : règle inclusive `engagement_60m >= viral_threshold`.
  Tous les posts atteignant exactement le seuil P99 sont classés positifs afin d'éviter un
  départage arbitraire entre posts d'engagement identique. En conséquence, la proportion
  observée de positifs est légèrement supérieure ou égale à 1,0 % (ex. seuil exploratoire = 22).

## 5. Absence de fuite temporelle (ML)

- **Features strictement disponibles à T+10** : `gold.ml_features` n'utilise aucune donnée
  postérieure à `post.event_ts + 10 MINUTES`.
- **Historique auteur causal** : les statistiques antérieures de l'auteur (nombre de posts
  précédents, engagement moyen reçu avant ce post, nouveaux abonnés reçus avant ce post)
  sont calculées strictement sur les événements tels que `event_ts < post.event_ts` (pour
  l'engagement historique d'un post antérieur, seuls les événements survenus avant la
  naissance du post courant sont comptés).
- **Split chronologique avec embargo H+1** : les ensembles `train`, `validation` et `test`
  sont séparés chronologiquement avec un écart d'au moins **1 heure** entre la fin d'une
  période et le début de la suivante, afin qu'aucun label observé à H+1 de la période
  précédente ne chevauche la période suivante.

## 6. Conformité RGPD et suppressions

- **Minimisation (pas de texte brut en Gold)** : aucune table `gold.*` ne contient la colonne
  `silver.posts.text` ni de DID en clair. Seules les variables dérivées (`text_length`,
  compteurs de mentions/liens/hashtags, langue, hashtags normalisés, indicateurs booléens)
  et les identifiants déjà pseudonymisés (HMAC-SHA256) sont conservés.
- **Correction connue sur les médias** : Silver v1 ne compte pas `app.bsky.embed.gallery` dans
  `has_media`. Gold applique systématiquement :
  `has_media = COALESCE(p.has_media, false) OR (p.embed_type = 'app.bsky.embed.gallery')`.
- **Gestion des suppressions (`silver.deletes`)** : les tables Gold **figent** l'engagement
  observé lors du calcul sur Silver. Ce choix reflète la réalité opérationnelle du scoring en
  temps réel à T+10 (les suppressions futures ne sont pas connues au moment de la prédiction).
  La propagation RGPD du droit à l'effacement et la purge `VACUUM` sur Delta relèvent de la
  gouvernance (volet 3).

## 7. Emplacement et contrat de stockage

Toutes les tables Gold sont des **tables Delta externes** enregistrées dans le metastore Hive
(base `gold`) sous `/lakehouse/gold/<table_name>`, ce qui garantit leur prise en charge native
par `bin/job dataset-export --include 'gold.*'`.
