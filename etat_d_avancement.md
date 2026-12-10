# État d’avancement — BlueBuzz, volet 2

**Responsable :** Ahmed Rayane Ramzi  
**Dernière mise à jour :** 10 décembre 2026  
**Dépôt :** [OthmaneW37/BlueBuzz](https://github.com/OthmaneW37/BlueBuzz)  
**Branche de travail :** `feat/volet2-ramzi`

## Contexte du projet

BlueBuzz est un projet trinôme de processus décisionnel Big Data. Son objectif métier est d’aider une équipe média ou communication à repérer tôt les publications Bluesky qui pourraient devenir virales, afin de pouvoir les amplifier, les modérer ou y répondre.

La question prédictive est : **à partir de l’engagement reçu pendant les dix premières minutes, un post fera-t-il partie du top 1 % d’engagement à H+1 ?** L’architecture retenue dans la fiche de proposition est Kappa, avec des couches médaillon :

```text
Jetstream → Kafka → Spark Structured Streaming → Delta Lake
                                                    Bronze → Silver → Gold
```

Le travail est divisé entre trois volets :

| Volet | Responsable | Périmètre |
|---|---|---|
| 1 | Othmane Moussawi | Ingestion Jetstream, Kafka, Bronze/Silver, qualité Great Expectations, pseudonymisation et démonstration de rejeu. |
| 2 | Ahmed Rayane Ramzi | Gold, cube Spark SQL, variables ML, modèles MLlib, suivi MLflow et prédictions. C’est le volet décrit dans ce document. |
| 3 | Siham Bouharfe | Airflow, Superset, Grafana/Prometheus, OpenMetadata, gouvernance et RGPD. |

Le volet 2 commence à partir des tables Silver importées et doit fournir à Siham des tables Gold et une passation documentées. Le volet 3 ne fait pas partie de ma tâche actuelle.

## Données et environnement

Le jeu transmis est `bluebuzz-silver-20261202-12h-10pct.tar.gz`. Il couvre les événements du **2 décembre 2026, de 04:00 à 16:00 UTC**, avec un échantillon de 10 % des comptes. L’archive contient les tables Silver, quarantaine et qualité. Elle est réservée à l’équipe et reste hors de Git, car les textes des posts peuvent contenir des données personnelles, même après pseudonymisation.

Effectifs importés et vérifiés :

| Table | Lignes |
|---|---:|
| `silver.posts` | 160 029 |
| `silver.likes` | 898 695 |
| `silver.reposts` | 144 670 |
| `silver.follows` | 73 172 |
| `silver.deletes` | 46 432 |
| Tables de quarantaine et de qualité | 14 tables au total dans l’archive |

Versions utilisées : Spark 3.5.10, Delta Lake 3.3.3, Python 3.10.12, Great Expectations 1.25.0, NumPy 2.2.6 et pandas 2.3.3. Le dépôt fournit Docker Compose, les commandes `bin/job`, les tables Delta Silver et un metastore Hive sur Postgres. La clé HMAC et le mot de passe du metastore sont configurés localement dans `.env`, ignoré par Git ; aucun secret ne doit figurer dans ce document ni dans un commit.

L’échantillonnage permet de conserver les likes et reposts reçus par les posts retenus. Les réponses et citations reçues sont échantillonnées selon leur propre auteur et ne sont donc pas complètes. Les likes et reposts constituent la base recommandée pour le label. La référence temporelle est `event_ts` (Jetstream), et non `created_at` (horloge déclarée par le client).

## Étapes prévues pour le volet 2

1. **Préparer l’environnement** : construire l’image Spark, désactiver l’ingestion automatique et importer Silver dans un lakehouse neuf.
2. **Fixer la définition métier du label** : choisir la mesure d’engagement, la population éligible, la période de référence du percentile et le traitement des ex æquo.
3. **Construire `gold.post_engagement`** : calculer likes, reposts et indicateurs complémentaires à T+5, T+10, T+30 et T+60 à partir de `event_ts`. Garder aussi les posts sans engagement et exclure les actions antérieures à la publication.
4. **Créer le label viral** : ne labelliser que les posts disposant d’une heure complète d’observation. Documenter les bornes de fenêtre et la méthode de sélection du top 1 %.
5. **Créer `gold.ml_features`** : ne prendre que des variables disponibles à T+10, par exemple l’engagement précoce, sa vitesse de progression, la longueur, la langue, les hashtags, les médias, les liens et le type de post.
6. **Évaluer chronologiquement** : constituer des ensembles d’entraînement, validation et test par période. Éviter qu’un label H+1 déborde sur la période suivante et ne jamais ajuster le modèle avec les données de test.
7. **Comparer des références et modèles** : comparer un classement simple selon l’engagement à T+10, une Logistic Regression et un GBTClassifier. Traiter le déséquilibre des classes et mesurer notamment PR-AUC et précision au top-k.
8. **Suivre les expériences avec MLflow** : enregistrer paramètres, métriques, modèle et informations de reproductibilité, puis vérifier le registre et le rechargement du modèle. MLflow n’est pas encore intégré à l’image du dépôt.
9. **Produire `gold.predictions`** : scorer les posts arrivés à T+10 en Structured Streaming, avec checkpoints, reprise, version du modèle et prévention des doublons.
10. **Produire `gold.fact_activity` et le cube** : exposer des agrégats par heure, langue, type d’événement et hashtag au moyen de CUBE ou ROLLUP, pour le futur usage du volet 3 via Spark Thrift Server.
11. **Documenter et transmettre** : rédiger le contrat Gold, les procédures d’exécution, les résultats et les limites ; préparer `docs/handoff/PROMPT_VOLET3_SIHAM.md` et un export Gold réimportable.

## État actuel

### Terminé

- Le dépôt du volet 1 a été récupéré dans ce dossier de travail. Les modifications du volet 2 sont isolées sur la branche `feat/volet2-ramzi`.
- L’image `bluebuzz/spark:3.5.10-delta3.3.3` a été construite. Docker Compose est configuré avec l’ingestion automatique désactivée pour utiliser le jeu transmis.
- Le jeu a été importé dans le volume `bluebuzz_lakehouse` et enregistré dans le metastore. Les cinq tables Silver affichent les effectifs attendus.
- Une commande en lecture seule `bin/job verify-dataset` a été ajoutée. Elle contrôle le manifeste, les effectifs, la fenêtre temporelle, les clés métier, le format des identifiants pseudonymisés, les jointures et le nombre de créations éligibles à H+1.
- Le rapport détaillé est disponible localement sous `data/validation/verification_silver.json`. Il ne contient pas d’identifiants de personnes ni de textes.
- Les tests Python : **38 passés, 3 ignorés**. Les tests ignorés concernent l’échantillon facultatif `data/sample`, absent du projet.
- Les tests Spark : le test d’export/import du jeu a passé. La suite complète n’a pas été validée : 5 tests ont échoué et 3 ont produit des erreurs d’accès `Input/output error` aux fichiers du dépôt montés dans Docker, pendant un redémarrage de Docker Desktop. Au total, 7 tests ont passé dans cette exécution ; les échecs indiqués proviennent de l’accès au montage et ne permettent pas de conclure que ces tests sont validés.
- Les deux premiers commits sont poussés sur GitHub :
  - `2fd9537` — `chore(volet2): preparer la construction Docker et documenter l import Silver`
  - `c80a346` — `feat(volet2): ajouter la verification du jeu Silver importe`

### Résultats détaillés du contrôle Silver

- Les **14 tables** de l’archive ont le même nombre de lignes que le manifeste.
- Les cinq tables Silver ont zéro doublon sur les clés métier contrôlées, zéro valeur nulle dans les colonnes de clé, URI et horodatage, et zéro identifiant DID mal formé.
- Les posts comptent **159 964 créations** et **65 mises à jour**. Il n’y a aucune URI de création dupliquée.
- **140 752 créations** ont une heure complète d’observation dans la fenêtre du jeu.
- Les jointures trouvent 433 486 likes et 66 363 reposts vers des posts présents. Les pseudonymes des auteurs correspondent dans les jointures testées.
- Un like joint précède l’horodatage de son post d’une valeur minime. Les fenêtres d’engagement devront donc exclure explicitement les événements antérieurs à `event_ts` du post.
- L’analyse exploratoire a montré que 63,34 % des posts éligibles n’ont aucun like ni repost à H+1. La construction Gold devra partir de tous les posts et utiliser des jointures gauches pour les agrégats d’engagement.
- À titre exploratoire, le percentile 99 de `likes + reposts` à H+1 est 22 ; les ex æquo au seuil empêchent d’assimiler directement `engagement >= 22` à exactement 1 % de la population. La définition finale reste à décider et à documenter.

### À faire ensuite

1. Reprendre les tests Spark après stabilisation du montage Docker, au moins les tests `tests/spark` qui ont échoué sur les erreurs d’accès.
2. Décider et documenter la population du label, la règle top 1 % et les ex æquo, ainsi que le traitement des suppressions.
3. Implémenter et vérifier `gold.post_engagement` et `gold.ml_features`, en commençant par le traitement batch reproductible.
4. Ajouter le cube analytique, puis l’entraînement, l’évaluation temporelle et MLflow.
5. Ajouter le scoring en streaming et les documents de passation à Siham.
6. Exporter Silver et Gold dans une archive transmissible hors de Git, puis vérifier sa réimportation.

## Commits et synchronisation

Branche : `feat/volet2-ramzi`  
État au 10 décembre 2026 : les deux commits ci-dessus sont poussés et `origin/feat/volet2-ramzi` pointe sur `c80a346`. Les fichiers de données, rapports locaux et secrets sont ignorés par Git. Chaque prochaine étape sera commitée et poussée sur cette branche.

## Références du dépôt

- [Passation du volet 2](docs/handoff/PROMPT_VOLET2_RAMZI.md)
- [Contrat Silver](docs/volet1/contrat_silver.md)
- [Description et limites du jeu](docs/volet1/jeu_de_donnees.md)
- [Procédure d’installation et d’import](docs/volet2/installation.md)
