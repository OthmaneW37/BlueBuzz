# Volet 2 : environnement et import Silver

Cette procedure prepare le volet Gold/ML sur les tables fournies par Othmane.
Les commandes PowerShell se lancent depuis la racine du depot BlueBuzz.

## Preparation

Prerequis : Git, Python et Docker Desktop en mode conteneurs Linux.
Verifier la memoire disponible pour Docker (environ 8 Go pour la stack du depot)
et l'espace disque avant la premiere construction des images.

```powershell
python scripts/init_env.py
```

Dans le fichier local `.env`, regler `AUTOSTART_STREAMS=` (valeur vide).
Cela desactive le demarrage de Bronze/Silver : le volet 2 utilise le jeu importe.
Le fichier `.env` et le repertoire `data/` sont ignores par Git et par le contexte
de construction Docker. Ne jamais publier les secrets ou l'archive de donnees.

La cle HMAC locale generee par `init_env.py` suffit pour ouvrir le jeu importe.
Une empreinte differente a l'import est attendue si la cle d'Othmane n'a pas ete
transmise. Les identifiants importes restent utilisables pour les jointures ;
conserver ce jeu separe d'une nouvelle ingestion utilisant une autre cle.

Placer l'archive recue dans :

```text
data/datasets/bluebuzz-silver-20261202-12h-10pct.tar.gz
```

## Construction et lancement

```powershell
docker compose config --quiet
docker compose build spark-master
docker compose up -d spark-master spark-worker
docker compose ps
```

Compose demarre egalement les dependances Kafka et Postgres du metastore.
Le producteur et kafka-ui ne sont pas necessaires pour cet import.

## Import

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job dataset-import data/datasets/bluebuzz-silver-20261202-12h-10pct.tar.gz
```

L'import refuse d'ecraser une table deja presente. Avant une relance, verifier
l'etat des tables ; `--replace-empty` est reserve aux tables existantes et vides.
Il n'est pas necessaire de reimporter un jeu deja charge correctement.

## Verification depuis une nouvelle session Spark

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job sql "SHOW TABLES IN silver" "SELECT count(*) AS posts FROM silver.posts" "SELECT count(*) AS likes FROM silver.likes" "SELECT count(*) AS reposts FROM silver.reposts" "SELECT count(*) AS follows FROM silver.follows" "SELECT count(*) AS deletes FROM silver.deletes"
docker compose exec spark-master bin/test-spark
```

Pour produire un bilan agrege (effectifs des 14 tables, cles, pseudonymes,
jointures et creations eligibles a H+1) depuis une nouvelle session :

```powershell
docker compose exec -e SPARK_MODE=local spark-master bin/job verify-dataset data/datasets/bluebuzz-silver-20261202-12h-10pct.tar.gz --output data/validation/verification_silver.json
```

La commande ne modifie aucune table. Elle echoue si les effectifs ne correspondent
pas au manifeste ou si les cles et pseudonymes controles sont incoherents. Les
evenements anterieurs a la naissance du post sont comptes comme diagnostic : ils
devront etre exclus des fenetres d'engagement Gold.

Effectifs attendus :

| Table | Lignes |
|---|---:|
| silver.posts | 160029 |
| silver.likes | 898695 |
| silver.reposts | 144670 |
| silver.follows | 73172 |
| silver.deletes | 46432 |

Les tests Spark utilisent des tables temporaires et des donnees de test.
Ils ne remplacent pas une verification des comptages du jeu importe.

## Arret et reprise

```powershell
docker compose stop spark-worker spark-master kafka metastore-db
docker compose up -d spark-master spark-worker
```

Les volumes conservent les donnees et le catalogue entre ces deux commandes.
Ne pas utiliser `docker compose down -v` pour une simple reprise.

Interfaces : master Spark sur http://localhost:8081, worker sur
http://localhost:8082, application Spark sur http://localhost:4040 pendant un job.

Pour les regles du jeu, voir [le contrat Silver](../volet1/contrat_silver.md)
et [la description du jeu](../volet1/jeu_de_donnees.md).
