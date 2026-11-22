# FastFood-BigData

Projet académique Big Data consacré à l'analyse des commandes de restaurants FastFood à l'aide d'Apache Spark, Kafka, MinIO et GraphFrames.

## 1. Objectif

Mettre en place un environnement Big Data permettant de :
- Collecter des événements de commandes avec Apache Kafka.
- Stocker les données dans un Data Lake MinIO.
- Analyser les commandes avec Spark RDD et Spark SQL.
- Étudier les relations clients-restaurants avec GraphFrames.

## 2. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Docker Compose | Orchestration des services |
| Apache Kafka 3.9.1 | Messagerie et ingestion |
| Apache Spark 3.5.3 | Traitement distribué |
| PySpark | Traitement des données avec Python |
| MinIO | Stockage objet compatible S3 |
| Jupyter Notebook | Développement et analyses |
| GraphFrames | Analyse de graphes |
| Parquet | Stockage analytique |

## 3. Architecture

```text
                Commandes FastFood
                        |
                        v
                 Producer Python
                        |
                        v
                    Kafka
                        |
                        v
                Spark / PySpark
                        |
          +-------------+-------------+
          |                           |
          v                           v
      MinIO Data Lake             GraphFrames
          |
    +-----+-----+-----+
    |           |     |
  Bronze      Silver Gold
    |           |
    v           v
 Données      Parquet
 brutes       nettoyé
                |
                v
          Spark SQL
                |
                v
          Analyses métier
```

## 4. Infrastructure Docker

Le projet comprend six services :

- `kafka` : broker Kafka.
- `spark-master` : coordinateur Spark.
- `spark-worker-1` : premier worker Spark.
- `spark-worker-2` : deuxième worker Spark.
- `minio` : stockage Data Lake.
- `jupyter` : environnement PySpark et notebooks.

Démarrage :

```bash
docker compose up -d
```

Vérification :

```bash
docker compose ps
```

Les workers utilisent l'image locale `fastfood-spark:python311` et MinIO utilise `fastfood-minio:local`. Ces images doivent être construites ou chargées localement avant le démarrage.

## 5. Configuration

Créer un fichier `.env` à la racine du projet contenant les variables nécessaires à MinIO :

```env
MINIO_ROOT_USER=your_username
MINIO_ROOT_PASSWORD=your_secure_password
```

Ne jamais publier le fichier `.env`.

Le service Jupyter utilise les bibliothèques suivantes pour accéder à MinIO avec S3A :

- `hadoop-aws-3.3.4.jar`
- `aws-java-sdk-bundle-1.12.262.jar`

Ces fichiers doivent être placés dans le dossier `jars/`.

Le dossier `jars/` est exclu de Git en raison de la taille des bibliothèques.

## 6. Organisation du projet

```text
FastFood-BigData/
|
|-- data/
|   |-- orders_history.jsonl
|   |-- restaurants.json
|
|-- scripts/
|   |-- partie2_spark_rdd.ipynb
|   |-- partie3_spark_sql.ipynb
|   |-- partie4_graphframes.ipynb
|   |-- restaurants.json
|
|-- spark/
|-- minio/
|-- jars/
|-- producer.py
|-- docker-compose.yml
|-- .gitignore
|-- README.md
```

## 7. Partie 1 - Infrastructure Big Data

Mise en place des conteneurs Docker, du cluster Spark, de Kafka, de MinIO et de Jupyter.

Kafka permet de publier des événements de commandes dans le topic `orders`.

Le cluster Spark comprend un master et deux workers.

## 8. Partie 2 - Spark RDD

Notebook : `scripts/partie2_spark_rdd.ipynb`

Analyse des commandes historiques à l'aide des transformations et actions RDD de PySpark.

Le jeu de données historique contient 50 000 commandes.

## 9. Partie 3 - Spark SQL et DataFrames

Notebook : `scripts/partie3_spark_sql.ipynb`

Traitements réalisés :

1. Lecture des données historiques depuis MinIO Bronze.
2. Transformation et nettoyage avec PySpark.
3. Enregistrement en Parquet dans MinIO Silver.
4. Partitionnement des données par ville.
5. Jointure des commandes avec les restaurants.
6. Analyses SQL des commandes, montants, statuts et distances.

Résultats :

| Indicateur | Valeur |
|---|---:|
| Commandes analysées | 50 000 |
| Restaurants référencés | 200 |
| Commandes livrées | 35 070 |
| Taux de livraison | 70,14 % |
| Montant total des commandes | 9 529 948,14 MAD |
| Montant des commandes livrées | 6 676 526,44 MAD |

Les villes étudiées sont Casablanca, Rabat, Marrakech et Tanger.

## 10. Partie 4 - GraphFrames

Notebook : `scripts/partie4_graphframes.ipynb`

Le graphe représente les relations entre clients et restaurants.

Analyses réalisées :

- Degrees : nombre de connexions par sommet.
- InDegrees : connexions entrantes des restaurants.
- OutDegrees : connexions sortantes des clients.
- PageRank : importance des restaurants dans le graphe.
- Connected Components : identification des composantes connectées.
- Motifs : recherche de clients partageant un restaurant.
- AggregateMessages : agrégation des commandes par restaurant.

Exemples de résultats :

| Analyse | Résultat |
|---|---|
| Degrees | Restaurant R-037 : 285 connexions |
| PageRank | Restaurant R-098 en première position |
| OutDegrees | Client C-05754 : 16 connexions |
| AggregateMessages | Restaurant R-037 : 289 commandes |

## 11. Stockage MinIO

Bucket : `lake`

Organisation :

```text
lake/
|-- bronze/
|   |-- history/
|       |-- orders_history.jsonl
|
|-- silver/
|   |-- orders_history/
|       |-- city=Casablanca/
|       |-- city=Marrakech/
|       |-- city=Rabat/
|       |-- city=Tanger/
|
|-- gold/
```

Le niveau Bronze conserve les données brutes.

Le niveau Silver contient les données transformées au format Parquet.

Le niveau Gold est réservé aux futurs résultats analytiques.

## 12. Exécution des notebooks

1. Démarrer les services Docker.
2. Ouvrir Jupyter dans le navigateur.
3. Accéder au dossier des scripts.
4. Exécuter les notebooks dans l'ordre :
   - `partie2_spark_rdd.ipynb`
   - `partie3_spark_sql.ipynb`
   - `partie4_graphframes.ipynb`

Les notebooks doivent être exécutés dans un environnement disposant des dépendances PySpark et GraphFrames adaptées.

## 13. Conclusion

Ce projet illustre l'utilisation de plusieurs technologies Big Data complémentaires pour l'ingestion, le stockage, le traitement et l'analyse des commandes FastFood.

Il combine des analyses classiques avec Spark SQL et des analyses relationnelles avec GraphFrames.
