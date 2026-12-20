# FastFood-BigData

Projet académique Big Data — Analyse batch et streaming des commandes de restaurants FastFood.

**Réalisé par : Meryam Benchgra et Niama Laaouan**

## 1. Objectifs du projet

Ce projet consiste à mettre en place un écosystème Big Data complet permettant de collecter, stocker, transformer et analyser des commandes de restaurants.

Les principaux objectifs sont :

- Collecter les événements en temps réel avec Apache Kafka.
- Mettre en place un Data Lake avec MinIO.
- Réaliser des traitements distribués avec Apache Spark.
- Analyser les données historiques avec Spark RDD et Spark SQL.
- Étudier les relations entre clients et restaurants avec GraphFrames.
- Traiter les événements en temps réel avec Structured Streaming.
- Gérer les événements tardifs et les doublons.
- Produire des indicateurs métier avec Delta Lake.
- Assurer la reprise des traitements grâce aux checkpoints.

## 2. Technologies utilisées

| Technologie | Version / rôle |
|---|---|
| Docker | Conteneurisation |
| Docker Compose | Orchestration des services |
| Apache Kafka | 3.9.1 |
| Apache Spark | 3.5.3 |
| Python | 3.11 dans le cluster Spark |
| PySpark | Traitement des données |
| MinIO | Stockage objet compatible S3 |
| Jupyter Notebook | Développement et expérimentation |
| GraphFrames | Analyse de graphes |
| Structured Streaming | Traitement en temps réel |
| Parquet | Stockage analytique |
| Delta Lake | 3.2.0 — stockage transactionnel |
| Git et GitHub | Gestion des versions |

## 3. Architecture du projet

```text
              Producer Python
                     |
                     v
              Apache Kafka
              Topic : orders
               3 partitions
                     |
                     v
             Apache Spark
              Spark Master
              /          \
        Worker 1        Worker 2
         2 coeurs        2 coeurs
              \          /
                     |
                     v
              MinIO Data Lake
                     |
                  Bronze
               Donnees JSON
                     |
                     v
                  Silver
          Nettoyage et enrichissement
              Format Parquet
                     |
                     v
                   Gold
             KPI et Delta Lake
```

Les traitements historiques utilisent également Spark RDD, Spark SQL et GraphFrames.

## 4. Organisation du projet

```text
FastFood-BigData/
|-- data/
|   |-- orders_history.jsonl
|   |-- restaurants.json
|-- scripts/
|   |-- partie2_spark_rdd.ipynb
|   |-- partie3_spark_sql.ipynb
|   |-- partie4_graphframes.ipynb
|   |-- partie5_structured_streaming.ipynb
|   |-- partie6_streaming_avance.ipynb
|   |-- test_spark_distribue.ipynb
|   |-- test_pipeline_distribue.ipynb
|   |-- restaurants.json
|-- spark/
|   |-- Dockerfile
|-- minio/
|   |-- Dockerfile
|-- jupyter/
|   |-- Dockerfile
|-- jars/
|-- producer.py
|-- docker-compose.yml
|-- .gitignore
|-- README.md
```

## 5. Installation et configuration

### 5.1. Prérequis

- Docker Desktop avec Docker Compose.
- Git.
- Python.
- Une connexion Internet pour télécharger les dépendances.

### 5.2. Cloner le dépôt

```bash
git clone https://github.com/meryam123-sudo/FastFood-BigData.git
cd FastFood-BigData
git checkout personne1
```

### 5.3. Configurer MinIO

Créer un fichier `.env` à la racine du projet :

```env
MINIO_ROOT_USER=your_username
MINIO_ROOT_PASSWORD=your_secure_password
```

Le fichier `.env` ne doit jamais être publié sur GitHub.

### 5.4. Installer les dépendances S3A

Créer un dossier `jars/` et y placer les bibliothèques suivantes :

- hadoop-aws-3.3.4.jar
- aws-java-sdk-bundle-1.12.262.jar

Liens Maven Central :

- https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
- https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

Les dépendances Kafka, Delta Lake et GraphFrames côté JVM sont configurées dans Docker Compose.

La bibliothèque Python GraphFrames est installée automatiquement par le Dockerfile Jupyter.

### 5.5. Construire les images Docker

```bash
docker build -t fastfood-spark:python311 ./spark
docker build -t fastfood-minio:local ./minio
docker compose build jupyter
```

Les workers Spark utilisent Python 3.11 afin de garantir la compatibilité avec le driver Jupyter.

### 5.6. Préparer les données historiques

Si le fichier `data/orders_history.jsonl` est absent, le générer avec :

```bash
python producer.py --mode file --n 50000
```

Vérifier que le fichier est présent dans le dossier `data/` avant de démarrer les conteneurs.

### 5.7. Démarrer les services

```bash
docker compose up -d
docker compose ps
```

### 5.8. Interfaces disponibles

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Jupyter | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |
| MinIO API | http://localhost:9000 |
| Kafka externe | localhost:9092 |
| Spark Application UI | http://localhost:4040 |

Le token Jupyter de l'environnement local est `fastfoodlocal`.

Créer le bucket `lake` dans MinIO s'il n'existe pas.

## 6. Partie 1 — Infrastructure Big Data

L'infrastructure repose sur six conteneurs Docker :

- Kafka.
- Spark Master.
- Spark Worker 1.
- Spark Worker 2.
- MinIO.
- Jupyter.

Le cluster Spark dispose de deux workers et de quatre cœurs au total.

Kafka utilise deux listeners :

- `localhost:9092` pour les applications exécutées sur la machine hôte.
- `kafka:29092` pour les communications entre conteneurs.

Le topic `orders` possède trois partitions et un facteur de réplication de 1.

Création du topic sur une nouvelle installation :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
```

Kafka et MinIO utilisent des volumes Docker persistants.

Les données Kafka sont conservées dans `/var/lib/kafka/data`.

## 7. Partie 2 — Spark RDD

Notebook : `scripts/partie2_spark_rdd.ipynb`

Cette partie exploite les transformations et actions RDD pour analyser les commandes historiques.

Les traitements portent notamment sur :

- Le nombre total de commandes.
- Le filtrage des commandes livrées.
- Le calcul des chiffres d'affaires.
- Les agrégations par ville.
- Les transformations et actions distribuées.

| Indicateur | Résultat |
|---|---:|
| Commandes historiques | 50 000 |
| Commandes livrées | 35 070 |
| Commandes non livrées | 14 930 |
| Taux de livraison | 70,14 % |

## 8. Partie 3 — Spark SQL et DataFrames

Notebook : `scripts/partie3_spark_sql.ipynb`

Les traitements réalisés comprennent :

- Lecture des données historiques depuis MinIO Bronze.
- Transformation et nettoyage des données.
- Conversion au format Parquet.
- Partitionnement par ville.
- Jointure avec le référentiel des restaurants.
- Analyses métier avec Spark SQL.
- Analyse des plans d'exécution.

| Indicateur | Résultat |
|---|---:|
| Commandes analysées | 50 000 |
| Restaurants référencés | 200 |
| Commandes livrées | 35 070 |
| Montant total des commandes | 9 529 948,14 MAD |
| Montant des commandes livrées | 6 676 526,44 MAD |

Les villes étudiées sont Casablanca, Rabat, Marrakech et Tanger.

## 9. Partie 4 — GraphFrames

Notebook : `scripts/partie4_graphframes.ipynb`

Le graphe représente les relations entre les clients et les restaurants.

### Construction du graphe

- Sommets : clients et restaurants.
- Arêtes : relations de commande entre clients et restaurants.
- Attributs : nombre de commandes, montant total et chiffre d'affaires.

### Algorithmes utilisés

- Degrees, InDegrees et OutDegrees.
- PageRank avec un resetProbability de 0,15 et 10 itérations.
- Connected Components.
- Recherche de motifs entre clients et restaurants.
- Recommandation de restaurants selon les catégories préférées.
- AggregateMessages pour calculer le chiffre d'affaires.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Clients | 9 921 |
| Restaurants | 200 |
| Sommets | 10 121 |
| Arêtes | 49 377 |
| Composantes connectées | 1 |
| Taille de la plus grande composante | 10 121 |
| Restaurant avec le meilleur PageRank | R-098 |
| Restaurant avec le plus de connexions | R-037 |
| Nombre de connexions de R-037 | 285 |

La comparaison des chiffres d'affaires calculés avec AggregateMessages et Spark SQL ne présente aucune différence supérieure à 0,01 MAD.

## 10. Partie 5 — Structured Streaming

Notebook : `scripts/partie5_structured_streaming.ipynb`

### Production des événements

Installer la bibliothèque Kafka pour Python :

```bash
python -m pip install kafka-python
```

Démarrer le producteur :

```bash
python producer.py --mode kafka --rate 20 --bootstrap localhost:9092
```

Le producteur génère des événements de commandes avec différents statuts :

- CREATED
- PICKED_UP
- DELIVERED
- CANCELLED

Il simule également des événements tardifs et des doublons.

### Traitements réalisés

- Lecture continue du topic Kafka `orders`.
- Conversion des messages JSON en DataFrames.
- Affichage des événements dans la console.
- Écriture des événements bruts dans MinIO Bronze.
- Agrégation par ville et statut.
- Utilisation des micro-batches.
- Utilisation des modes append, update et complete.
- Application d'un watermark de 10 minutes.
- Gestion des événements tardifs.

Les données brutes sont enregistrées dans :

```text
s3a://lake/bronze/orders_raw/
```

## 11. Partie 6 — Streaming avancé et Delta Lake

Notebook : `scripts/partie6_streaming_avance.ipynb`

### 11.1. Nettoyage et enrichissement

- Suppression des doublons selon order_id et status.
- Watermark de 10 minutes.
- Jointure stream-static avec le référentiel des restaurants.
- Enrichissement avec le nom et la catégorie du restaurant.
- Classification des distances.
- Partitionnement par ville et date.

Les données nettoyées sont stockées au format Parquet dans :

```text
s3a://lake/silver/orders_clean/
```

### 11.2. Fenêtres temporelles

| Fenêtre | Utilisation |
|---|---|
| Tumbling Window — 10 minutes | Nombre de commandes livrées et chiffre d'affaires par ville |
| Sliding Window — 10 minutes, pas de 5 minutes | Taux d'annulation |
| Session Window — 5 minutes d'inactivité | Analyse des sessions des livreurs |

### 11.3. Delta Lake

Les indicateurs métier sont enregistrés au format Delta Lake dans :

```text
s3a://lake/gold/kpi_city_10min/
```

Les traitements comprennent :

- Calcul du nombre de commandes livrées.
- Calcul du chiffre d'affaires par ville.
- Lecture des résultats en mode batch.
- Consultation de l'historique des transactions avec DESCRIBE HISTORY.

### 11.4. Reprise après interruption

Les checkpoints permettent de conserver la progression des traitements streaming.

Un test a été réalisé en arrêtant une requête streaming pendant que le producteur continuait à publier des événements.

Après redémarrage, la requête a repris à partir des offsets précédemment enregistrés.

| Indicateur | Résultat observé |
|---|---:|
| Offset total avant arrêt | 15 987 |
| Offset total après reprise observée | 17 950 |
| Événements traités dans le batch de reprise | 1 963 |
| Lignes Silver lors du contrôle | 18 082 |
| Doublons détectés lors du contrôle | 0 |

Spark Structured Streaming conserve ses offsets dans ses checkpoints et ne les valide pas par défaut dans les groupes de consommateurs Kafka.

## 12. Organisation du Data Lake

```text
lake/
|-- bronze/
|   |-- history/
|   |   |-- orders_history.jsonl
|   |-- orders_raw/
|
|-- silver/
|   |-- orders_history/
|   |-- orders_clean/
|       |-- city=Casablanca/
|       |-- city=Marrakech/
|       |-- city=Rabat/
|       |-- city=Tanger/
|
|-- gold/
|   |-- kpi_city_10min/
|       |-- _delta_log/
|
|-- checkpoints/
|   |-- bronze_orders_raw/
|   |-- silver_orders_clean/
|   |-- gold_kpi_city_10min/
|   |-- test_pipeline_distribue/
|
|-- tests/
    |-- pipeline_distribue/
```

- Bronze : conservation des données brutes.
- Silver : données nettoyées, enrichies et partitionnées.
- Gold : indicateurs métier et résultats analytiques.
- Checkpoints : sauvegarde de la progression des traitements.
- Tests : résultats de validation isolés des données principales.

## 13. Tests distribués

### 13.1. Validation du cluster Spark

Notebook : `scripts/test_spark_distribue.ipynb`

Un test RDD a permis de vérifier la répartition effective du traitement entre les deux workers.

| Indicateur | Résultat |
|---|---:|
| Lignes traitées | 100 000 |
| Workers utilisés | 2 |
| Cœurs disponibles | 4 |
| Partitions traitées | 8 |
| Lignes traitées par worker | 50 000 |

### 13.2. Validation du pipeline Kafka–Spark–MinIO

Notebook : `scripts/test_pipeline_distribue.ipynb`

Le pipeline a été exécuté avec Spark connecté au master distribué et un déclencheur AvailableNow.

| Indicateur | Résultat |
|---|---:|
| Événements lus depuis Kafka | 19 958 |
| Événements enregistrés dans MinIO | 19 958 |
| Identifiants de commande nuls | 0 |
| Taux de transfert observé | 100 % |
| Exception de la requête streaming | Aucune |

Ce test utilise un emplacement de stockage et un checkpoint dédiés afin de préserver les données principales.

Un test RDD complémentaire réalisé après réinitialisation de la session a confirmé l'utilisation des deux workers.

## 14. Exécution des notebooks

Démarrer les services Docker, puis ouvrir Jupyter.

Exécuter les notebooks dans l'ordre suivant :

1. partie2_spark_rdd.ipynb
2. partie3_spark_sql.ipynb
3. partie4_graphframes.ipynb
4. partie5_structured_streaming.ipynb
5. partie6_streaming_avance.ipynb

Les notebooks historiques nécessitent la disponibilité des données et du référentiel des restaurants.

Les notebooks streaming nécessitent Kafka, MinIO et le topic orders.

Pour les traitements historiques depuis MinIO, déposer le fichier orders_history.jsonl dans le chemin bronze/history/ du bucket lake.

Les notebooks de test permettent de vérifier séparément le fonctionnement distribué.

Arrêter les requêtes streaming et les sessions Spark lorsqu'elles ne sont plus utilisées afin de libérer les ressources du cluster.

## 15. Persistance et sécurité

Les volumes Docker assurent la conservation des données Kafka et MinIO lors de la recréation des conteneurs.

Les checkpoints permettent la reprise des traitements streaming.

Les fichiers suivants sont exclus du dépôt Git :

- Fichiers .env contenant les identifiants.
- Bibliothèques JAR volumineuses.
- Sauvegardes Kafka.
- Fichiers temporaires Python et Jupyter.

Pour arrêter les services sans supprimer les volumes :

```bash
docker compose down
```

Ne pas utiliser `docker compose down -v` si les données doivent être conservées.

## 16. Conclusion

FastFood-BigData met en œuvre une architecture Big Data combinant ingestion en temps réel, traitement batch, calcul distribué, analyse de graphes et stockage analytique.

L'intégration de Kafka, Spark, MinIO, GraphFrames et Delta Lake permet de construire un pipeline de traitement complet, depuis la collecte des événements jusqu'à la production d'indicateurs métier.

Les tests réalisés démontrent le fonctionnement du cluster distribué, la conservation des données et la reprise des traitements streaming.
## Bilan des validations finales - 19/12/2026

### Spark SQL

- Nombre de commandes historiques : 50 000.
- Nombre de commandes livrees : 35 070.
- Nombre de restaurants : 200.
- Differences entre DataFrame et SQL : 0.
- Differences entre UDF et fonctions natives : 0.
- Temps moyen UDF : 1,025 s.
- Temps moyen fonctions natives : 0,394 s.
- Temps moyen RDD : 1,106 s.
- Temps moyen DataFrame : 0,470 s.
- Differences entre ancien et nouveau Silver historique : 0.

### GraphFrames

Le graphe final utilise uniquement les commandes DELIVERED.

- Clients : 9 666.
- Restaurants : 200.
- Sommets : 9 866.
- Aretes : 34 756.
- PageRank : resetProbability=0.15, maxIter=10.
- Restaurant principal selon PageRank : R-098.
- Composantes connexes : 1.
- Taille de la plus grande composante : 9 866.
- Motifs identifies : 11 771.
- Differences entre AggregateMessages et groupBy : 0.

### Structured Streaming

- Watermark : 10 minutes.
- Test controle avec un evenement en retard de 15 minutes.
- Evenement tardif rejete lors du test : 1.
- Interruption controlee : 120 secondes.
- Evenements traites a la reprise : 7 178.
- Continuite des offsets : verifiee.
- Lignes dans le Silver de test : 11 420.
- Doublons : 0.
- Identifiants nuls : 0.

### MinIO et Delta Lake

- Connexion MinIO : HTTP 200.
- Bronze : 225 objets.
- Silver : 316 objets.
- Gold : 44 objets.
- Versions Delta Lake observees : 0 a 17.
- Checkpoint Delta Lake : version 10.

### Kafka

- Topic : orders.
- Partitions : 3.
- Facteur de replication : 1.
- Retention temporelle : retention.ms=-1.
- Offsets de reprise geres par les checkpoints Spark.

### Limites et reproductibilite

- Le checkpoint Silver initial est affecte par
  l'expiration d'anciens offsets Kafka.
- Le test de reprise utilise un checkpoint independant.
- La verification MinIO utilise Boto3 en remplacement
  du client mc indisponible.
- Le test watermark controle utilise une source JSON.
- Les groupes de consommateurs Kafka ne sont pas affiches
  car Spark gere ses offsets dans ses checkpoints.
- Les notebooks nettoyes conservent les resultats historiques.
  Une nouvelle execution integrale reste a valider.
- Les resultats de reprise ne constituent pas a eux seuls
  une preuve generale de garantie exactly-once.


## Dashboard interactif - FastFood Analytics

Le dashboard Streamlit propose six pages :

- Accueil
- Analyse historique
- Streaming
- GraphFrames
- Performances Spark
- Monitoring

### Lancement du dashboard Docker

Demarrer les services principaux :

```powershell
docker compose up -d
```

Recuperer les variables MinIO :

```powershell
$env:MINIO_ROOT_USER = (docker compose exec -T minio printenv MINIO_ROOT_USER).Trim()
$env:MINIO_ROOT_PASSWORD = (docker compose exec -T minio printenv MINIO_ROOT_PASSWORD).Trim()
```

Construire et demarrer le dashboard :

```powershell
docker compose -f docker-compose.yml -f compose.dashboard.yaml up -d --build --no-deps dashboard
```

URL : http://localhost:8502

### Streaming Live

Executer le notebook scripts/dashboard_streaming_live.ipynb
dans Jupyter, puis demarrer le producteur Kafka :

```powershell
python producer.py --mode kafka --rate 20
```

Stockage MinIO :

- Silver : lake/silver/orders_live/
- Gold : lake/gold/kpi_city_live/
- Checkpoint Silver : lake/checkpoints/silver_live/
- Checkpoint Gold : lake/checkpoints/gold_live/

Le dashboard propose une actualisation toutes les 30 secondes.

### Resultats des tests

| Indicateur | Resultat |
|---|---:|
| Lignes Silver avant | 522 |
| Lignes Silver apres | 1270 |
| Nouvelles lignes | 748 |
| Commandes de la fenetre Gold observee | 5 |
| Chiffre d'affaires Gold observe | 1163.27 MAD |
| Construction Docker du dashboard | 99.1 secondes |
| Conteneurs demarres | 7 |

### Limites techniques

- Le pipeline Live utilise Spark en mode local[2].
- Les tests distribues sont documentes separement.
- Les checkpoints Live sont distincts des anciens checkpoints.
- Gold utilise des fenetres et un watermark de 10 minutes.
- Les recommandations interactives utilisent Pandas et NetworkX.
- Les calculs GraphFrames restent disponibles dans leur notebook.
- Le monitoring Docker verifie l'accessibilite reseau.
- Les donnees MinIO ne sont pas versionnees dans Git.


## Integration des contributions du binome

Les contributions des branches personne1 et niama sont reunies.

### Notebooks complementaires

- scripts/partie3_spark_sql.ipynb : version principale Spark SQL.
- scripts/partie3_spark_sql_niama.ipynb : analyses Spark SQL de Niama.
- scripts/partie5_structured_streaming.ipynb : version principale Streaming.
- scripts/partie5_streaming.ipynb : travaux Streaming de Niama.

Les deux versions sont conservees afin de valoriser les contributions individuelles.

