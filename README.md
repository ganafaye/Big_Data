# Projet Big Data – Analyse et prédiction des retards de livraison Olist

Projet académique réalisé dans le cadre du Master 2 Systèmes d'Information.

L'objectif est de concevoir une architecture Big Data distribuée permettant
d'explorer les données du commerce électronique Olist, de traiter des
événements de commandes en streaming et d'expérimenter des modèles de
Machine Learning pour prédire les retards de livraison.

---

## 1. Objectifs du projet

Le projet est organisé autour de trois axes :

- Mettre en place une infrastructure Big Data distribuée avec Docker,
  Apache Spark et Apache Kafka.
- Traiter des événements de commandes en temps réel avec Spark Structured
  Streaming et assurer leur stockage au format Parquet.
- Construire un jeu de données à granularité commande et comparer plusieurs
  modèles de classification pour identifier les commandes susceptibles
  d'être livrées en retard.

La variable cible utilisée pour la classification est `is_delayed`.

---

## 2. Architecture technique

L'environnement local repose sur Docker Compose.

### Composants

| Composant | Technologie | Rôle |
|---|---|---|
| Orchestration | Docker Compose | Gestion des services |
| Streaming | Apache Kafka 4.4.0 | Réception des événements |
| Traitement distribué | Apache Spark 4.1.4 | Traitement batch et streaming |
| Streaming Spark | Spark Structured Streaming | Lecture et traitement des événements Kafka |
| Stockage | Apache Parquet | Persistance des données traitées |
| Machine Learning | PySpark ML | Entraînement des modèles |
| Machine Learning distribué | XGBoost Spark | Entraînement distribué de XGBoost |
| Environnement de développement | JupyterLab | Développement et expérimentation |
| Langage | Python 3.10 | Développement des traitements |

### Services Docker

- `kafka` : broker Kafka.
- `spark-master` : nœud maître Spark.
- `spark-worker-1` : premier worker Spark.
- `spark-worker-2` : deuxième worker Spark.
- `jupyter` : environnement de développement.

L'environnement Spark est configuré avec deux workers disposant chacun
d'un cœur de calcul et d'une mémoire limitée afin de tenir compte des
ressources matérielles disponibles.

### Profils Docker

| Profil | Services |
|---|---|
| `streaming` | Kafka, Spark Master, deux Workers |
| `ml` | Spark Master, deux Workers, Jupyter |
| `all` | Tous les services |

---

## 3. Pipeline de streaming

Le pipeline de traitement des événements suit le flux suivant :

1. Un producteur Python génère et transmet des événements de commandes.
2. Apache Kafka reçoit les événements dans le topic `olist-orders`.
3. Spark Structured Streaming consomme les messages Kafka.
4. Les événements sont interprétés à partir d'un schéma JSON.
5. Les données sont traitées puis écrites au format Parquet.
6. Les checkpoints permettent de conserver les informations nécessaires
   à la reprise du traitement.

Les tests locaux ont notamment porté sur :
- La création et la configuration du topic Kafka.
- La production et la consommation de messages JSON.
- La connexion entre Spark et Kafka.
- Le traitement des événements avec Structured Streaming.
- L'écriture des résultats au format Parquet.
- La reprise du traitement à partir des checkpoints.

---

## 4. Machine Learning : prédiction des retards

Le travail de Machine Learning utilise les données historiques Olist.

### Préparation des données

Les traitements comprennent notamment :

- Le chargement et la jointure des jeux de données.
- La reconstruction d'une table à granularité commande.
- La création de la variable cible `is_delayed`.
- L'analyse des valeurs manquantes et des doublons.
- L'analyse des distributions et du déséquilibre des classes.
- La construction de variables explicatives.
- La séparation des données en ensembles d'entraînement,
  de validation et de test.
- L'encodage des variables catégorielles et l'assemblage des features.

### Modèles expérimentés

Trois approches de classification sont comparées :

1. **Logistic Regression** avec `pyspark.ml`.
2. **Random Forest** avec `pyspark.ml`.
3. **XGBoost distribué** avec `xgboost.spark`.

Plusieurs configurations de paramètres ont été testées pour chaque famille
de modèles.

### Métriques d'évaluation

Les modèles sont évalués à l'aide des métriques suivantes :

- Precision
- Recall
- F1-score
- ROC-AUC
- PR-AUC
- Matrice de confusion

Le déséquilibre des classes constitue un point important de l'analyse.
La PR-AUC est notamment étudiée pour évaluer la capacité des modèles à
identifier les commandes en retard.

**Limite expérimentale :** les comparaisons doivent être interprétées avec
prudence lorsque les variables explicatives ne sont pas strictement
identiques entre les modèles. En particulier, une variable disponible
uniquement après la commande ne doit pas être utilisée pour une prédiction
réalisée au moment de la commande.

---

## 5. Jeu de données

Le projet utilise le jeu de données public Brazilian E-Commerce
d'Olist, qui contient notamment des informations sur :

- Les clients.
- Les commandes.
- Les articles commandés.
- Les paiements.
- Les avis clients.
- Les produits.
- Les vendeurs.
- Les informations géographiques.

Les fichiers CSV originaux ne sont pas inclus dans ce dépôt GitHub.
Ils doivent être obtenus séparément à partir de la source du jeu de données.

Les données préparées, les fichiers Parquet, les checkpoints et les modèles
générés ne sont pas non plus versionnés.

---

## 6. Installation et exécution

### Prérequis

- Linux ou un environnement compatible Docker.
- Docker Engine.
- Docker Compose.
- Git.

### Cloner le dépôt

```bash
git clone https://github.com/ganafaye/Big_Data.git
cd Big_Data
Préparer la configuration
Créer le fichier .env à partir du modèle :
cp .env.example .env

Adapter les paramètres si nécessaire.
Démarrer toute l'infrastructure
docker compose --profile all up -d --build

Démarrer uniquement l'environnement de streaming
docker compose --profile streaming up -d --build

Démarrer l'environnement Machine Learning
docker compose --profile ml up -d --build

Vérifier les conteneurs
docker compose ps

Accéder aux interfaces
Service	Adresse
JupyterLab	http://localhost:8888
Spark Master UI	http://localhost:8080
Spark Worker 1 UI	http://localhost:8081
Spark Worker 2 UI	http://localhost:8082


Les interfaces sont accessibles lorsque les services correspondants
sont démarrés.
Arrêter l'environnement
docker compose down

7. Organisation du dépôt
Big_Data/
├── captures/
│ 
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── scoring/
│
├── docker/
│   ├── jupyter/
│   └── spark/
│
├── docs/
├── emr/
│
├── kafka/
│   ├── examples/
│   ├── schemas/
│   └── producer.py
│
├── notebooks/
│   └── 01_exploration_donnees_olist.ipynb
│
├── results/
│   ├── metrics/
│   ├── models/
│   └── predictions/
│
├── streaming/
│   └── checkpoints/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
└── README.md

Les dossiers de données et de résultats sont conservés dans la structure
du projet, mais leurs contenus volumineux ou générés sont exclus de Git.
8. Déploiement Cloud : Amazon S3 et EMR
Une architecture cible basée sur Amazon S3 et Amazon EMR a été étudiée
pour prolonger l'exécution locale vers un environnement Cloud.

Cependant, le déploiement effectif sur AWS n'a pas pu être réalisé dans
le cadre de ce projet, en raison de problèmes d'accès aux comptes AWS
et de contraintes matérielles rencontrées pendant la phase finale.

En conséquence, ce dépôt ne prétend pas contenir une exécution EMR,
un cluster AWS opérationnel ou des résultats stockés sur S3.

La migration vers Amazon EMR et l'exécution autonome avec spark-submit
constituent des perspectives d'amélioration.
9. Captures d'écran
Le dossier captures/ contient des illustrations des expérimentations
réalisées, notamment :
- L'infrastructure Docker.
- Les interfaces JupyterLab et Spark.
- La configuration et les tests Kafka.
- Le traitement des événements en streaming.
- La validation du stockage Parquet.
- Les expérimentations distribuées.
10. Auteur
Gana FAYE
Master 2 – Systèmes d'Information
Université Alioune Diop de Bambey
11. Licence et utilisation
Projet académique à des fins pédagogiques et expérimentales.

Les données Olist restent soumises aux conditions de distribution
de leur source d'origine.
EOF

### Étape 7 — Vérifier avant Git

Maintenant, exécute :

```bash
cd ~/PROJET_BIG_DATA_OLIST

echo "===== PROFIL ALL ====="
docker compose --env-file .env --profile all config --services

echo "===== README ====="
wc -l README.md
head -n 20 README.md

echo "===== CONFIGURATION EXEMPLE ====="
cat .env.example

echo "===== NOTEBOOK VIDE ====="
wc -c notebooks/02_spark_structured_streaming.ipynb

echo "===== ETAT DU GITIGNORE ====="
