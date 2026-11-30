# DataFlow 360 — Plateforme Retail Big Data

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/) 
[![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Spark](https://img.shields.io/badge/Apache-Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Hadoop](https://img.shields.io/badge/Apache-Hadoop-66CCFF)](https://hadoop.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)

**DataFlow 360** est une plateforme Big Data de bout en bout pour l’analyse d’une activité de vente en **Retail / E-commerce**. Elle rassemble l’ingestion événementielle avec Apache Kafka, le stockage distribué HDFS, les traitements analytiques Apache Spark, les données préparées avec Python et l’exposition des KPI dans une interface Streamlit.

> Projet conçu autour des principes d’une architecture Lambda : séparation entre l’alimentation temps réel, les traitements analytiques et la couche de présentation.

---

## Sommaire

- [Fonctionnalités](#fonctionnalités)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Structure du dépôt](#structure-du-dépôt)
- [Prérequis](#prérequis)
- [Installation](#installation)
- [Utilisation](#utilisation)
- [Flux de données](#flux-de-données)
- [Accès aux interfaces](#accès-aux-interfaces)
- [Modèle de données](#modèle-de-données)
- [Arrêt de la plateforme](#arrêt-de-la-plateforme)
- [Limites actuelles](#limites-actuelles)
- [Améliorations possibles](#améliorations-possibles)
- [Auteur](#auteur)

---

## Fonctionnalités

- Simulation de ventes POS sous forme d’événements JSON
- Publication des événements dans le topic Kafka `ventes`
- Consommation Kafka par lots de 50 transactions
- Écriture des données au format Apache Parquet avec compression Snappy
- Filtrage des produits et calcul des indicateurs métier
- Visualisation du chiffre d’affaires, des quantités et des ventes dans le temps
- Export des données filtrées au format CSV
- Vérification automatique de la disponibilité de Kafka, Spark et HDFS
- Accès direct aux interfaces web de Spark et HDFS
- Architecture entièrement démarrée par Docker Compose

---

## Architecture

```text
┌────────────────────────┐
│  Caisses POS /          │
│  Simulateur Streamlit  │
└───────────┬────────────┘
             │ JSON
             ▼
┌────────────────────────┐
│     Apache Kafka       │ :9092
│ Topic : ventes         │
└───────────┬────────────┘
             │ Micro-batch
             ▼
┌─────────────────────────────────────┐
│        Data Lake local / HDFS       │
│       Apache Parquet + Snappy       │
└───────────┬───────────────┬─────────┘
             │               │
             ▼               ▼
┌──────────────────┐  ┌──────────────────────────────┐
│ Apache Spark     │  │ Streamlit — DataFlow 360     │
│ Master / Worker  │  │ KPI, graphiques, supervision │
│ :8080 / :7077    │  │ :8501                        │
└──────────────────┘  └──────────────────────────────┘
             │
             ▼
┌──────────────────────────────────────┐
│  Hadoop HDFS / YARN                  │
│  NameNode, DataNode, ResourceManager │
│  NodeManager, HistoryServer          │
│  Interface HDFS :9870                │
└──────────────────────────────────────┘
```

### Flux Lambda simplifié

- **Couche vitesse** : publication des ventes dans Kafka et rafraîchissement dynamique du portail.
- **Couche batch** : stockage en Parquet et traitements analytiques distribués avec Spark/HDFS.
- **Couche de service** : agrégations Pandas/Streamlit utilisées pour l’affichage des KPI.

---

## Technologies

| Domaine | Technologie | Utilisation |
|---|---|---|
| Ingestion | Apache Kafka 7.6.0 | Bus événementiel du topic `ventes` |
| Coordination Kafka | Apache ZooKeeper 7.6.0 | Gestion du cluster Kafka |
| Stockage | Apache HDFS 3.2.1 | Stockage distribué durable |
| Orchestration Hadoop | YARN | Allocation des ressources et exécution des travaux |
| Calcul distribué | Apache Spark 3.1.1 | Traitements Batch et agrégations |
| Format analytique | Apache Parquet | Stockage colonnaire |
| Compression | Snappy | Réduction de la taille des fichiers |
| Application Python | pandas, PyArrow | Transformation et lecture des données |
| Visualisation | Streamlit, Plotly | Tableau de bord interactif |
| Conteneurs | Docker, Docker Compose | Déploiement des services |
| Analyses exploratoires | Jupyter / pandas | Préparation des données |
| Base relationnelle | PostgreSQL 14 | Composant préparé pour la couche de service |

---

## Structure du dépôt

```text
DataFlow360-BigData-Lambda/
├── analytics-engine/
│   ├── docker-compose.spark.yml       # Cluster Spark Master/Worker
│   ├── input.txt                     # Jeu de données pour WordCount
│   └── wordcount.py                  # Exemple Spark RDD
├── etl-governance/
│   ├── data/
│   │   ├── ventes_brutes.csv         # Données sources
│   │   ├── ventes_brutes.xlsx
│   │   └── ventes_parquet/           # Partitions Parquet par date
│   ├── notebooks/
│   ├── docker-compose.yml            # Jupyter + PostgreSQL + Adminer
│   └── 01_preparation_donnees.ipynb
├── infrastructure/
│   ├── docker-compose.yml            # HDFS, YARN et HistoryServer
│   └── hadoop-hive.env               # Configuration Hadoop/HDFS/YARN
├── ingestion-streaming/
│   ├── docker-compose.yml            # ZooKeeper + Kafka
│   ├── producer.py                   # Génération des ventes
│   └── consumer.py                   # Agrégation en micro-batches
├── observability-bi/
│   └── app.py                        # Tableau de bord Streamlit
├── scripts/
│   ├── deploy.sh                     # Déploiement global
│   └── shutdown.sh                   # Arrêt des conteneurs
├── requirements.txt                  # Dépendances Python
└── README.md
```

---

## Prérequis

- Docker Desktop ou Docker Engine
- Docker Compose v2
- Python 3.10 ou supérieur
- Au moins 8 Go de mémoire RAM recommandés
- Ports disponibles : `2181`, `8501`, `8888`, `9000`, `9092`, `9870`, `8080`, `8081`, `5432` et `7077`

> Les différents fichiers Compose démarrent plusieurs services lourds. Vérifiez les ressources allouées à Docker avant le lancement.

---

## Installation

### 1. Cloner le projet

```bash
git clone https://github.com/youlsansan123-cloud/DataFlow360-BigData-Lambda.git
cd DataFlow360-BigData-Lambda
```

### 2. Installer les dépendances Python

Créer un environnement virtuel est recommandé :

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Sous Windows (PowerShell) :

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Rendre les scripts exécutables

```bash
chmod +x scripts/deploy.sh scripts/shutdown.sh
```

### 4. Déployer la plateforme

```bash
./scripts/deploy.sh
```

Le script crée le réseau Docker `hadoop`, démarre HDFS/YARN, Spark, Kafka, puis lance Streamlit sur le port `8501`.

Pour démarrer les composants manuellement :

```bash
# Réseau partagé
docker network create hadoop 2>/dev/null || true

# Hadoop / HDFS / YARN
docker compose -f infrastructure/docker-compose.yml up -d

# Spark Master / Worker
docker compose -f analytics-engine/docker-compose.spark.yml up -d

# Kafka / ZooKeeper
docker compose -f ingestion-streaming/docker-compose.yml up -d

# Tableau de bord
streamlit run observability-bi/app.py --server.port 8501
```

### 5. Optionnel : démarrer Jupyter/PostgreSQL

```bash
docker compose -f etl-governance/docker-compose.yml up -d
```

---

## Utilisation

### Générer des ventes depuis l’interface

1. Ouvrir `http://localhost:8501`.
2. Choisir le nombre de transactions dans la barre latérale.
3. Cliquer sur **Publier vers Kafka**.
4. Observer les KPI, les graphiques et les données Parquet.

Chaque événement contient :

```json
{
  "vente_id": 4821,
  "produit": "Téléphone",
  "prix": 125000,
  "quantite": 3,
  "timestamp": 1760000000.123
}
```

Le portail publie également les transactions dans son fichier Parquet local. Le chemin par défaut est :

```text
~/tp4-kafka-streaming/data/ventes.parquet
```

Il peut être modifié avec la variable d’environnement `PARQUET_PATH`.

### Utiliser le producteur autonome

```bash
python ingestion-streaming/producer.py
```

Le producteur envoie des transactions aléatoires toutes les 20 à 100 ms dans le topic `ventes`.

### Utiliser le consommateur autonome

Dans un second terminal :

```bash
python ingestion-streaming/consumer.py
```

Le consommateur stocke un micro-batch toutes les 50 ventes dans :

```text
ingestion-streaming/data/ventes.parquet
```

**Attention :** les scripts de l’interface et du consommateur utilisent tous les deux des chemins Parquet différents. Configurez-les explicitement si vous souhaitez centraliser les données.

### Exécuter l’exemple Spark

Placez un fichier `input.txt` dans `/opt/spark-data/` du conteneur Spark, puis lancez :

```bash
docker exec spark-master spark-submit /opt/spark-apps/wordcount.py
```

Le chemin indiqué dans `wordcount.py` correspond à un montage ou emplacement qui doit être configuré dans l’image/container Spark.

---

## Flux de données

1. Un événement est créé par le simulateur Streamlit ou `producer.py`.
2. L’événement JSON est publié dans Kafka sur le topic `ventes`.
3. `consumer.py` lit les messages et les accumule dans un buffer de 50 ventes.
4. Le buffer est converti en DataFrame pandas.
5. Les données sont sérialisées en Apache Parquet avec compression Snappy.
6. Streamlit lit les données et calcule les indicateurs métier.
7. Spark/HDFS peuvent être utilisés pour les traitements distribués et l’archivage.

---

## Accès aux interfaces

| Service | URL | Identifiants |
|---|---|---|
| DataFlow 360 | http://localhost:8501 | — |
| Spark Master UI | http://localhost:8080 | — |
| HDFS NameNode UI | http://localhost:9870 | — |
| JupyterLab | http://localhost:8888 | Jeton Jupyter ou configuration locale |
| Adminer | http://localhost:8080 | — |
| PostgreSQL | `localhost:5432` | `user` / `password` / base `datadb` |

> Les ports `8080` peuvent être concurrencés par Spark ou Adminer selon les composants démarrés simultanément.

---

## Modèle de données

| Champ | Type | Description |
|---|---|---|
| `vente_id` | entier | Identifiant de transaction |
| `produit` | texte | Téléphone, Ordinateur, Casque ou Tablette |
| `prix` | entier | Prix unitaire en FCFA |
| `quantite` | entier | Nombre d’articles vendus |
| `timestamp` | nombre décimal | Timestamp Unix en secondes |

Les colonnes calculées utilisées par le portail sont :

- `chiffre_affaires = prix × quantite`
- `date_heure = timestamp converti dans le fuseau Africa/Abidjan`

---

## Arrêt de la plateforme

Arrêt de tous les conteneurs Docker actifs :

```bash
./scripts/shutdown.sh
```

Ou arrêt composant par composant :

```bash
docker compose -f ingestion-streaming/docker-compose.yml down
docker compose -f analytics-engine/docker-compose.spark.yml down
docker compose -f infrastructure/docker-compose.yml down
docker compose -f etl-governance/docker-compose.yml down
```

Pour supprimer également les volumes HDFS :

```bash
docker compose -f infrastructure/docker-compose.yml down -v
```

---

## Limites actuelles

- Le chemin Parquet n’est pas entièrement partagé entre tous les scripts.
- Le consommateur écrase le fichier Parquet toutes les 50 ventes au lieu d’ajouter les nouveaux micro-batches.
- Kafka utilise une configuration mono-broker sans réplication.
- Les données générées sont aléatoires : elles ne représentent pas un système transactionnel réel.
- HDFS, Spark, PostgreSQL et Jupyter sont provisionnés, mais ne sont pas encore intégrés dans un pipeline complet automatisé.
- Aucune authentification ni gestion des secrets n’est configurée.
- Les identifiants PostgreSQL sont des identifiants de démonstration en clair.
- Le script `shutdown.sh` arrête tous les conteneurs Docker de la machine, pas uniquement ceux du projet.

---

## Améliorations possibles

- Unifier les chemins du Data Lake et partitionner les fichiers Parquet par date/produit
- Ajouter des fichiers DLQ et des mécanismes de reprise Kafka
- Ajouter un schéma Avro ou Protobuf avec Schema Registry
- Intégrer réellement les sorties Spark à HDFS
- Charger les agrégations validées dans PostgreSQL ou un magasin analytique
- Ajouter Spark Structured Streaming pour remplacer les traitements batch manuels
- Paramétrer les chemins, ports et identifiants avec des fichiers `.env`
- Ajouter des tests unitaires, des tests d’intégration et une CI GitHub Actions
- Ajouter l’authentification au portail Streamlit
- Déployer sur Kubernetes ou une infrastructure cloud
- Remplacer les données simulées par des API POS/Kassa réelles

---

## Auteur

**Youl Sansan Fulgence**  — Élève-Ingénieur en Systèmes d'Information & Génie Logiciel (Data Engineering & Big Data)  
*Projet DataFlow 360 — Plateforme Big Data Retail (Lambda Architecture)*
