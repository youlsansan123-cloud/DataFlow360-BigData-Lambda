# DataFlow 360 — Supervision temps réel et analytique des ventes (Architecture Lambda)

Ce document est conçu comme un **guide pédagogique complet** (révision, soutenance académique, entretien technique ou présentation portfolio). Il explique **chaque concept Big Data**, **chaque conteneur Docker**, **chaque fichier du dépôt**, le **parcours exact d'une donnée**, ainsi que les **questions classiques d'un jury** avec leurs réponses.

---

## 0. Comprendre le thème simplement : « Supervision temps réel et analytique des ventes (Architecture Lambda) »

Si on décortique chaque mot du thème avec une image simple (imagine une grande chaîne de magasins comme **Jumia, Carrefour ou Orange Store**) :

- **Supervision temps réel** : suivre immédiatement ce qui se passe en caisse dès qu'un client achète (nombre de ventes, chiffre d'affaires en direct, pics d'activité).
- **Analytique des ventes** : analyser l'historique complet des transactions (téléphones, ordinateurs, tablettes, casques) pour en tirer des indicateurs métier fiables (panier moyen, meilleur produit, évolution par heure).
- **Big Data & Plateforme** : quand des centaines de caisses ou de clients en ligne achètent en même temps, un simple fichier Excel ne suffit plus : on utilise une chaîne complète d'outils distribués (*collecter → stocker → calculer → afficher*).
- **Architecture Lambda** : c'est le fait de traiter les ventes par **deux chemins en même temps**, comme dans une vraie entreprise :
  1. **Le chemin rapide (*Speed Layer*) = le compteur en direct** : dès qu'un client paie, la vente apparaît immédiatement sur l'écran pour suivre l'activité en temps réel.
  2. **Le chemin complet (*Batch Layer*) = le bilan comptable** : en parallèle, un moteur puissant (**Spark**) reprend tout l'historique des ventes, corrige les anomalies et calcule des bilans 100 % fiables (chiffre d'affaires par produit, ventes par heure).
  3. **Le guichet de consultation (*Serving Layer*) = le tableau de bord du directeur** : les bilans calculés sont rangés dans **PostgreSQL**, et **Streamlit** affiche au même endroit la vue temps réel et les bilans consolidés.

> **En une phrase simple** : *« DataFlow 360 est une chaîne d'outils qui permet à une entreprise de vente de suivre ses caisses en direct tout en calculant des bilans fiables sur tout son historique, même avec d'énormes volumes de données. »*

---

## 1. Résumé du projet en 30 secondes (Pitch)

> **DataFlow 360** est une plateforme de **supervision temps réel et analytique des ventes** basée sur une **Architecture Lambda** conteneurisée avec Docker. Elle simule des ventes en temps réel envoyées dans **Apache Kafka**, les stocke dans un **Data Lake au format Apache Parquet (Snappy)**, les agrège en distribué avec **Apache Spark** vers une **Serving Layer PostgreSQL**, et expose l'ensemble des KPI dans un tableau de bord interactif **Streamlit** — capable de tourner aussi bien sur la stack Docker complète qu'en **mode Sandbox Cloud sans Docker**.

---

## 2. Comprendre l'Architecture Lambda

Dans un système Big Data, on fait face à deux besoins opposés :
1. **Voir les données tout de suite** (faible latence, quelques secondes) → pour piloter l'activité en direct.
2. **Calculer des statistiques fiables sur de gros volumes historiques** (haute précision, tolérance aux pannes) → pour le reporting et la BI.

L'**Architecture Lambda** résout ce problème en séparant le traitement en **3 couches complémentaires** :

```text
                  ┌──────────────────────────────────────────┐
                  │   Sources : Simulateur / producer.py     │
                  └────────────────────┬─────────────────────┘
                                       │ JSON (événements de vente)
                                       ▼
                        ┌─────────────────────────────┐
                        │    Apache Kafka (Topic)     │
                        │       Topic : ventes        │
                        └──────────────┬──────────────┘
                                       │
                 ┌─────────────────────┴─────────────────────┐
                 ▼                                           ▼
     ┌───────────────────────┐                   ┌───────────────────────┐
     │   1. SPEED LAYER      │                   │   2. BATCH LAYER      │
     │   (Couche Vitesse)    │                   │   (Couche Lot)        │
     │                       │                   │                       │
     │  consumer.py          │                   │  Apache Spark         │
     │  Micro-batches →      │                   │  ventes_batch_        │
     │  data/ventes.parquet  │                   │  analytics.py         │
     │  (Data Lake Parquet)  │                   │  + HDFS / YARN        │
     └───────────┬───────────┘                   └───────────┬───────────┘
                 │                                           │
                 │                                           ▼
                 │                               ┌───────────────────────┐
                 │                               │   3. SERVING LAYER    │
                 │                               │   (Couche de Service) │
                 │                               │                       │
                 │                               │  PostgreSQL 14        │
                 │                               │  kpi_produits         │
                 │                               │  kpi_horaires         │
                 │                               └───────────┬───────────┘
                 └─────────────────────┬─────────────────────┘
                                       ▼
                        ┌─────────────────────────────┐
                        │  Observabilité & BI         │
                        │  Streamlit (:8501)          │
                        └─────────────────────────────┘
```

- **Speed Layer (Couche Vitesse)** : ingère les ventes au fil de l'eau depuis Kafka et les rend visibles quasi immédiatement dans le dashboard.
- **Batch Layer (Couche Lot)** : traite l'historique complet en distribué avec **Apache Spark** pour nettoyer les anomalies et calculer des KPI consolidés (`kpi_produits`, `kpi_horaires`).
- **Serving Layer (Couche de Service)** : stocke les résultats pré-calculés par Spark dans **PostgreSQL**, afin que les outils BI (Streamlit, Adminer, Power BI, Metabase) puissent les interroger en quelques millisecondes en SQL sans recalculer sur des millions de lignes.

---

## 3. Glossaire des termes clés du projet

### Ingestion & Streaming
| Terme | Définition simple | Rôle dans DataFlow 360 |
|---|---|---|
| **Apache Kafka** | Bus de messages distribué (système de files d'attente ultra-rapide et persistant). | Reçoit toutes les ventes JSON en temps réel et découple les émetteurs (caisses POS) des consommateurs. |
| **Broker** | Un serveur Kafka qui stocke et distribue les messages. | Notre conteneur `kafka` (mono-broker pour le développement local). |
| **Topic** | Un canal/catégorie nommé dans Kafka où sont publiés les messages. | Le topic `ventes` reçoit chaque transaction JSON. |
| **Producer (Producteur)** | Application qui envoie des messages dans un topic Kafka. | `ingestion-streaming/producer.py` et le bouton *Publier vers Kafka* de Streamlit. |
| **Consumer (Consommateur)** | Application qui lit et traite les messages d'un topic Kafka. | `ingestion-streaming/consumer.py`. |
| **Consumer Group (`group_id`)** | Identifiant logique d'un groupe de consommateurs. Kafka mémorise où chaque groupe s'est arrêté. | `dataflow360-consumer` : évite de relire tout le topic depuis zéro après un redémarrage. |
| **Offset** | Numéro de position d'un message dans une partition Kafka (comme un marque-page). | Permet la reprise exacte après une panne. |
| **Micro-batch** | Regroupement d'un petit nombre d'événements (ex. 50) avant de les écrire sur disque. | `BATCH_SIZE=50` dans `consumer.py` : évite de créer des milliers de minuscules fichiers lents à lire. |
| **Bi-listener Kafka** | Double adresse d'écoute sur un même broker Kafka (une pour l'intérieur de Docker, une pour l'hôte). | `kafka:29092` pour les conteneurs (Spark) et `localhost:9092` pour Python sur Windows/Linux. |

### Stockage & Formats Big Data
| Terme | Définition simple | Rôle dans DataFlow 360 |
|---|---|---|
| **Data Lake** | Espace de stockage centralisé conservant les données brutes ou semi-structurées à grande échelle. | Le dossier partagé `data/` (local) et **HDFS** (distribué). |
| **HDFS** *(Hadoop Distributed File System)* | Système de fichiers distribué qui découpe les gros fichiers en blocs répliqués sur plusieurs machines. | Provisionné via `namenode` et `datanode` dans `infrastructure/`. |
| **Apache Parquet** | Format de fichier **colonnaire** (les données sont stockées colonne par colonne, pas ligne par ligne). | Format du Data Lake (`data/ventes.parquet` et `data/batch_kpi/`). Beaucoup plus rapide et léger que le CSV pour les agrégations (`SUM(prix)` ne lit que la colonne `prix`). |
| **Snappy** | Algorithme de compression rapide conçu pour le Big Data (bon compromis vitesse / taille). | Utilisé lors de l'écriture des fichiers Parquet (`compression="snappy"`). |
| **Écriture atomique** | Écrire d'abord dans un fichier temporaire (`.tmp`) puis le renommer (`os.replace`). | Garantit que Streamlit ne lit jamais un fichier Parquet à moitié écrit ou corrompu. |
| **Partitionnement** | Découper un dataset Parquet en sous-dossiers par valeur d'une colonne (ex. `partition_date=2023-01-01/`). | Utilisé dans le notebook ETL (`etl-governance/notebooks/01_preparation_donnees.ipynb`). |

### Calcul distribué & Orchestration
| Terme | Définition simple | Rôle dans DataFlow 360 |
|---|---|---|
| **Apache Spark** | Moteur de calcul distribué **en mémoire (in-memory)**, beaucoup plus rapide que l'ancien MapReduce. | Exécute le job analytique `ventes_batch_analytics.py` sur `spark-master` / `spark-worker`. |
| **RDD vs DataFrame** | **RDD** : structure bas niveau (utilisée dans `wordcount.py`). **DataFrame** : table structurée avec schéma et optimiseur Catalyst (utilisée dans `ventes_batch_analytics.py`). | Montre l'évolution entre l'API historique et l'API moderne de Spark. |
| **YARN** *(Yet Another Resource Negotiator)* | Gestionnaire de ressources (CPU/RAM) d'un cluster Hadoop. | Provisionné via `resourcemanager`, `nodemanager` et `historyserver`. |
| **JDBC** *(Java Database Connectivity)* | Protocole/driver standard permettant à Spark (JVM) de lire/écrire dans une base SQL. | Permet à Spark d'écrire `kpi_produits` et `kpi_horaires` directement dans PostgreSQL (`org.postgresql:postgresql:42.7.3`). |

### Conteneurisation & Architecture logicielle
| Terme | Définition simple | Rôle dans DataFlow 360 |
|---|---|---|
| **Docker / Conteneur** | Boîte isolée contenant une application et toutes ses dépendances, reproductible sur n'importe quelle machine. | Permet de lancer Hadoop, Spark, Kafka et PostgreSQL en 30 secondes sans installation manuelle. |
| **Docker Compose** | Outil qui décrit et démarre plusieurs conteneurs à partir d'un fichier YAML. | 4 stacks modulaires (`infrastructure`, `analytics-engine`, `ingestion-streaming`, `etl-governance`). |
| **Réseau externe (`hadoop`)** | Réseau virtuel privé partagé entre plusieurs fichiers Docker Compose. | Permet aux conteneurs de se trouver par leur nom DNS (`namenode`, `kafka`, `postgres`, `spark-master`). |
| **Volume Docker** | Dossier persistant monté entre la machine hôte et un conteneur (ou géré par Docker). | Permet de partager `data/` entre Streamlit, `consumer.py`, Spark (`/opt/spark-data`) et Jupyter, et de conserver les données PostgreSQL/HDFS après un redémarrage. |
| **Mode Sandbox Cloud** | Mode de repli automatique de Streamlit quand Docker/Kafka n'est pas disponible. | Pré-remplit 150 ventes en Parquet et simule le flux en local : permet de tester le projet dans un portfolio (ex. Streamlit Cloud) **sans Docker**. |

---

## 4. Les 12 conteneurs Docker expliqués un par un

Tous ces conteneurs sont reliés au réseau Docker partagé **`hadoop`**.

### Stack 1 — `infrastructure/docker-compose.yml` (Hadoop HDFS & YARN)

| Conteneur | Image | Ports | Rôle précis | Si on l'arrête... |
|---|---|---|---|---|
| **`namenode`** | `bde2020/hadoop-namenode` | `9870` (Web UI), `9000` (RPC HDFS) | **Le cerveau de HDFS**. Stocke les métadonnées (arborescence des fichiers, emplacements des blocs sur les DataNodes), mais pas les données brutes. | Tout accès à HDFS devient impossible. |
| **`datanode`** | `bde2020/hadoop-datanode` | `9864` (interne) | **Les bras de HDFS**. Stocke physiquement les blocs de données sur le volume `hadoop_datanode`. | HDFS ne peut plus lire ni écrire de blocs. |
| **`resourcemanager`** | `bde2020/hadoop-resourcemanager` | `8088` (interne) | **Le chef d'orchestre YARN**. Reçoit les demandes de ressources (CPU/RAM) et décide quels nœuds exécutent les tâches. | Impossible de soumettre des jobs sur YARN. |
| **`nodemanager`** | `bde2020/hadoop-nodemanager` | `8042` (interne) | **L'agent YARN sur chaque nœud**. Lance et surveille les conteneurs d'exécution sur sa machine. | YARN n'a plus de capacité d'exécution. |
| **`historyserver`** | `bde2020/hadoop-historyserver` | `8188` (interne) | Archive l'historique et les logs des jobs terminés sur le volume `hadoop_historyserver`. | On perd l'historique des anciens jobs YARN. |

### Stack 2 — `analytics-engine/docker-compose.spark.yml` (Apache Spark)

| Conteneur | Image | Ports | Rôle précis | Volumes montés |
|---|---|---|---|---|
| **`spark-master`** | `bde2020/spark-master:3.1.1-hadoop3.2` | `8080` (Web UI), `7077` (cluster) | **Coordinateur du cluster Spark**. Reçoit les soumissions `spark-submit`, distribue les tâches aux workers et expose l'interface de monitoring sur `:8080`. | `./` → `/opt/spark-apps`<br>`../data` → `/opt/spark-data` |
| **`spark-worker`** | `bde2020/spark-worker:3.1.1-hadoop3.2` | `8081` (Web UI worker) | **Exécuteur Spark**. Se connecte à `spark://spark-master:7077` et exécute concrètement les partitions de calcul en mémoire. | `./` → `/opt/spark-apps`<br>`../data` → `/opt/spark-data` |

### Stack 3 — `ingestion-streaming/docker-compose.yml` (Apache Kafka)

| Conteneur | Image | Ports | Rôle précis | Détail important |
|---|---|---|---|---|
| **`zookeeper`** | `confluentinc/cp-zookeeper:7.6.0` | `2181` | **Coordinateur de cluster Kafka**. Gère les métadonnées des brokers, des topics et l'élection du leader. | Kafka dépend de ZooKeeper (`depends_on`) pour démarrer. |
| **`kafka`** | `confluentinc/cp-kafka:7.6.0` | `9092` (hôte), `29092` (interne) | **Broker événementiel**. Reçoit les ventes sur le topic `ventes` et les distribue aux consommateurs. | Configuré en **bi-listener** : `localhost:9092` depuis ton PC, `kafka:29092` depuis Spark/Docker. |

### Stack 4 — `etl-governance/docker-compose.yml` (ETL & Serving Layer)

| Conteneur | Image | Ports | Rôle précis | Détail important |
|---|---|---|---|---|
| **`postgres_tp2`** | `postgres:14` | `5432` | **Serving Layer SQL**. Stocke les tables pré-agrégées `kpi_produits` et `kpi_horaires` dans la base `datadb`. | Exécute automatiquement `sql/init_serving_layer.sql` au 1er démarrage ; persistance via le volume `postgres_data`. |
| **`adminer_tp2`** | `adminer:latest` | `8082` (→ `8080` interne) | **Interface web légère** pour explorer PostgreSQL, voir les tables et lancer des requêtes SQL. | Port déplacé sur **`8082`** pour éviter le conflit avec Spark Master UI (`8080`). |
| **`jupyter_tp2`** | `jupyter/scipy-notebook:latest` | `8888` | **Environnement JupyterLab** (Python, pandas, pyarrow) pour l'exploration et les notebooks ETL. | Monte `notebooks/`, `etl-governance/data/` et le Data Lake `../data/` (`/home/jovyan/work/datalake`). |

---

## 5. Parcours complet d'une donnée (de la vente au KPI)

Voici exactement ce qui se passe lorsqu'une vente est créée :

1. **Génération** : une vente JSON est produite par `producer.py` ou le bouton *Publier vers Kafka* de Streamlit :
   ```json
   {
     "vente_id": 4821,
     "produit": "Ordinateur",
     "prix": 520000,
     "quantite": 2,
     "timestamp": 1760000000.123
   }
   ```
2. **Ingestion (Kafka)** : l'événement est sérialisé en UTF-8 et envoyé dans le topic `ventes` du broker `kafka` (`localhost:9092`).
3. **Stockage Speed Layer (`consumer.py`)** :
   - Le consommateur lit le topic avec son `group_id` (`dataflow360-consumer`).
   - Il valide le JSON, accumule 50 ventes en mémoire (`BATCH_SIZE=50`), puis les **ajoute de manière atomique** dans `data/ventes.parquet` (compression Snappy) sans écraser l'existant.
   - Si on arrête le consommateur (`Ctrl+C`), le bloc `finally` sauvegarde le buffer restant avant de fermer.
4. **Traitement distribué Batch (`ventes_batch_analytics.py`)** :
   - Lancé dans `spark-master` via `spark-submit`.
   - Spark lit `/opt/spark-data/ventes.parquet`, filtre les lignes invalides (`prix > 0`, `quantite > 0`), calcule `chiffre_affaires = prix * quantite` et tronque les dates à l'heure (`date_trunc("hour", ...)`).
   - Spark produit deux DataFrames agrégés : `kpi_produits` et `kpi_horaires`.
   - Il les archive en Parquet dans `data/batch_kpi/` **et** les écrit dans PostgreSQL via JDBC (`jdbc:postgresql://postgres:5432/datadb`).
5. **Restitution BI (`observability-bi/app.py`)** :
   - **Onglets Temps Réel** (*Vue analytique*, *Flux temporel*, *Données Parquet*) : lisent `data/ventes.parquet` avec un cache invalidé automatiquement dès que le fichier change (`mtime`).
   - **Onglet Couche Batch (Spark / SQL)** : lit en priorité **PostgreSQL (`kpi_produits`)**, sinon les fichiers **Spark Parquet (`data/batch_kpi/`)**, sinon calcule un **fallback local** en Mode Sandbox Cloud.

---

## 6. Guide de soutenance & Questions fréquentes du jury

### Pitch structuré en 3 minutes
1. **Le besoin (30s)** : Un acteur Retail a besoin de suivre ses ventes en direct (alertes, pics d'activité) tout en produisant des indicateurs consolidés fiables pour le management.
2. **L'architecture (1 min)** : J'ai implémenté une **Architecture Lambda** conteneurisée : Kafka pour l'ingestion temps réel, Parquet/HDFS comme Data Lake, Spark pour les calculs Batch distribués, PostgreSQL comme Serving Layer, et Streamlit pour l'observabilité.
3. **Les défis techniques résolus (1 min)** :
   - Unification réseau Docker (`hadoop`) + configuration Kafka **bi-listener** (`9092` hôte / `29092` interne).
   - Résolution des conflits de ports (Adminer déplacé sur `8082`) et écriture **atomique** Parquet en mode append (zéro corruption, zéro perte de lots).
   - **Mode Sandbox Cloud** pour rendre l'application démontrable en ligne sans cluster Docker.
4. **Démonstration (30s)** : Montrer les 4 voyants verts (`Kafka`, `Spark`, `HDFS`, `PostgreSQL`), injecter 25 ventes, montrer la mise à jour en direct et l'onglet *Couche Batch (Spark / SQL)* alimenté par PostgreSQL.

### Questions pièges & réponses prêtes

- **« Pourquoi utiliser Kafka au lieu d'écrire directement dans PostgreSQL ? »**  
  *Réponse* : Kafka joue le rôle d'amortisseur (buffer) et de découplage. Si 10 000 caisses envoient des ventes en même temps ou si PostgreSQL est en maintenance, Kafka absorbe la charge sans perte de données et permet à plusieurs consommateurs (Speed Layer, Batch Layer, détection de fraude) de lire le même flux indépendamment.

- **« Pourquoi stocker en Parquet plutôt qu'en CSV ou JSON ? »**  
  *Réponse* : Parquet est un format binaire **colonnaire** compressé (Snappy) avec schéma typé intégré. Pour calculer un chiffre d'affaires, Spark ne lit que les colonnes `prix` et `quantite` (projection pushdown), ce qui réduit drastiquement les I/O disque et la taille de stockage par rapport au CSV/JSON.

- **« Pourquoi Kafka a-t-il deux ports (`9092` et `29092`) ? »**  
  *Réponse* : Un script Python sur mon PC Windows appelle `localhost:9092`, alors qu'un conteneur Spark dans Docker ne peut pas utiliser `localhost` (qui désignerait le conteneur Spark lui-même) : il doit appeler `kafka:29092` sur le réseau Docker `hadoop`. Le bi-listener permet aux deux de fonctionner simultanément.

- **« Que se passe-t-il si `consumer.py` plante au milieu d'un lot ? »**  
  *Réponse* : Grâce au `group_id` (`dataflow360-consumer`), Kafka suit les offsets consommés. De plus, l'écriture Parquet passe par un fichier `.tmp` suivi d'un `os.replace()` atomique : le Data Lake ne se retrouve jamais corrompu.

- **« Pourquoi avoir gardé un mode sans Docker ? »**  
  *Réponse* : Pour la portabilité et la démonstration portfolio (ex. Streamlit Community Cloud). L'application détecte l'état des ports réseau et bascule automatiquement en mode dégradé gracieux (Sandbox Cloud) sans modifier le code.

- **« Quelles seraient les prochaines étapes pour passer en production ? »**  
  *Réponse* : Remplacer le consumer Python par **Spark Structured Streaming**, passer à un cluster Kafka multi-brokers avec **Schema Registry (Avro)**, orchestrer les jobs Batch avec **Apache Airflow**, sécuriser les secrets/authentification et déployer sur **Kubernetes**.

---

## 7. Aide-mémoire des commandes utiles

| Action | Commande (Windows PowerShell / CMD) |
|---|---|
| **Démarrer tous les conteneurs Docker** | `.\scripts\deploy.ps1 -WithEtl -SkipDashboard` |
| **Lancer le dashboard Streamlit** | `.venv\Scripts\activate.bat` puis `streamlit run observability-bi/app.py --server.port 8501` |
| **Lancer le job PySpark Batch → PostgreSQL** | `docker exec spark-master /spark/bin/spark-submit --packages org.postgresql:postgresql:42.7.3 /opt/spark-apps/jobs/ventes_batch_analytics.py --write-postgres` |
| **Vérifier les KPI dans PostgreSQL** | `docker exec postgres_tp2 psql -U user -d datadb -c "SELECT * FROM kpi_produits;"` |
| **Lancer les tests unitaires (sans Docker)** | `python -m unittest discover -s tests -v` |
| **Tout arrêter proprement** | `.\scripts\shutdown.ps1` |
