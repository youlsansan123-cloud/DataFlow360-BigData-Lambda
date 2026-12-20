# DataFlow 360 — Supervision temps réel et analytique des ventes (Architecture Lambda)

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Spark](https://img.shields.io/badge/Apache-Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Hadoop](https://img.shields.io/badge/Apache-Hadoop-66CCFF)](https://hadoop.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)

**DataFlow 360** est une plateforme Big Data de bout en bout pour l’analyse d’une activité **Retail / E-commerce**. Elle implémente une **architecture Lambda** complète reliant ingestion temps réel (**Apache Kafka**), Data Lake colonnaire (**Apache Parquet / HDFS**), traitement analytique distribué (**Apache Spark**), Serving Layer (**PostgreSQL**) et supervision interactive (**Streamlit**).

> **Mode Portfolio / Démo sans Docker inclus** : le tableau de bord Streamlit fonctionne aussi **sans Docker** (en local ou sur Streamlit Community Cloud) grâce au **Mode Sandbox Cloud** qui pré-alimente automatiquement le Data Lake Parquet.

---

## Architecture Lambda

```text
Simulateur Streamlit / producer.py
                │ JSON
                ▼
     Apache Kafka (:9092 / :29092)
            Topic : ventes
                │
       ┌────────┴────────┐
       ▼                 ▼
 [Speed Layer]     [Batch Layer]
 consumer.py       Apache Spark (ventes_batch_analytics.py)
 (micro-batch      └─► Agrégations kpi_produits & kpi_horaires
  append atomique)     (Parquet / HDFS)
       │                 │
       ▼                 ▼
 Data Lake Parquet  [Serving Layer]
 data/ventes.parquet PostgreSQL 14 (:5432) / Adminer (:8082)
       │                 │
       └────────┬────────┘
                ▼
   Streamlit — DataFlow 360 (:8501)
  (Vue Temps Réel + Vue Batch + Sandbox Cloud)
```

Toutes les stacks Docker communiquent sur un réseau partagé **`hadoop`**.

---

## Structure du dépôt

```text
DataFlow360-BigData-Lambda/
├── analytics-engine/
│   ├── jobs/
│   │   └── ventes_batch_analytics.py  # Job PySpark Batch (KPI -> Parquet & PostgreSQL)
│   ├── docker-compose.spark.yml       # Cluster Spark Master/Worker + volumes partagés
│   ├── input.txt                      # Jeu de données exemple WordCount
│   └── wordcount.py                   # Exemple Spark RDD historique
├── etl-governance/
│   ├── data/                          # Données sources ETL & partitions Parquet
│   ├── notebooks/
│   │   └── 01_preparation_donnees.ipynb
│   ├── sql/
│   │   └── init_serving_layer.sql     # Schéma PostgreSQL (kpi_produits, kpi_horaires)
│   └── docker-compose.yml             # JupyterLab + PostgreSQL + Adminer (:8082)
├── infrastructure/
│   ├── docker-compose.yml             # HDFS & YARN (réseau hadoop)
│   └── hadoop-hive.env                # Configuration Hadoop/HDFS/YARN
├── ingestion-streaming/
│   ├── docker-compose.yml             # ZooKeeper + Kafka bi-listener (:9092 & :29092)
│   ├── producer.py                    # Simulateur POS Kafka
│   └── consumer.py                    # Consommateur micro-batch (group_id + append atomique)
├── observability-bi/
│   └── app.py                         # Portail Streamlit (Temps Réel + Batch + Sandbox Cloud)
├── scripts/
│   ├── deploy.sh / deploy.ps1         # Déploiement complet Linux/macOS & Windows
│   └── shutdown.sh / shutdown.ps1     # Arrêt ciblé des stacks du projet
├── tests/
│   └── test_pipeline.py               # Tests unitaires (sans Docker)
├── .env.example                       # Configuration centralisée
├── .gitignore
├── requirements.txt                   # Dépendances légères (Streamlit Cloud, Kafka, PostgreSQL)
├── requirements-spark.txt             # Optionnel : PySpark local hors conteneur Docker
└── README.md
```

---

## Démarrage rapide

### Option A — Démo rapide sans Docker (Portfolio / 1 minute)

Idéal pour tester l'application sur n'importe quelle machine ou sur **Streamlit Community Cloud** :

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1   # Linux/macOS : source .venv/bin/activate
pip install -r requirements.txt
streamlit run observability-bi/app.py --server.port 8501
```

Ouvrir `http://localhost:8501` : l'application bascule automatiquement en **Mode Sandbox Cloud**, génère 150 ventes initiales dans `data/ventes.parquet` et permet d'injecter de nouvelles ventes en direct.

### Option B — Plateforme complète avec Docker (Kafka + Spark + HDFS + PostgreSQL)

1. Copier la configuration (optionnel, des valeurs par défaut sont prévues) :
   ```powershell
   Copy-Item .env.example .env   # Linux/macOS : cp .env.example .env
   ```
2. Lancer les services + le dashboard :
   - **Windows (PowerShell)** :
     ```powershell
     .\scripts\deploy.ps1 -WithEtl
     ```
   - **Linux / macOS (Bash)** :
     ```bash
     chmod +x scripts/deploy.sh scripts/shutdown.sh
     ./scripts/deploy.sh --with-etl
     ```

3. (Optionnel) Lancer le producteur et le consommateur Kafka autonomes dans deux terminaux :
   ```bash
   python ingestion-streaming/producer.py
   python ingestion-streaming/consumer.py
   ```
   *(Astuce : si `consumer.py` tourne en parallèle, définissez `STREAMLIT_WRITE_LOCAL_PARQUET=false` dans `.env` pour éviter les doublons.)*

4. Exécuter le **job PySpark Batch** pour alimenter Parquet et PostgreSQL :
   ```bash
   docker exec spark-master /spark/bin/spark-submit \
     --packages org.postgresql:postgresql:42.7.3 \
     /opt/spark-apps/jobs/ventes_batch_analytics.py --write-postgres
   ```

---

## Accès aux interfaces

| Service | URL | Notes / Identifiants |
|---|---|---|
| **DataFlow 360 (Streamlit)** | http://localhost:8501 | Temps réel, Batch & Sandbox Cloud |
| **Spark Master UI** | http://localhost:8080 | Cluster Spark (`7077`) |
| **HDFS NameNode UI** | http://localhost:9870 | Stockage distribué (`9000`) |
| **Adminer (PostgreSQL UI)** | http://localhost:8082 | Serveur `postgres`, `user` / `password`, base `datadb` |
| **JupyterLab** | http://localhost:8888 | Notebooks ETL & exploration |

---

## Tests & Arrêt

### Lancer les tests unitaires (sans Docker)

```bash
python -m unittest discover -s tests -v
```

### Arrêter proprement uniquement les stacks du projet

- **Windows** : `.\scripts\shutdown.ps1` (ajouter `-Volumes` pour supprimer aussi les volumes)
- **Linux / macOS** : `./scripts/shutdown.sh` (ajouter `-v` pour supprimer aussi les volumes)

---

## Auteur

**Youl Sansan Fulgence** — Élève-Ingénieur en Systèmes d'Information & Génie Logiciel (Data Engineering & Big Data)  
*Projet DataFlow 360 — Supervision temps réel et analytique des ventes (Architecture Lambda)*
