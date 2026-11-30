# DataFlow 360 — Modern Retail Data Platform (Lambda Architecture)

Plateforme complète d'ingénierie des données conçue pour le pilotage analytique d'une activité commerciale (Retail & E-commerce). Elle unifie l'ingestion événementielle temps réel, le stockage distribué haute performance et la Business Intelligence opérationnelle au sein d'une **Architecture Lambda** conteneurisée.

---

## Problématique Métier & Solution Technique

* **Découplage & Résilience :** Ingestion asynchrone des flux de caisse (POS) via **Apache Kafka**.
* **Optimisation du Stockage (Data Lake) :** Sérialisation colonnaire **Apache Parquet** avec compression **Snappy** (réduction de ~70 % de l'empreinte disque).
* **Traitement Hybride (Batch & Streaming) :** Calculs distribués en mémoire vive avec **Apache Spark** et archivage distribué tolérant aux pannes sur **Hadoop HDFS**.
* **Observabilité & BI Temps Réel :** Portail web **DataFlow 360** intégrant sondes réseau TCP (Health Check), simulateur de charge POS et tableaux de bord interactifs.

---

## Architecture de la Plateforme

```text
[Caisses POS / API Ventes] ──(JSON)──▶ [Apache Kafka :9092] ──▶ [Micro-Batch Consumer]
                                                                          │
                                                                          ▼
                                                         [Data Lake : Parquet / Snappy]
                                                                 │                │
                         ┌───────────────────────────────────────┘                └───────────────────────────────────────┐
                         ▼                                                                                                ▼
         [Batch & Analytics Layer]                                                                        [Serving & Observability Layer]
 • Hadoop HDFS (:9870) : Stockage froid distribué                                                 • Portail DataFlow 360 (:8501)
 • ETL Governance : Nettoyage & PostgreSQL                                                        • KPI décisionnels & export CSV
 • Apache Spark (:8080) : Agrégations SQL en RAM                                                  • Monitoring TCP (9092 / 8080 / 9870)
