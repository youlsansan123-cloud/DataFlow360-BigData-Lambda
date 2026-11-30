#!/usr/bin/env bash
set -e

echo "🌐 [1/5] Initialisation du réseau virtuel de la plateforme..."
docker network create hadoop 2>/dev/null || true

echo "🗄️ [2/5] Déploiement du Data Lake distribué (HDFS & YARN)..."
(cd infrastructure && docker compose up -d)

echo "⚙️ [3/5] Déploiement du moteur de calcul distribué (Apache Spark)..."
(cd analytics-engine && docker compose -f docker-compose.spark.yml up -d)

echo "📡 [4/5] Déploiement du bus événementiel temps réel (Apache Kafka)..."
(cd ingestion-streaming && docker compose up -d)

echo "📊 [5/5] Démarrage du portail DataFlow 360 (BI & Observabilité)..."
python3 -m streamlit run observability-bi/app.py --server.port 8501
