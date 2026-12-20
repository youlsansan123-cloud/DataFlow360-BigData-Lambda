#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

WITH_ETL=false
for arg in "$@"; do
  case "$arg" in
    --with-etl) WITH_ETL=true ;;
  esac
done

ENV_ARGS=()
if [ -f "$ROOT_DIR/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
  ENV_ARGS=(--env-file "$ROOT_DIR/.env")
fi

DOCKER_NETWORK="${DOCKER_NETWORK:-hadoop}"
STREAMLIT_PORT="${STREAMLIT_PORT:-8501}"

mkdir -p "$ROOT_DIR/data"

echo "🌐 [1/5] Initialisation du réseau Docker ($DOCKER_NETWORK)..."
docker network create "$DOCKER_NETWORK" 2>/dev/null || true

echo "🗄️ [2/5] Déploiement du Data Lake distribué (HDFS & YARN)..."
docker compose "${ENV_ARGS[@]}" -f infrastructure/docker-compose.yml up -d

echo "⚙️ [3/5] Déploiement du moteur de calcul distribué (Apache Spark)..."
docker compose "${ENV_ARGS[@]}" -f analytics-engine/docker-compose.spark.yml up -d

echo "📡 [4/5] Déploiement du bus événementiel temps réel (Apache Kafka)..."
docker compose "${ENV_ARGS[@]}" -f ingestion-streaming/docker-compose.yml up -d

if [ "$WITH_ETL" = true ]; then
  echo "🧪 [4b] Déploiement de la stack ETL & Serving (Jupyter / PostgreSQL / Adminer)..."
  docker compose "${ENV_ARGS[@]}" -f etl-governance/docker-compose.yml up -d
fi

echo "📊 [5/5] Démarrage du portail DataFlow 360 (http://localhost:$STREAMLIT_PORT)..."
python3 -m streamlit run observability-bi/app.py --server.port "$STREAMLIT_PORT"
