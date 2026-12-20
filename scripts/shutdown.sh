#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DOWN_ARGS=()
for arg in "$@"; do
  case "$arg" in
    -v|--volumes) DOWN_ARGS+=(-v) ;;
  esac
done

ENV_ARGS=()
if [ -f "$ROOT_DIR/.env" ]; then
  ENV_ARGS=(--env-file "$ROOT_DIR/.env")
fi

echo "🛑 Arrêt des stacks Docker DataFlow 360..."
docker compose "${ENV_ARGS[@]}" -f ingestion-streaming/docker-compose.yml down "${DOWN_ARGS[@]}" || true
docker compose "${ENV_ARGS[@]}" -f analytics-engine/docker-compose.spark.yml down "${DOWN_ARGS[@]}" || true
docker compose "${ENV_ARGS[@]}" -f infrastructure/docker-compose.yml down "${DOWN_ARGS[@]}" || true
docker compose "${ENV_ARGS[@]}" -f etl-governance/docker-compose.yml down "${DOWN_ARGS[@]}" || true

echo "✔️ Stacks DataFlow 360 arrêtées proprement (les autres conteneurs de la machine ne sont pas affectés)."
