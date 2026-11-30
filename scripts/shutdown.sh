#!/usr/bin/env bash
echo "🛑 Arrêt gracieux des services conteneurisés..."
docker stop $(docker ps -q) 2>/dev/null || echo "Aucun conteneur en cours d'exécution."
echo "✔️ Environnement arrêté proprement."
