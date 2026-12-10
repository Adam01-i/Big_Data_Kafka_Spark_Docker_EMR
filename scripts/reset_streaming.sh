#!/usr/bin/env bash
# Remet à zéro les sorties et checkpoints du streaming (à utiliser avec un topic recréé).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker/docker-compose.yml stop streaming || true
sudo rm -rf checkpoints/* data/raw/*
echo "Sorties et checkpoints supprimés."
