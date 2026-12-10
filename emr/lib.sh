#!/usr/bin/env bash
# Fonctions communes des scripts du Lot C. À sourcer, pas à exécuter.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
if [ -f "$HERE/config.env" ]; then
  # shellcheck disable=SC1091
  source "$HERE/config.env"
else
  # shellcheck disable=SC1091
  source "$HERE/config.env.example"
fi
export AWS_DEFAULT_REGION="$AWS_REGION"      # CloudShell n'a pas toujours de région configurée
S3="s3://$BUCKET"
STATE_DIR="$HERE/.state"
mkdir -p "$STATE_DIR"

need() { command -v "$1" >/dev/null 2>&1 || { echo "ERREUR : '$1' introuvable" >&2; exit 1; }; }
need aws

cluster_id() {
  [ -f "$STATE_DIR/cluster_id" ] || { echo "ERREUR : aucun cluster enregistré (lancer 02_create_cluster.sh)" >&2; exit 1; }
  cat "$STATE_DIR/cluster_id"
}
