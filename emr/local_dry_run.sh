#!/usr/bin/env bash
# Essai à blanc GRATUIT sur le cluster Docker (mêmes données, même Spark 3.5.8) AVANT de payer EMR.
# À lancer sur votre machine, depuis la racine du dépôt :  bash emr/local_dry_run.sh
set -euo pipefail
cd "$(dirname "$0")/../docker"
docker compose stop streaming >/dev/null 2>&1 || true
docker compose exec -T jupyter rm -rf /app/emr
docker compose cp ../emr jupyter:/app/emr
RUN="dryrun_$(date -u +%Y%m%dT%H%M%SZ)"
docker compose exec jupyter python /app/emr/emr_app.py \
  --processed-dir /data/processed --results-dir /results/lotC_dryrun --run-id "$RUN"
echo "Résultats : results/lotC_dryrun/{model,metrics,predictions}/run_id=$RUN/"
