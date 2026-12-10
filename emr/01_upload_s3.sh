#!/usr/bin/env bash
# À lancer dans CloudShell, depuis le dossier du bundle :  bash emr/01_upload_s3.sh
# Dépose application/, processed/ et raw/ dans le bucket. Aucun mélange test / production simulée : les
# prédictions vont dans results/, le test et le scoring ont chacun leur sous-dossier dans processed/.
source "$(dirname "$0")/lib.sh"
echo "== Identité AWS (compte masqué) =="
aws sts get-caller-identity --query Arn --output text | sed -E 's/[0-9]{12}/<compte>/'
aws s3api head-bucket --bucket "$BUCKET" && echo "bucket $BUCKET : accessible"

for f in application/ml.zip application/emr_app.py application/check_nodes.py; do
  [ -f "$ROOT/$f" ] || { echo "ERREUR : $f absent du bundle" >&2; exit 1; }
done
aws s3 sync "$ROOT/application" "$S3/application/" --only-show-errors
aws s3 sync "$ROOT/processed"   "$S3/processed/"   --exclude '*.crc' --only-show-errors
[ -d "$ROOT/raw" ] && aws s3 sync "$ROOT/raw" "$S3/raw/" --exclude '*.crc' --only-show-errors

echo "== Contenu déposé =="
for p in application processed raw; do
  echo "--- $S3/$p/"
  aws s3 ls "$S3/$p/" --recursive --human-readable --summarize | tail -n 25
done
