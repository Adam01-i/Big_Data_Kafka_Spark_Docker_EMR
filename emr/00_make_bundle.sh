#!/usr/bin/env bash
# À lancer SUR VOTRE MACHINE, à la racine du dépôt :  bash emr/00_make_bundle.sh [--no-raw]
# Construit dist/lotC_bundle.zip (à téléverser dans AWS CloudShell : Actions > Upload file) contenant :
#   application/ (ml.zip, emr_app.py, check_nodes.py)  processed/ (datasets préparés)  raw/ (Parquet du streaming)  emr/ (scripts)
set -euo pipefail
cd "$(dirname "$0")/.."
WITH_RAW=1; [ "${1:-}" = "--no-raw" ] && WITH_RAW=0
command -v zip >/dev/null || { echo "ERREUR : installer zip (sudo apt install zip)"; exit 1; }
for d in ml emr data/processed; do [ -d "$d" ] || { echo "ERREUR : dossier $d absent (lancer depuis la racine du dépôt)"; exit 1; }; done
for s in train validation test scoring; do
  ls data/processed/$s/*.parquet >/dev/null 2>&1 || { echo "ERREUR : data/processed/$s sans fichier Parquet (Lot B non exécuté ?)"; exit 1; }
done

OUT=dist/lotC_bundle
rm -rf dist && mkdir -p "$OUT/application" "$OUT/processed" "$OUT/emr"
( zip -q -r "$OUT/application/ml.zip" ml -x '*/__pycache__/*' '*.pyc' )
cp emr/emr_app.py emr/check_nodes.py "$OUT/application/"
cp emr/*.sh emr/config.env.example "$OUT/emr/"
[ -f emr/README_LOTC.md ] && cp emr/README_LOTC.md "$OUT/emr/"
cp -r data/processed/. "$OUT/processed/"
if [ "$WITH_RAW" = 1 ] && [ -d data/raw ]; then mkdir -p "$OUT/raw" && cp -r data/raw/. "$OUT/raw/"; fi
find "$OUT" -name '*.crc' -delete
( cd dist && zip -q -r lotC_bundle.zip lotC_bundle )
echo "== Contenu de ml.zip =="; unzip -l "$OUT/application/ml.zip" | tail -n +4 | head -20
echo "== Bundle =="; du -sh dist/lotC_bundle.zip; echo "-> dist/lotC_bundle.zip"
