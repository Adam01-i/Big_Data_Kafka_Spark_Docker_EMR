#!/usr/bin/env bash
# Rassemble les preuves d'exécution dans proofs/<run_id>/ (état du cluster, étapes, objets S3, métriques, journaux).
source "$(dirname "$0")/lib.sh"
CID="$(cluster_id)"; RUN_ID="$(cat "$STATE_DIR/run_id")"
OUT="$ROOT/proofs/$RUN_ID"; mkdir -p "$OUT"
{
  echo "### Cluster"
  aws emr describe-cluster --cluster-id "$CID" --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Release:ReleaseLabel,Apps:Applications[].[Name,Version],Created:Status.Timeline.CreationDateTime,Ready:Status.Timeline.ReadyDateTime,Ended:Status.Timeline.EndDateTime}' --output json
  echo "### Groupes d'instances"
  aws emr list-instance-groups --cluster-id "$CID" --query 'InstanceGroups[].{Role:InstanceGroupType,Type:InstanceType,Requested:RequestedInstanceCount,Running:RunningInstanceCount,State:Status.State}' --output table
  echo "### Étapes"
  aws emr list-steps --cluster-id "$CID" --query 'Steps[].{Id:Id,Name:Name,State:Status.State,Start:Status.Timeline.StartDateTime,End:Status.Timeline.EndDateTime}' --output table
  echo "### Objets produits dans S3"
  aws s3 ls "$S3/results/" --recursive --human-readable | grep "run_id=$RUN_ID"
} | tee "$OUT/00_cluster_etapes_s3.txt"

aws s3 cp "$S3/results/metrics/run_id=$RUN_ID/" "$OUT/metrics/" --recursive --only-show-errors
aws s3 cp "$S3/results/predictions/run_id=$RUN_ID/scoring_csv/" "$OUT/scoring_csv/" --recursive --exclude '*' --include '*.csv' --only-show-errors
echo; echo "### Aperçu des prédictions"; head -n 6 "$OUT"/scoring_csv/*.csv | tee "$OUT/01_apercu_predictions.txt"
echo; echo "### Vérification des nœuds"; cat "$OUT/metrics/nodes_check.json"
echo; echo "### Résumé métriques"
python3 - "$OUT/metrics/metrics.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
print("modèle :", m["selection"]["family"], m["selection"]["params"], "| seuil", m["selection"]["threshold"])
for s in ("validation", "test"):
    d = m[s]; print("%-10s PR-AUC %.4f ROC-AUC %.4f précision %.4f rappel %.4f F1 %.4f  %s" % (s, d["pr_auc"], d["roc_auc"], d["precision"], d["recall"], d["f1"], d["confusion"]))
print("reproductibilité vs Lot B :", json.dumps(m["reproducibility_vs_lotB"].get("deltas_emr_minus_lotB"), ensure_ascii=False), "->", m["reproducibility_vs_lotB"].get("reproduced"))
PY

echo; echo "### Journaux Spark (s3://.../logs : livraison différée de quelques minutes)"
mkdir -p "$OUT/logs"
aws s3 cp "$S3/logs/$CID/steps/" "$OUT/logs/steps/" --recursive --only-show-errors 2>/dev/null || echo "journaux d'étapes pas encore livrés"
aws s3 cp "$S3/logs/$CID/containers/" "$OUT/logs/containers/" --recursive --exclude '*' --include '*container_*_000001/stdout.gz' --only-show-errors 2>/dev/null || true
find "$OUT/logs" -name 'stdout.gz' -exec sh -c 'zcat "$1" 2>/dev/null | grep -E "^\[(LOTC|NODES)\]"' _ {} \; | tee "$OUT/02_journal_lotc.txt" | head -n 40
echo; echo "Preuves enregistrées dans $OUT"
