#!/usr/bin/env bash
# Soumet deux étapes Spark (spark-submit) : 1) vérification des nœuds, 2) application autonome (entraînement + scoring).
source "$(dirname "$0")/lib.sh"
CID="$(cluster_id)"
RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"          # même format que le Lot B
echo "$RUN_ID" > "$STATE_DIR/run_id"
echo "Cluster $CID | run_id $RUN_ID | modèle $MODEL_FAMILY ($MODEL_PARAMS)"

STEPS_FILE="$STATE_DIR/steps_$RUN_ID.json"
cat > "$STEPS_FILE" <<JSON
[
  {"Type": "Spark", "Name": "check-nodes-$RUN_ID", "ActionOnFailure": "CONTINUE",
   "Args": ["--deploy-mode", "cluster",
            "$S3/application/check_nodes.py",
            "--out", "$S3/results/metrics/run_id=$RUN_ID/nodes_check.json"]},
  {"Type": "Spark", "Name": "train-score-$RUN_ID", "ActionOnFailure": "CONTINUE",
   "Args": ["--deploy-mode", "cluster",
            "--py-files", "$S3/application/ml.zip",
            "--conf", "spark.dynamicAllocation.enabled=false",
            "--num-executors", "$CORE_COUNT", "--executor-cores", "2",
            "--executor-memory", "4g", "--driver-memory", "2g",
            "$S3/application/emr_app.py",
            "--processed-dir", "$S3/processed",
            "--results-dir", "$S3/results",
            "--run-id", "$RUN_ID",
            "--family", "$MODEL_FAMILY",
            "--params", "$MODEL_PARAMS"]}
]
JSON
python3 -m json.tool "$STEPS_FILE" >/dev/null || { echo "ERREUR : JSON des étapes invalide" >&2; exit 1; }

read -r STEP1 STEP2 < <(aws emr add-steps --cluster-id "$CID" --steps "file://$STEPS_FILE" --query 'StepIds' --output text)
echo "$STEP1 $STEP2" > "$STATE_DIR/step_ids"
echo "Étapes soumises : $STEP1 (check-nodes), $STEP2 (train-score)"

FAILED=0
for S in "$STEP1" "$STEP2"; do
  echo "Attente de $S ..."
  aws emr wait step-complete --cluster-id "$CID" --step-id "$S" || FAILED=1
  aws emr describe-step --cluster-id "$CID" --step-id "$S" \
    --query 'Step.{Id:Id,Name:Name,State:Status.State,Reason:Status.FailureDetails.Reason,Message:Status.FailureDetails.Message,Log:Status.FailureDetails.LogFile}' --output table
done
if [ "$FAILED" = 1 ]; then
  echo "Une étape a échoué : consulter les journaux (bash emr/04_collect_proofs.sh), corriger, puis relancer 03." >&2
  exit 1
fi
echo "Succès. Résultats : $S3/results/{model,metrics,predictions}/run_id=$RUN_ID/"
echo "Suite : bash emr/04_collect_proofs.sh   puis   bash emr/05_terminate.sh"
