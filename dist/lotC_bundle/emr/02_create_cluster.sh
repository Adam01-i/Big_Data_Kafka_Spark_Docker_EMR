#!/usr/bin/env bash
# Crée le cluster EMR (Spark seulement), attend qu'il soit prêt. Coût : 3 x m5.xlarge tant qu'il vit.
source "$(dirname "$0")/lib.sh"
VCPU_PER_NODE=4; NODES=$((1 + CORE_COUNT)); VCPU=$((NODES * VCPU_PER_NODE))
echo "Cluster : 1 master $MASTER_TYPE + $CORE_COUNT core $CORE_TYPE = $VCPU vCPU (quota Standard : 16)"
[ "$VCPU" -le 16 ] || { echo "ERREUR : dépasse le quota de 16 vCPU" >&2; exit 1; }

ACTIVE=$(aws emr list-clusters --active --query 'length(Clusters)' --output text)
[ "$ACTIVE" = "0" ] || { echo "ERREUR : $ACTIVE cluster(s) déjà actif(s) ; les terminer ou utiliser 05_terminate.sh" >&2; exit 1; }
for s in train validation test scoring; do
  aws s3 ls "$S3/processed/$s/" >/dev/null 2>&1 || { echo "ERREUR : $S3/processed/$s/ vide (lancer 01_upload_s3.sh)" >&2; exit 1; }
done
aws s3 ls "$S3/application/emr_app.py" >/dev/null || { echo "ERREUR : application absente de S3" >&2; exit 1; }

NAME="olist-lotC-$(date -u +%Y%m%d-%H%M)"
CID=$(aws emr create-cluster \
  --name "$NAME" \
  --release-label "$RELEASE_LABEL" \
  --applications Name=Spark \
  --instance-groups \
      "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=$MASTER_TYPE,Name=primary" \
      "InstanceGroupType=CORE,InstanceCount=$CORE_COUNT,InstanceType=$CORE_TYPE,Name=core" \
  --service-role "$EMR_SERVICE_ROLE" \
  --ec2-attributes "InstanceProfile=$EC2_INSTANCE_PROFILE,KeyName=$KEY_NAME,SubnetId=$SUBNET_ID,EmrManagedMasterSecurityGroup=$MASTER_SG,EmrManagedSlaveSecurityGroup=$SLAVE_SG" \
  --log-uri "$S3/logs/" \
  --auto-termination-policy "IdleTimeout=$IDLE_TIMEOUT_SECONDS" \
  --tags Project=olist-lotC for-use-with-amazon-emr-managed-policies=true \
  --query ClusterId --output text)
echo "$CID" > "$STATE_DIR/cluster_id"
echo "Cluster créé : $CID ($NAME). Attente de l'état WAITING (5 à 10 min)..."
aws emr wait cluster-running --cluster-id "$CID"
aws emr describe-cluster --cluster-id "$CID" \
  --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Release:ReleaseLabel,Master:MasterPublicDnsName}' --output table
echo "Prêt. Suite : bash emr/03_submit_steps.sh"
