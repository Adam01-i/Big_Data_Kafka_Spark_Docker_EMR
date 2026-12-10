#!/usr/bin/env bash
# Termine le cluster (sujet D.7) et vérifie qu'aucun cluster n'est actif. Les données dans S3 sont conservées.
source "$(dirname "$0")/lib.sh"
CID="$(cluster_id)"
aws emr terminate-clusters --cluster-ids "$CID"
echo "Terminaison demandée pour $CID ..."
aws emr wait cluster-terminated --cluster-id "$CID"
aws emr describe-cluster --cluster-id "$CID" --query 'Cluster.{Id:Id,State:Status.State,Reason:Status.StateChangeReason.Code,Ended:Status.Timeline.EndDateTime}' --output table
echo "Clusters actifs restants :"; aws emr list-clusters --active --query 'Clusters[].[Id,Status.State]' --output text
echo "(vide = aucune ressource EMR ne tourne)"
