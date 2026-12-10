#!/usr/bin/env python3
"""Vérifie les sorties Parquet du streaming : volumes, répartition par source, doublons, rejets.
Lancement : docker compose run --rm --entrypoint spark-submit producer --master local[2] /app/streaming/check_output.py
"""
import sys
from pyspark.sql import SparkSession, functions as F

base = sys.argv[1] if len(sys.argv) > 1 else "/data/raw"
spark = SparkSession.builder.master("local[2]").appName("check-output").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

valid = spark.read.parquet(f"{base}/orders_valid")
total, distinct = valid.count(), valid.select("order_id").distinct().count()
print("\n=== orders_valid ===")
print(f"lignes={total}  order_id distincts={distinct}  doublons={total - distinct}")
valid.groupBy("source").count().orderBy("source").show()
print("Répartition par partition Kafka :")
valid.groupBy("kafka_partition").count().orderBy("kafka_partition").show()
valid.select("order_id", "source", "event_time", "n_items", "total_price", "total_freight",
             "main_category", "promised_days", "approval_delay_hours").show(5, truncate=False)

try:
    rej = spark.read.parquet(f"{base}/orders_rejected")
    print("=== orders_rejected ===")
    print(f"lignes={rej.count()}")
    rej.groupBy("reject_reason").count().orderBy(F.desc("count")).show(truncate=False)
except Exception as exc:  # dossier absent si aucun rejet
    print("=== orders_rejected === aucun fichier (", type(exc).__name__, ")")
spark.stop()
