#!/usr/bin/env python3
"""
Spark Structured Streaming : Kafka -> validation / dédoublonnage / enrichissement -> Parquet.

Chaîne : topic Kafka (readStream) -> from_json (schéma explicite) -> contrôles qualité
         -> [valides]  : dropDuplicatesWithinWatermark(order_id) + features d'agrégation -> Parquet
         -> [rejetés]  : payload brut + motif -> Parquet
Chaque sortie a son propre checkpoint (reprise exacte des offsets après arrêt/redémarrage).

Lancement (voir README) :  docker compose up -d streaming
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

TOPIC_DEFAULT = "orders.events"
VALID_SOURCES = ["historical", "synthetic"]

# --------------------------------------------------------------------------- schéma explicite
ITEM_SCHEMA = StructType([
    StructField("order_item_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("seller_state", StringType()),
    StructField("seller_zip_code_prefix", IntegerType()),
    StructField("product_category_name", StringType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
    StructField("shipping_limit_date", StringType()),
    StructField("product_weight_g", DoubleType()),
    StructField("product_volume_cm3", DoubleType()),
])
PAYMENT_SCHEMA = StructType([
    StructField("payment_type", StringType()),
    StructField("payment_installments", IntegerType()),
    StructField("payment_value", DoubleType()),
])
EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
    StructField("produced_at", StringType()),
    StructField("source", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("customer_state", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_zip_code_prefix", IntegerType()),
    StructField("purchase_timestamp", StringType()),
    StructField("approved_at", StringType()),
    StructField("estimated_delivery_date", StringType()),
    StructField("items", ArrayType(ITEM_SCHEMA)),
    StructField("payments", ArrayType(PAYMENT_SCHEMA)),
    StructField("_corrupt_record", StringType()),   # reçoit le JSON brut en cas d'échec de parsing
])


# --------------------------------------------------------------------------- lecture Kafka
def read_kafka(spark, bootstrap, topic, starting_offsets, max_offsets):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", starting_offsets)   # ignoré dès qu'un checkpoint existe
              .option("failOnDataLoss", "false"))
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


def normalize_raw(kafka_df):
    """Colonnes Kafka -> colonnes de travail (valable aussi pour un DataFrame de test)."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
    )


# --------------------------------------------------------------------------- parsing + qualité
def parse_and_check(raw):
    """Décode le JSON avec le schéma explicite et calcule un motif de rejet (vide = valide)."""
    p = raw.withColumn(
        "event",
        F.from_json("raw_value", EVENT_SCHEMA,
                    {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}))
    e = F.col("event")
    event_ts = e["event_time"].cast("timestamp")
    purchase_ts = e["purchase_timestamp"].cast("timestamp")
    estimated_ts = e["estimated_delivery_date"].cast("timestamp")
    items, pays = e["items"], e["payments"]

    def f(cond):                      # condition NULL => considérée fausse (pas de rejet)
        return F.coalesce(cond, F.lit(False))

    checks = [
        ("malformed_json", e.isNull() | e["_corrupt_record"].isNotNull()),
        ("missing_order_id", f(e["order_id"].isNull() | (F.trim(e["order_id"]) == ""))),
        ("missing_event_id", f(e["event_id"].isNull())),
        ("bad_event_type", f(e["event_type"].isNull() | (e["event_type"] != "order_validated"))),
        ("bad_source", f(e["source"].isNull() | ~e["source"].isin(*VALID_SOURCES))),
        ("bad_event_time", f(event_ts.isNull())),
        ("bad_purchase_ts", f(purchase_ts.isNull())),
        ("bad_estimated_date", f(estimated_ts.isNull())),
        ("estimated_before_purchase", f(estimated_ts < purchase_ts)),
        ("no_items", f(items.isNull() | (F.size(items) == 0))),
        ("bad_item_amount", f(F.exists(items, lambda x: x["price"].isNull() | (x["price"] < 0)
                                       | x["freight_value"].isNull() | (x["freight_value"] < 0)))),
        ("negative_payment", f(F.exists(pays, lambda x: x["payment_value"] < 0))),
    ]
    malformed = checks[0][1]
    other_reasons = F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, cond in checks[1:]])
    # JSON illisible : un seul motif (les autres contrôles n'ont alors aucun sens)
    reason = F.when(malformed, F.lit("malformed_json")).otherwise(other_reasons)
    return (p.withColumn("reject_reason", reason)
             .withColumn("is_valid", F.col("reject_reason") == ""))


def split_valid_rejected(checked):
    rejected = checked.filter(~F.col("is_valid")).select(
        F.col("raw_value"), F.col("reject_reason"),
        F.col("event.event_id").alias("event_id"), F.col("event.order_id").alias("order_id"),
        "kafka_key", "kafka_partition", "kafka_offset", "kafka_ts",
        F.current_timestamp().alias("ingested_at"))
    valid = checked.filter(F.col("is_valid")).select("event.*", "kafka_partition", "kafka_offset", "kafka_ts") \
                   .drop("_corrupt_record")
    return valid, rejected


# --------------------------------------------------------------------------- enrichissement
def enrich(valid):
    """Typage + agrégations au niveau COMMANDE, uniquement avec des informations connues à la validation."""
    ts = lambda c: F.col(c).cast("timestamp")
    v = (valid
         .withColumn("event_ts", ts("event_time"))
         .withColumn("purchase_ts", ts("purchase_timestamp"))
         .withColumn("approved_ts", ts("approved_at"))
         .withColumn("estimated_ts", ts("estimated_delivery_date")))
    ref_ts = F.coalesce(F.col("approved_ts"), F.col("purchase_ts"))   # instant de prédiction
    items, pays = F.col("items"), F.col("payments")

    main_item = F.array_max(F.transform(items, lambda x: F.struct(
        x["price"].alias("price"), x["seller_state"].alias("seller_state"),
        x["seller_zip_code_prefix"].alias("seller_zip_code_prefix"),
        x["product_category_name"].alias("product_category_name"))))
    main_pay = F.array_max(F.transform(pays, lambda p: F.struct(
        p["payment_value"].alias("payment_value"), p["payment_type"].alias("payment_type"))))
    min_ship = F.array_min(F.transform(items, lambda x: x["shipping_limit_date"].cast("timestamp")))

    total_price = F.aggregate(items, F.lit(0.0), lambda a, x: a + x["price"])
    total_freight = F.aggregate(items, F.lit(0.0), lambda a, x: a + x["freight_value"])

    v = (v
         .withColumn("n_items", F.size(items))
         .withColumn("n_products", F.size(F.array_distinct(F.transform(items, lambda x: x["product_id"]))))
         .withColumn("n_sellers", F.size(F.array_distinct(F.transform(items, lambda x: x["seller_id"]))))
         .withColumn("total_price", total_price)
         .withColumn("total_freight", total_freight)
         .withColumn("freight_to_price", F.when(total_price > 0, total_freight / total_price))
         .withColumn("total_weight_g", F.aggregate(items, F.lit(0.0),
                                                   lambda a, x: a + F.coalesce(x["product_weight_g"], F.lit(0.0))))
         .withColumn("total_volume_cm3", F.aggregate(items, F.lit(0.0),
                                                     lambda a, x: a + F.coalesce(x["product_volume_cm3"], F.lit(0.0))))
         .withColumn("has_missing_dimensions", F.exists(items, lambda x: x["product_weight_g"].isNull()
                                                        | x["product_volume_cm3"].isNull()))
         .withColumn("main_category", main_item["product_category_name"])
         .withColumn("main_seller_state", main_item["seller_state"])
         .withColumn("main_seller_zip_code_prefix", main_item["seller_zip_code_prefix"])
         .withColumn("same_state_as_main_seller", F.col("customer_state") == F.col("main_seller_state"))
         .withColumn("payment_type_main", main_pay["payment_type"])
         .withColumn("n_payment_methods", F.size(F.coalesce(pays, F.array())))
         .withColumn("total_payment_value", F.aggregate(F.coalesce(pays, F.array().cast(
             ArrayType(PAYMENT_SCHEMA))), F.lit(0.0), lambda a, p: a + p["payment_value"]))
         .withColumn("max_installments", F.array_max(F.transform(
             F.coalesce(pays, F.array().cast(ArrayType(PAYMENT_SCHEMA))), lambda p: p["payment_installments"])))
         .withColumn("purchase_hour", F.hour("purchase_ts"))
         .withColumn("purchase_dow", F.dayofweek("purchase_ts"))
         .withColumn("purchase_month", F.month("purchase_ts"))
         .withColumn("approval_delay_hours",
                     (F.col("approved_ts").cast("double") - F.col("purchase_ts").cast("double")) / 3600.0)
         .withColumn("promised_days",
                     (F.col("estimated_ts").cast("double") - ref_ts.cast("double")) / 86400.0)
         .withColumn("shipping_limit_lead_days",
                     (min_ship.cast("double") - ref_ts.cast("double")) / 86400.0)
         .withColumn("event_date", F.to_date("event_ts"))
         .withColumn("ingested_at", F.current_timestamp()))
    return v


def deduplicate(df, watermark):
    """Un événement 'order_validated' par commande, dans la fenêtre du watermark (temps Kafka)."""
    return df.withWatermark("kafka_ts", watermark).dropDuplicatesWithinWatermark(["order_id"])


def build_outputs(raw, dedup_watermark="1 hour"):
    checked = parse_and_check(raw)
    valid, rejected = split_valid_rejected(checked)
    return deduplicate(enrich(valid), dedup_watermark), rejected


# --------------------------------------------------------------------------- application
def get_args(argv=None):
    ap = argparse.ArgumentParser(description="Kafka -> Spark Structured Streaming -> Parquet")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default=TOPIC_DEFAULT)
    ap.add_argument("--output-dir", default="/data/raw", help="sorties Parquet (orders_valid, orders_rejected)")
    ap.add_argument("--checkpoint-dir", default="/checkpoints", help="checkpoints (un sous-dossier par sortie)")
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--max-offsets-per-trigger", type=int, default=5000)
    ap.add_argument("--trigger-seconds", type=int, default=10)
    ap.add_argument("--dedup-watermark", default="1 hour")
    ap.add_argument("--available-now", action="store_true",
                    help="traite tout le backlog disponible puis s'arrête (tests)")
    return ap.parse_args(argv)


def main(argv=None):
    a = get_args(argv)
    spark = SparkSession.builder.appName("orders-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = normalize_raw(read_kafka(spark, a.bootstrap, a.topic, a.starting_offsets, a.max_offsets_per_trigger))
    valid, rejected = build_outputs(raw, a.dedup_watermark)
    trigger = {"availableNow": True} if a.available_now else {"processingTime": f"{a.trigger_seconds} seconds"}

    q_valid = (valid.writeStream.format("parquet").outputMode("append")
               .option("path", f"{a.output_dir}/orders_valid")
               .option("checkpointLocation", f"{a.checkpoint_dir}/orders_valid")
               .partitionBy("source").queryName("orders_valid").trigger(**trigger).start())
    q_rejected = (rejected.writeStream.format("parquet").outputMode("append")
                  .option("path", f"{a.output_dir}/orders_rejected")
                  .option("checkpointLocation", f"{a.checkpoint_dir}/orders_rejected")
                  .queryName("orders_rejected").trigger(**trigger).start())

    print(f"[INFO] Streaming démarré : topic={a.topic} bootstrap={a.bootstrap} "
          f"sorties={a.output_dir} checkpoints={a.checkpoint_dir}", flush=True)
    queries = [q_valid, q_rejected]
    try:
        while any(q.isActive for q in queries):
            spark.streams.awaitAnyTermination(30)
            for q in queries:
                p = q.lastProgress
                if p:
                    print(f"[PROGRESS] {q.name}: batch={p['batchId']} rows={p['numInputRows']} "
                          f"in/s={p.get('inputRowsPerSecond')} offsets_end={p['sources'][0]['endOffset']}", flush=True)
            if a.available_now and not any(q.isActive for q in queries):
                break
    except KeyboardInterrupt:
        print("[INFO] Arrêt demandé", flush=True)
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
