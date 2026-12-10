"""Préparation des données et features du Lot B (PySpark pur, réutilisable sur EMR).

Deux niveaux :
  (a) construction des datasets : événements Kafka->Parquet (Lot A) + labels/populations/géolocalisation (CSV Olist)
  (b) features : transformations apprises sur le train + pipeline Spark ML, partagés avec l'application EMR (Lot C).

Aucun chemin local en dur : tous les chemins sont des arguments. Compatible Python 3.9 / 3.11.
"""
from __future__ import annotations

import json
import os

from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import Window
from pyspark.sql import functions as F

# --------------------------------------------------------------------------- constantes
IN_FLIGHT_STATUSES = ["created", "approved", "invoiced", "processing", "shipped"]
ORDERS_FILE = "olist_orders_dataset.csv"
GEO_FILE = "olist_geolocation_dataset.csv"
BR_LAT = (-34.0, 5.3)      # boîte englobante du Brésil (points aberrants écartés)
BR_LNG = (-74.0, -34.0)
EARTH_RADIUS_KM = 6371.0

# Colonnes lues dans le Parquet du streaming (produites par enrich() du Lot A)
EVENT_COLUMNS = [
    "order_id", "purchase_timestamp", "approved_at", "source",
    "customer_state", "customer_zip_code_prefix", "main_seller_state", "main_seller_zip_code_prefix",
    "main_category", "payment_type_main", "n_items", "n_products", "n_sellers",
    "total_price", "total_freight", "freight_to_price", "total_weight_g", "total_volume_cm3",
    "has_missing_dimensions", "same_state_as_main_seller", "n_payment_methods", "total_payment_value",
    "max_installments", "approval_delay_hours", "promised_days", "shipping_limit_lead_days",
]

# --------------------------------------------------------------------------- LISTE BLANCHE de features
# Toutes connues à l'instant de prédiction (validation = approved_at, sinon purchase_timestamp).
# Exclus volontairement : kafka_*, ingested_at, produced_at, event_*, ids, statut, dates de livraison, avis.
NUMERIC_FEATURES = [
    "n_items", "n_products", "n_sellers", "total_price", "total_freight", "freight_to_price",
    "total_weight_g", "total_volume_cm3", "n_payment_methods", "total_payment_value", "max_installments",
    "purchase_hour", "purchase_dow", "purchase_month", "approval_delay_hours", "promised_days",
    "shipping_limit_lead_days", "distance_km",
]
FLAG_FEATURES = ["has_missing_dimensions", "same_state_as_main_seller", "is_approved_missing", "distance_is_imputed"]
CATEGORICAL_FEATURES = ["customer_state", "main_seller_state", "main_category", "payment_type_main"]
LOG_FEATURES = ["total_price", "total_freight", "freight_to_price", "total_weight_g", "total_volume_cm3",
                "total_payment_value"]
CLIP_FEATURES = LOG_FEATURES + ["n_items", "n_products", "n_sellers", "n_payment_methods", "max_installments",
                                "approval_delay_hours", "promised_days", "shipping_limit_lead_days", "distance_km"]
META_COLUMNS = ["order_id", "purchase_timestamp", "source", "population", "split", "distance_fallback_level"]
LABEL_COLUMN = "is_delayed"


def dataset_columns():
    return META_COLUMNS + [LABEL_COLUMN] + NUMERIC_FEATURES + FLAG_FEATURES + CATEGORICAL_FEATURES


def _csv(spark, directory, name):
    return spark.read.option("header", True).csv(directory.rstrip("/") + "/" + name)


# --------------------------------------------------------------------------- (a) populations et label
def _dates(df):
    return (F.to_date(F.substring(F.col("order_delivered_customer_date"), 1, 10)),
            F.to_date(F.substring(F.col("order_estimated_delivery_date"), 1, 10)))


def label_audit(spark, olist_dir):
    """Quantifie les règles de filtrage du label (dates calendaires)."""
    o = _csv(spark, olist_dir, ORDERS_FILE)
    d_deliv, d_est = _dates(o)
    st = F.col("order_status")
    labelled = (st == "delivered") & d_deliv.isNotNull() & d_est.isNotNull()
    r = o.agg(
        F.count(F.lit(1)).alias("orders_total"),
        F.sum((st == "delivered").cast("int")).alias("delivered"),
        F.sum(((st == "delivered") & d_deliv.isNull()).cast("int")).alias("delivered_without_delivery_date"),
        F.sum(((st != "delivered") & d_deliv.isNotNull()).cast("int")).alias("not_delivered_with_delivery_date"),
        F.sum(labelled.cast("int")).alias("labelled"),
        F.sum((labelled & (d_deliv > d_est)).cast("int")).alias("delayed"),
        F.sum(st.isin(*IN_FLIGHT_STATUSES).cast("int")).alias("in_flight_all"),
    ).first().asDict()
    r["on_time"] = r["labelled"] - r["delayed"]
    r["excluded_from_label"] = r["orders_total"] - r["labelled"]
    r["delayed_pct"] = round(100.0 * r["delayed"] / r["labelled"], 3)
    return r


def load_population(spark, olist_dir):
    """order_id, order_status, population ('labelled'|'in_flight'), is_delayed (NULL pour in_flight).

    Label : is_delayed = 1 si date calendaire de livraison réelle > date calendaire estimée."""
    o = _csv(spark, olist_dir, ORDERS_FILE).select(
        "order_id", "order_status", "order_delivered_customer_date", "order_estimated_delivery_date")
    d_deliv, d_est = _dates(o)
    cols = ["order_id", "order_status", "population", LABEL_COLUMN]
    lab = (o.filter((F.col("order_status") == "delivered") & d_deliv.isNotNull() & d_est.isNotNull())
             .withColumn(LABEL_COLUMN, (d_deliv > d_est).cast("int"))
             .withColumn("population", F.lit("labelled")).select(*cols))
    inf = (o.filter(F.col("order_status").isin(*IN_FLIGHT_STATUSES))
             .withColumn(LABEL_COLUMN, F.lit(None).cast("int"))
             .withColumn("population", F.lit("in_flight")).select(*cols))
    return lab.unionByName(inf)


def load_events(spark, raw_dir):
    """Événements historiques du Parquet streaming, dédoublonnés sur order_id (déduplication finale)."""
    ev = spark.read.parquet(raw_dir)
    missing = [c for c in EVENT_COLUMNS + ["kafka_ts", "kafka_offset"] if c not in ev.columns]
    if missing:
        raise ValueError("Colonnes absentes du Parquet streaming : %s" % missing)
    ev = ev.filter(F.col("source") == "historical")        # jamais de synthétique pour l'apprentissage/évaluation
    w = Window.partitionBy("order_id").orderBy(F.col("kafka_ts").asc(), F.col("kafka_offset").asc())
    return ev.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).select(*EVENT_COLUMNS)


def add_event_features(ev):
    """Features de date recalculées depuis la chaîne ISO (indépendant du fuseau de session)."""
    ts = F.col("purchase_timestamp")
    d = F.to_date(F.substring(ts, 1, 10))
    return (ev
            .withColumn("purchase_hour", F.substring(ts, 12, 2).cast("int"))
            .withColumn("purchase_dow", F.dayofweek(d))
            .withColumn("purchase_month", F.month(d))
            .withColumn("is_approved_missing", F.col("approved_at").isNull().cast("int"))
            .withColumn("has_missing_dimensions",
                        F.coalesce(F.col("has_missing_dimensions"), F.lit(False)).cast("int"))
            .withColumn("same_state_as_main_seller",
                        F.coalesce(F.col("same_state_as_main_seller"), F.lit(False)).cast("int"))
            .drop("approved_at"))


# --------------------------------------------------------------------------- géolocalisation
def build_geo_reference(spark, olist_dir):
    """Centroïdes (médiane) par préfixe 5 chiffres, par préfixe 3 chiffres et par état."""
    g = (_csv(spark, olist_dir, GEO_FILE)
         .select(F.col("geolocation_zip_code_prefix").cast("int").alias("zip"),
                 F.col("geolocation_lat").cast("double").alias("lat"),
                 F.col("geolocation_lng").cast("double").alias("lng"),
                 F.col("geolocation_state").alias("state"))
         .filter(F.col("lat").between(*BR_LAT) & F.col("lng").between(*BR_LNG)))
    med = lambda c: F.percentile_approx(c, 0.5).alias(c)
    prefix = g.groupBy("zip").agg(med("lat"), med("lng"))
    z3 = F.substring(F.lpad(F.col("zip").cast("string"), 5, "0"), 1, 3)
    p3 = prefix.withColumn("z3", z3).groupBy("z3").agg(med("lat"), med("lng"))
    state = g.groupBy("state").agg(med("lat"), med("lng"))
    return prefix, p3, state


def haversine_km(lat1, lng1, lat2, lng2):
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi, dl = F.radians(lat2 - lat1), F.radians(lng2 - lng1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(F.least(a, F.lit(1.0))))


def _attach_coords(df, tag, zip_col, state_col, prefix_ref, p3_ref, state_ref):
    """Repli en cascade : préfixe exact (0) -> préfixe 3 chiffres (1) -> centroïde d'état (2) -> aucun (3)."""
    df = df.withColumn(tag + "_z3", F.substring(F.lpad(F.col(zip_col).cast("string"), 5, "0"), 1, 3))
    df = df.join(F.broadcast(prefix_ref.toDF(tag + "_zk", tag + "_lat_p", tag + "_lng_p")),
                 F.col(zip_col) == F.col(tag + "_zk"), "left")
    df = df.join(F.broadcast(p3_ref.toDF(tag + "_z3k", tag + "_lat_3", tag + "_lng_3")),
                 F.col(tag + "_z3") == F.col(tag + "_z3k"), "left")
    df = df.join(F.broadcast(state_ref.toDF(tag + "_sk", tag + "_lat_s", tag + "_lng_s")),
                 F.col(state_col) == F.col(tag + "_sk"), "left")
    c = lambda s: F.col(tag + s)
    df = (df.withColumn(tag + "_lat", F.coalesce(c("_lat_p"), c("_lat_3"), c("_lat_s")))
            .withColumn(tag + "_lng", F.coalesce(c("_lng_p"), c("_lng_3"), c("_lng_s")))
            .withColumn(tag + "_level", F.when(c("_lat_p").isNotNull(), 0).when(c("_lat_3").isNotNull(), 1)
                        .when(c("_lat_s").isNotNull(), 2).otherwise(3)))
    return df.drop(*[tag + s for s in ("_z3", "_zk", "_lat_p", "_lng_p", "_z3k", "_lat_3", "_lng_3",
                                       "_sk", "_lat_s", "_lng_s")])


def add_distance(df, prefix_ref, p3_ref, state_ref):
    """distance_km client -> vendeur principal, distance_is_imputed (1 si un repli a servi)."""
    df = _attach_coords(df, "c", "customer_zip_code_prefix", "customer_state", prefix_ref, p3_ref, state_ref)
    df = _attach_coords(df, "s", "main_seller_zip_code_prefix", "main_seller_state", prefix_ref, p3_ref, state_ref)
    return (df.withColumn("distance_km", haversine_km(F.col("c_lat"), F.col("c_lng"), F.col("s_lat"), F.col("s_lng")))
              .withColumn("distance_fallback_level", F.greatest(F.col("c_level"), F.col("s_level")))
              .withColumn("distance_is_imputed", (F.col("distance_fallback_level") > 0).cast("int"))
              .drop("c_lat", "c_lng", "c_level", "s_lat", "s_lng", "s_level"))


# --------------------------------------------------------------------------- split et assemblage
def chronological_split(lab, train_end=0.70, val_end=0.85):
    """Split chronologique sur purchase_timestamp (départage order_id), coupures par partie entière."""
    n = lab.count()
    c1, c2 = int(n * train_end), int(n * val_end)
    w = Window.orderBy(F.col("purchase_timestamp").asc(), F.col("order_id").asc())
    r = lab.withColumn("_rn", F.row_number().over(w))
    split = (F.when(F.col("_rn") <= c1, "train").when(F.col("_rn") <= c2, "validation").otherwise("test"))
    return r.withColumn("split", split).drop("_rn")


def build_datasets(spark, raw_dir, olist_dir, train_end=0.70, val_end=0.85):
    """Retourne (labelled_avec_split, scoring). Population/label viennent des CSV, features des événements."""
    pop = load_population(spark, olist_dir)
    feats = add_event_features(load_events(spark, raw_dir))
    joined = feats.join(pop, "order_id", "inner")
    joined = add_distance(joined, *build_geo_reference(spark, olist_dir)).persist()
    labelled = chronological_split(joined.filter(F.col("population") == "labelled"), train_end, val_end)
    scoring = joined.filter(F.col("population") == "in_flight").withColumn("split", F.lit("scoring"))
    return labelled, scoring


def write_datasets(labelled, scoring, out_dir):
    cols, base = dataset_columns(), out_dir.rstrip("/")
    for name in ("train", "validation", "test"):
        (labelled.filter(F.col("split") == name).select(*cols).repartition(1)
                 .write.mode("overwrite").parquet(base + "/" + name))
    scoring.select(*cols).repartition(1).write.mode("overwrite").parquet(base + "/scoring")


def run_preparation(spark, raw_dir, olist_dir, out_dir, train_end=0.70, val_end=0.85,
                    expected=None, strict=True, report_dir=None):
    """Construit, contrôle, écrit les 4 datasets (train/validation/test/scoring) et un rapport JSON."""
    audit = label_audit(spark, olist_dir)
    labelled, scoring = build_datasets(spark, raw_dir, olist_dir, train_end, val_end)
    labelled = labelled.persist()
    n_lab, n_scoring = labelled.count(), scoring.count()
    n_distinct = labelled.select("order_id").distinct().count()
    n_delayed = labelled.agg(F.sum(LABEL_COLUMN)).first()[0] or 0
    rows = (labelled.groupBy("split").agg(
        F.count(F.lit(1)).alias("n"), F.sum(LABEL_COLUMN).alias("delayed"),
        F.min("purchase_timestamp").alias("first_purchase"), F.max("purchase_timestamp").alias("last_purchase"))
        .collect())
    splits = {}
    for r in rows:
        splits[r["split"]] = {"n": r["n"], "delayed": int(r["delayed"]), "rate_pct": round(100.0 * r["delayed"] / r["n"], 2),
                              "first_purchase": r["first_purchase"], "last_purchase": r["last_purchase"]}
    levels = {"%s/level%s" % (r["population"], r["distance_fallback_level"]): r["count"]
              for r in labelled.unionByName(scoring).groupBy("population", "distance_fallback_level").count().collect()}
    report = {"label_audit": audit, "labelled": n_lab, "labelled_distinct_order_id": n_distinct,
              "delayed": int(n_delayed), "on_time": n_lab - int(n_delayed), "scoring": n_scoring,
              "splits": splits, "distance_fallback_levels": levels,
              "rules": {"train_end": train_end, "val_end": val_end}}
    problems = []
    if n_distinct != n_lab:
        problems.append("order_id dupliqués dans le jeu labellisé")
    for key, got in (("labelled", n_lab), ("delayed", int(n_delayed)), ("scoring", n_scoring)):
        want = (expected or {}).get(key)
        if want is not None and want != got:
            problems.append("%s : attendu %s, obtenu %s (rejeu Kafka incomplet ?)" % (key, want, got))
    report["problems"] = problems
    if problems and strict:
        raise RuntimeError("Contrôles d'effectifs échoués : " + " | ".join(problems))
    write_datasets(labelled, scoring, out_dir)
    report["schema"] = [{"name": f.name, "type": f.dataType.simpleString()}
                        for f in labelled.select(*dataset_columns()).schema.fields]
    if report_dir:
        os.makedirs(report_dir, exist_ok=True)
        with open(os.path.join(report_dir, "_report.json"), "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, ensure_ascii=False, default=str)
    return report


# --------------------------------------------------------------------------- (b) features
def fit_clip_bounds(train, lo=0.005, hi=0.995):
    """Bornes d'écrêtage (percentiles) apprises sur le TRAIN uniquement."""
    qs = train.approxQuantile(CLIP_FEATURES, [lo, hi], 0.001)
    return {c: (q[0], q[1]) for c, q in zip(CLIP_FEATURES, qs) if len(q) == 2}


def apply_feature_transforms(df, bounds):
    """Typage double, écrêtage des outliers, log1p des variables asymétriques, 'unknown' pour les catégories nulles."""
    out = df
    for c in NUMERIC_FEATURES + FLAG_FEATURES:
        out = out.withColumn(c, F.col(c).cast("double"))
    for c, (lo, hi) in bounds.items():
        col = F.col(c)
        out = out.withColumn(c, F.when(col < F.lit(lo), F.lit(lo)).when(col > F.lit(hi), F.lit(hi)).otherwise(col))
    for c in LOG_FEATURES:
        out = out.withColumn(c, F.log1p(F.col(c)))
    for c in CATEGORICAL_FEATURES:
        out = out.withColumn(c, F.coalesce(F.col(c).cast("string"), F.lit("unknown")))
    return out


def build_feature_stages():
    """Imputation (médiane du train) -> indexation/one-hot -> assemblage -> standardisation (pour la LR)."""
    num = NUMERIC_FEATURES + FLAG_FEATURES
    imp = [c + "_imp" for c in num]
    idx = [c + "_idx" for c in CATEGORICAL_FEATURES]
    ohe = [c + "_ohe" for c in CATEGORICAL_FEATURES]
    return [
        Imputer(strategy="median", inputCols=num, outputCols=imp),
        StringIndexer(inputCols=CATEGORICAL_FEATURES, outputCols=idx, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep", dropLast=False),
        VectorAssembler(inputCols=imp + ohe, outputCol="features_unscaled", handleInvalid="keep"),
        StandardScaler(inputCol="features_unscaled", outputCol="features_scaled", withMean=False, withStd=True),
    ]


def to_model_frame(feature_model, df, with_label=True):
    """Applique le pipeline de features ; ne garde que order_id, label, features (aucune fuite possible)."""
    f = feature_model.transform(df)
    cols = [F.col("order_id"), F.col("purchase_timestamp")]
    if with_label:
        cols.append(F.col(LABEL_COLUMN).cast("double").alias("label"))
    cols += [F.col("features_unscaled"), F.col("features_scaled")]
    return f.select(*cols)


def add_class_weight(df, pos_weight):
    return df.withColumn("w", F.when(F.col("label") == 1.0, F.lit(float(pos_weight))).otherwise(F.lit(1.0)))


def feature_names(df, col="features_unscaled"):
    """Noms des dimensions du vecteur (métadonnées Spark ML) ; repli sur f<i>."""
    md = df.schema[col].metadata.get("ml_attr", {})
    size, names = md.get("num_attrs", 0), {}
    for group in md.get("attrs", {}).values():
        for a in group:
            names[a["idx"]] = a["name"]
    return [names.get(i, "f%d" % i) for i in range(size)]
