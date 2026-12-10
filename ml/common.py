"""Utilitaires communs du Lot B : session Spark, identifiant de run, JSON.

Compatible Python 3.9 / 3.11. Aucun chemin local en dur.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone


def get_session(app_name, cores_max=4, extra_conf=None):
    """Cluster standalone si SPARK_MASTER_URL=spark://... (Jupyter/Docker), sinon session par défaut (EMR).

    Le fuseau de session est fixé à UTC (les dates des événements sont en UTC)."""
    conf = {"spark.sql.session.timeZone": "UTC"}
    conf.update(extra_conf or {})
    master = os.getenv("SPARK_MASTER_URL", "")
    if master.startswith("spark://"):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if root not in sys.path:
            sys.path.insert(0, root)
        from ml.spark_session import get_spark          # Lot A (non modifié)
        return get_spark(app_name, cores_max=cores_max, extra_conf=conf)
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName(app_name)
    for k, v in conf.items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def new_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def write_json(path, obj):
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, ensure_ascii=False, default=str)
