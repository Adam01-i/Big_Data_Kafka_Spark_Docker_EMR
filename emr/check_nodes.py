#!/usr/bin/env python3
"""Lot C - vérifie les dépendances sur les nœuds qui exécutent les tâches Spark (sujet D.3).

Lance des tâches réparties et relève, pour chaque hôte d'exécuteur : version de Python, de numpy, de pyspark, présence
de xgboost (nécessaire uniquement si le modèle retenu est XGBoost ; ce n'est pas le cas pour la régression logistique).

  spark-submit --deploy-mode cluster s3://<bucket>/application/check_nodes.py --out s3://<bucket>/results/metrics/run_id=<id>/nodes_check.json
"""
from __future__ import annotations

import argparse
import json
import platform
import socket
import sys


def probe(_rows):
    info = {"host": socket.gethostname(), "python": platform.python_version()}
    for mod in ("numpy", "pyspark", "xgboost", "pandas"):
        try:
            m = __import__(mod)
            info[mod] = getattr(m, "__version__", "présent")
        except Exception:                                                  # noqa: BLE001
            info[mod] = None
    yield json.dumps(info, sort_keys=True)


def write_text(spark, uri, text):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    out = fs.create(path, True)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("lotC-check-nodes").getOrCreate()
    sc = spark.sparkContext
    nodes = sorted(set(sc.parallelize(range(64), 16).mapPartitions(probe).collect()))
    report = {"spark": spark.version, "master": sc.master, "application_id": sc.applicationId,
              "executors": sc._jsc.sc().getExecutorMemoryStatus().size() - 1,
              "driver": {"host": socket.gethostname(), "python": platform.python_version()},
              "nodes": [json.loads(n) for n in nodes]}
    print("[NODES] " + json.dumps(report, ensure_ascii=False), flush=True)
    write_text(spark, a.out, json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
