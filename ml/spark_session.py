"""Création d'une SparkSession qui utilise RÉELLEMENT le cluster standalone (jamais local[*])."""
import os
import socket

from pyspark.sql import SparkSession


def get_spark(app_name="notebook", cores_max=None, executor_memory=None, extra_conf=None):
    master = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    if not master.startswith("spark://"):
        raise RuntimeError(f"Master invalide ({master}) : une session locale n'est pas acceptée ici.")
    builder = (SparkSession.builder.appName(app_name).master(master)
               # Le driver tourne dans le conteneur Jupyter : les executors doivent pouvoir le joindre.
               .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", socket.gethostname()))
               .config("spark.driver.bindAddress", "0.0.0.0")
               .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
               .config("spark.cores.max", str(cores_max or int(os.getenv("SPARK_CORES_MAX", "4")))))
    if executor_memory:
        builder = builder.config("spark.executor.memory", executor_memory)
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    assert spark.sparkContext.master.startswith("spark://"), "La session n'est pas connectée au cluster"
    return spark
