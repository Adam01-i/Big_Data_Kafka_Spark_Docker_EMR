#!/usr/bin/env python3
"""Test de fumée SparkXGBClassifier : fit, transform, sauvegarde, rechargement (modèle seul puis PipelineModel).

Lancement (conteneur Jupyter, job streaming arrêté) :
    docker compose exec jupyter python /app/ml/smoke_test_xgb.py
Code de sortie 0 uniquement si fit + transform + save/load du modèle réussissent.
"""
from __future__ import annotations

import argparse
import os
import platform
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.ml import Pipeline, PipelineModel                      # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator     # noqa: E402
from pyspark.ml.linalg import Vectors                               # noqa: E402

from ml.common import get_session                                   # noqa: E402


def make_rows(n, seed=0):
    """Vecteurs CREUX avec beaucoup de zéros réels : vérifie la sémantique zéro != manquant."""
    rng, rows = random.Random(seed), []
    for i in range(n):
        x0 = rng.random() if rng.random() < 0.6 else 0.0
        x1 = rng.gauss(0, 1)
        x2 = 0.0 if rng.random() < 0.7 else rng.random()
        x3 = rng.random()
        y = 1.0 if (x0 + 0.5 * x1 + (0.3 if x2 > 0 else 0.0) + rng.gauss(0, 0.1)) > 0.6 else 0.0
        dense = [x0, x1, x2, x3]
        idx = [j for j, v in enumerate(dense) if v != 0.0]
        rows.append((i, y, Vectors.sparse(4, idx, [dense[j] for j in idx])))
    return rows


def probs(df):
    return [r[0].toArray()[1] for r in df.orderBy("id").select("probability").collect()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tmp-dir", default="/results/_smoke")
    ap.add_argument("--num-workers", type=int, default=2)
    a = ap.parse_args()

    import xgboost
    from xgboost.spark import SparkXGBClassifier, SparkXGBClassifierModel

    spark = get_session("smoke_test_xgb", cores_max=4)
    sc = spark.sparkContext
    print("Spark %s | master %s | slots %s | xgboost %s | python %s"
          % (spark.version, sc.master, sc.defaultParallelism, xgboost.__version__, platform.python_version()))
    if a.num_workers > sc.defaultParallelism:
        print("[ERREUR] num_workers > slots disponibles (arrêter le job streaming ?)")
        return 2

    df = spark.createDataFrame(make_rows(4000), ["id", "label", "features"])
    train, test = df.filter("id % 5 != 0").cache(), df.filter("id % 5 = 0").cache()
    print("train=%d test=%d" % (train.count(), test.count()))
    results = {}

    clf = SparkXGBClassifier(features_col="features", label_col="label", num_workers=a.num_workers,
                             n_estimators=40, max_depth=3, learning_rate=0.2, tree_method="hist", random_state=0)
    t0 = time.time()
    try:
        model = clf.fit(train)
        results["1_fit"] = "PASS (%.1fs)" % (time.time() - t0)
        pred = model.transform(test).cache()
        need = {"prediction", "probability", "rawPrediction"}
        auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability",
                                            metricName="areaUnderROC").evaluate(pred)
        ok = need.issubset(set(pred.columns)) and auc >= 0.90
        results["2_transform"] = "%s (AUC=%.3f, colonnes=%s)" % ("PASS" if ok else "FAIL", auc, sorted(need & set(pred.columns)))
    except Exception as e:                                           # noqa: BLE001
        results["1_fit"] = "FAIL : %r" % e
        return report(results)

    path = os.path.join(a.tmp_dir, "xgb_model")
    try:
        model.write().overwrite().save(path)
        loaded = SparkXGBClassifierModel.load(path)
        diff = max(abs(x - y) for x, y in zip(probs(model.transform(test)), probs(loaded.transform(test))))
        results["3_save_load_model"] = "%s (écart max proba=%.2e)" % ("PASS" if diff < 1e-6 else "FAIL", diff)
    except Exception as e:                                           # noqa: BLE001
        results["3_save_load_model"] = "FAIL : %r" % e

    ppath = os.path.join(a.tmp_dir, "xgb_pipeline")                 # informatif : non bloquant
    try:
        pm = Pipeline(stages=[clf]).fit(train)
        pm.write().overwrite().save(ppath)
        pm2 = PipelineModel.load(ppath)
        diff = max(abs(x - y) for x, y in zip(probs(pm.transform(test)), probs(pm2.transform(test))))
        results["4_save_load_pipeline(info)"] = "%s (écart max proba=%.2e)" % ("PASS" if diff < 1e-6 else "FAIL", diff)
    except Exception as e:                                           # noqa: BLE001
        results["4_save_load_pipeline(info)"] = "FAIL : %r" % e
    return report(results)


def report(results):
    print("\n=== RÉSULTATS DU TEST DE FUMÉE ===")
    for k in sorted(results):
        print("%-28s %s" % (k, results[k]))
    ok = all(results.get(k, "FAIL").startswith("PASS") for k in ("1_fit", "2_transform", "3_save_load_model"))
    print("VERDICT :", "OK" if ok else "ÉCHEC")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
