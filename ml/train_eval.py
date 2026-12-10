#!/usr/bin/env python3
"""Lot B : entraînement LR / RF / XGBoost, sélection sur la VALIDATION, test unique, scoring des commandes en cours.

    docker compose exec jupyter python /app/ml/train_eval.py --quick      # essai rapide
    docker compose exec jupyter python /app/ml/train_eval.py              # grilles complètes
Sorties : <results-dir>/lotB/run_id=<id>/{feature_model,model,metrics.json,model_comparison.csv,
          validation_candidates.csv,predictions_scoring,predictions_test}
"""
from __future__ import annotations

import argparse
import csv
import os
import platform
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.ml import Pipeline                                    # noqa: E402
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier   # noqa: E402
from pyspark.sql import functions as F                              # noqa: E402

from ml import preprocessing as P                                   # noqa: E402
from ml.common import get_session, new_run_id, write_json           # noqa: E402
from ml.evaluation import (add_probability, evaluate_predictions, interpretation_lines)   # noqa: E402

FAMILY_NAMES = {"lr": "Logistic Regression", "rf": "Random Forest", "xgb": "XGBoost (xgboost.spark)"}


def candidate_grid(quick):
    lr = [{"regParam": r, "elasticNetParam": e} for r, e in
          [(0.001, 0.0), (0.01, 0.0), (0.1, 0.0), (0.001, 0.5), (0.01, 0.5), (0.1, 0.5)]]
    rf = [{"numTrees": t, "maxDepth": d} for t, d in [(50, 6), (100, 6), (50, 8), (100, 8), (100, 10)]]
    xgb = [{"max_depth": d, "learning_rate": lrt, "n_estimators": n} for d, lrt, n in
           [(3, 0.1, 300), (4, 0.1, 200), (6, 0.1, 200), (4, 0.05, 400), (6, 0.05, 300), (8, 0.05, 200)]]
    if quick:
        lr, rf, xgb = lr[:2], rf[:2], xgb[:2]
    return {"lr": lr, "rf": rf, "xgb": xgb}


def make_estimator(family, p, pos_weight, xgb_workers, seed):
    if family == "lr":
        return LogisticRegression(featuresCol="features_scaled", labelCol="label", weightCol="w", maxIter=100,
                                  standardization=False, **p)
    if family == "rf":
        return RandomForestClassifier(featuresCol="features_unscaled", labelCol="label", weightCol="w",
                                      seed=seed, **p)
    from xgboost.spark import SparkXGBClassifier
    return SparkXGBClassifier(features_col="features_unscaled", label_col="label", num_workers=xgb_workers,
                              scale_pos_weight=float(pos_weight), subsample=0.8, colsample_bytree=0.8,
                              tree_method="hist", eval_metric="aucpr", random_state=seed, **p)


def score_frame(model, frame):
    return add_probability(model.transform(frame).select("order_id", "label", "probability"))


def importances(family, model, names, top=15):
    try:
        if family == "rf":
            vals = list(model.featureImportances.toArray())
        elif family == "lr":
            vals = [abs(x) for x in model.coefficients.toArray()]
        else:
            sc = model.get_booster().get_score(importance_type="gain")
            vals = [0.0] * len(names)
            for k, v in sc.items():
                vals[int(k[1:])] = float(v)
        tot = sum(vals) or 1.0
        pairs = sorted(zip(names, vals), key=lambda x: -x[1])[:top]
        return [{"feature": n, "importance": float(v) / tot} for n, v in pairs]
    except Exception as e:                                           # noqa: BLE001
        return [{"error": repr(e)}]


def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def run_experiment(spark, processed_dir, results_dir, run_id=None, families=("lr", "rf", "xgb"),
                   quick=False, xgb_workers=2, beta=1.0, seed=42):
    run_id = run_id or new_run_id()
    run_dir = os.path.join(results_dir, "lotB", "run_id=" + run_id)
    os.makedirs(run_dir, exist_ok=True)
    rd = lambda n: spark.read.parquet(processed_dir.rstrip("/") + "/" + n)
    train, val, test, scoring = rd("train"), rd("validation"), rd("test"), rd("scoring")

    # 1) transformations apprises sur le TRAIN seul, puis pipeline de features (liste blanche)
    bounds = P.fit_clip_bounds(train)
    prep = lambda df: P.apply_feature_transforms(df, bounds)
    feature_model = Pipeline(stages=P.build_feature_stages()).fit(prep(train))
    train_f = P.to_model_frame(feature_model, prep(train)).cache()
    val_f = P.to_model_frame(feature_model, prep(val)).cache()
    test_f = P.to_model_frame(feature_model, prep(test)).cache()
    n_train = train_f.count()
    n_pos = int(train_f.filter(F.col("label") == 1.0).count())
    pos_weight = (n_train - n_pos) / float(n_pos)
    train_f = P.add_class_weight(train_f, pos_weight).cache()
    names = P.feature_names(train_f)

    # 2) grilles : sélection sur la validation uniquement
    candidates, best = [], {}
    for fam in families:
        for p in candidate_grid(quick)[fam]:
            t0 = time.time()
            model = make_estimator(fam, p, pos_weight, xgb_workers, seed).fit(train_f)
            fit_s = time.time() - t0
            pred = score_frame(model, val_f).cache()
            m = evaluate_predictions(pred, None, beta)
            pred.unpersist()
            rec = {"family": fam, "params": str(p), "fit_seconds": round(fit_s, 1), "roc_auc": m["roc_auc"],
                   "pr_auc": m["pr_auc"], "threshold": m["threshold"], "precision": m["precision"],
                   "recall": m["recall"], "f1": m["f1"], "f2": m["f2"], **m["confusion"]}
            candidates.append(rec)
            print("[VAL] %-4s %-55s PR-AUC=%.4f ROC-AUC=%.4f rappel=%.3f préc=%.3f (%.0fs)"
                  % (fam, p, m["pr_auc"], m["roc_auc"], m["recall"], m["precision"], fit_s), flush=True)
            if fam not in best or m["pr_auc"] > best[fam]["metrics"]["pr_auc"]:
                best[fam] = {"model": model, "params": p, "metrics": m, "record": rec}

    # 3) modèle final : meilleure PR-AUC de validation ; seuil fixé sur la validation
    final_fam = max(best, key=lambda f: (best[f]["metrics"]["pr_auc"], best[f]["metrics"]["recall"]))
    fin = best[final_fam]
    thr = fin["metrics"]["threshold"]

    # 4) TEST : évalué une seule fois, après sélection du modèle, des hyperparamètres et du seuil
    pred_test = score_frame(fin["model"], test_f).cache()
    test_m = evaluate_predictions(pred_test, thr, beta)

    # 5) scoring des commandes en cours (aucun label)
    scoring_f = P.to_model_frame(feature_model, prep(scoring), with_label=False)
    sp = add_probability(fin["model"].transform(scoring_f).select("order_id", "probability"))
    scored = (sp.select("order_id", (F.col("p1") >= F.lit(thr)).cast("int").alias("prediction"),
                        F.col("p1").alias("probability_delay"))
                .withColumn("run_id", F.lit(run_id)).withColumn("model", F.lit(FAMILY_NAMES[final_fam]))
                .withColumn("threshold", F.lit(thr)))

    # 6) sauvegardes
    feature_model.write().overwrite().save(os.path.join(run_dir, "feature_model"))
    fin["model"].write().overwrite().save(os.path.join(run_dir, "model"))
    scored.repartition(1).write.mode("overwrite").parquet(os.path.join(run_dir, "predictions_scoring"))
    (scored.repartition(1).write.mode("overwrite").option("header", True)
           .csv(os.path.join(run_dir, "predictions_scoring_csv")))
    (pred_test.select("order_id", "label", F.col("p1").alias("probability_delay"),
                      (F.col("p1") >= F.lit(thr)).cast("int").alias("prediction"))
              .repartition(1).write.mode("overwrite").parquet(os.path.join(run_dir, "predictions_test")))
    comparison = [dict(best[f]["record"], model=FAMILY_NAMES[f]) for f in best]
    write_csv(os.path.join(run_dir, "validation_candidates.csv"), candidates)
    write_csv(os.path.join(run_dir, "model_comparison.csv"), comparison)

    try:
        import xgboost
        xgb_v = xgboost.__version__
    except Exception:                                                # noqa: BLE001
        xgb_v = None
    val_m = fin["metrics"]
    metrics = {
        "run_id": run_id,
        "selection": {"criterion": "PR-AUC sur la validation", "final_family": FAMILY_NAMES[final_fam],
                      "final_params": fin["params"], "threshold": thr, "threshold_rule": "max F%g sur la validation" % beta},
        "datasets": {"train": {"n": n_train, "positives": n_pos},
                     "validation": {"n": val_m["n"], "positives": val_m["positives"]},
                     "test": {"n": test_m["n"], "positives": test_m["positives"]},
                     "scoring": {"n": scored.count()}},
        "class_weight_positive": pos_weight, "clip_bounds": bounds,
        "validation_best_by_family": {FAMILY_NAMES[f]: {k: v for k, v in best[f]["metrics"].items() if k != "pr_curve"}
                                      for f in best},
        "validation_final": {k: v for k, v in val_m.items() if k != "pr_curve"},
        "test_final": test_m, "feature_importance": importances(final_fam, fin["model"], names),
        "interpretation": interpretation_lines(FAMILY_NAMES[final_fam], val_m, test_m, beta),
        "environment": {"spark": spark.version, "python": platform.python_version(), "xgboost": xgb_v, "seed": seed,
                        "quick": quick, "xgb_workers": xgb_workers},
    }
    write_json(os.path.join(run_dir, "metrics.json"), metrics)
    print("\n".join(metrics["interpretation"]))
    print("[OK] résultats dans", run_dir)
    return {"run_dir": run_dir, "metrics": metrics, "candidates": candidates, "comparison": comparison}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--processed-dir", default="/data/processed")
    ap.add_argument("--results-dir", default="/results")
    ap.add_argument("--families", default="lr,rf,xgb")
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--xgb-workers", type=int, default=2)
    ap.add_argument("--beta", type=float, default=1.0)
    ap.add_argument("--cores-max", type=int, default=4)
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args(argv)
    spark = get_session("lotB-train-eval", cores_max=a.cores_max)
    run_experiment(spark, a.processed_dir, a.results_dir, a.run_id, tuple(a.families.split(",")),
                   a.quick, a.xgb_workers, a.beta)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
