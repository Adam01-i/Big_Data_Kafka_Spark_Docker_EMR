#!/usr/bin/env python3
"""Lot C - application PySpark autonome pour Amazon EMR (partie D du sujet).

Elle réentraîne le modèle retenu au Lot B (régression logistique par défaut) avec les hyperparamètres retenus,
à partir des datasets préparés dans S3, puis :
  - applique EXACTEMENT la préparation du Lot B (ml.preprocessing : écrêtage appris sur le train, imputation,
    one-hot, assemblage, standardisation) ;
  - fixe le seuil sur la VALIDATION, puis évalue le TEST une seule fois ;
  - prédit le risque de retard des commandes à scorer (sans label) ;
  - sauvegarde modèle, métriques et prédictions dans S3 sous un identifiant d'exécution (run_id).

Soumission (voir emr/03_submit_steps.sh) :
  spark-submit --deploy-mode cluster --py-files s3://<bucket>/application/ml.zip \
      s3://<bucket>/application/emr_app.py --processed-dir s3://<bucket>/processed \
      --results-dir s3://<bucket>/results --run-id <run_id> --family lr --params regParam=0.01,elasticNetParam=0.5

Essai à blanc sur le cluster Docker (mêmes données, mêmes versions de Spark) :
  docker compose exec jupyter python /app/emr/emr_app.py --processed-dir /data/processed \
      --results-dir /results/lotC_dryrun --run-id dryrun

Aucun identifiant AWS dans ce fichier : l'accès à S3 passe par le rôle IAM du profil d'instance EC2 du cluster.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import sys
import time
from datetime import datetime, timezone

# Exécution locale / Docker : la racine du dépôt (qui contient ml/) est ajoutée au chemin.
# Sur EMR, le paquet ml est fourni par --py-files ml.zip.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.ml import Pipeline                                       # noqa: E402
from pyspark.sql import functions as F                                 # noqa: E402

from ml import preprocessing as P                                      # noqa: E402
from ml.common import get_session, new_run_id                          # noqa: E402
from ml.evaluation import add_probability, evaluate_predictions, interpretation_lines   # noqa: E402
from ml.train_eval import FAMILY_NAMES, importances, make_estimator, score_frame        # noqa: E402

# Effectifs attendus (rapport du Lot B, tableau B7 et audit du label). Un écart signale des données différentes.
EXPECTED_COUNTS = {"train": 67529, "validation": 14470, "test": 14471, "scoring": 1721}

# Résultats de référence du Lot B (exécution locale 20261207T032000Z) : sert à vérifier la reproductibilité sur EMR.
LOTB_REFERENCE = {
    "run_id": "20261207T032000Z",
    "model": "Logistic Regression",
    "params": {"regParam": 0.01, "elasticNetParam": 0.5},
    "threshold": 0.64,
    "validation": {"pr_auc": 0.1300, "roc_auc": 0.7689, "precision": 0.1505, "recall": 0.4151},
    "test": {"pr_auc": 0.0631, "roc_auc": 0.5606, "precision": 0.0556, "recall": 0.2774},
}
AUC_TOLERANCE = 0.005      # écart absolu toléré (l'approximation des quantiles dépend du partitionnement)
THRESHOLD_TOLERANCE = 0.02


def log(msg):
    print("[LOTC] " + msg, flush=True)


def parse_kv(text):
    """'regParam=0.01,elasticNetParam=0.5' -> {'regParam': 0.01, 'elasticNetParam': 0.5} (int/float détectés)."""
    out = {}
    for item in filter(None, (text or "").split(",")):
        key, value = item.split("=", 1)
        for cast in (int, float):
            try:
                value = cast(value)
                break
            except ValueError:
                continue
        out[key.strip()] = value
    return out


def join_uri(base, *parts):
    return "/".join([base.rstrip("/")] + [p.strip("/") for p in parts])


def write_text(spark, uri, text):
    """Écrit UN fichier texte (S3, HDFS ou local) via l'API Hadoop FileSystem du driver (pas de dépendance boto3)."""
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    out = fs.create(path, True)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def write_json(spark, uri, obj):
    write_text(spark, uri, json.dumps(obj, indent=2, ensure_ascii=False, default=str) + "\n")


def reload_check(spark, family, model_uri, frame, model):
    """Recharge le modèle depuis le stockage et compare ses probabilités à celles du modèle en mémoire."""
    if family == "lr":
        from pyspark.ml.classification import LogisticRegressionModel as Cls
    elif family == "rf":
        from pyspark.ml.classification import RandomForestClassificationModel as Cls
    else:
        return {"checked": False, "reason": "rechargement non vérifié pour cette famille"}
    reloaded = Cls.load(model_uri)
    a = add_probability(model.transform(frame).select("order_id", "probability")).select("order_id", F.col("p1").alias("a"))
    b = add_probability(reloaded.transform(frame).select("order_id", "probability")).select("order_id", F.col("p1").alias("b"))
    diff = a.join(b, "order_id").agg(F.max(F.abs(F.col("a") - F.col("b")))).first()[0]
    return {"checked": True, "max_abs_probability_diff": float(diff or 0.0)}


def data_checks(spark, frames, expected, strict):
    """Effectifs, chronologie, absence de chevauchement d'order_id entre jeux, scoring sans label."""
    counts = {k: v.count() for k, v in frames.items()}
    rng = {k: frames[k].agg(F.min("purchase_timestamp").alias("mn"), F.max("purchase_timestamp").alias("mx")).first()
           for k in ("train", "validation", "test")}
    chronological = bool(str(rng["train"]["mx"]) <= str(rng["validation"]["mn"])
                         and str(rng["validation"]["mx"]) <= str(rng["test"]["mn"]))
    stacked = None
    for name, df in frames.items():
        part = df.select("order_id", F.lit(name).alias("s"))
        stacked = part if stacked is None else stacked.unionByName(part)
    shared_ids = (stacked.groupBy("order_id").agg(F.countDistinct("s").alias("k")).filter(F.col("k") > 1).count())
    scoring_with_label = frames["scoring"].filter(F.col(P.LABEL_COLUMN).isNotNull()).count()
    problems = []
    for k, want in expected.items():
        if counts[k] != want:
            problems.append("effectif %s : attendu %s, obtenu %s" % (k, want, counts[k]))
    if not chronological:
        problems.append("les jeux ne sont pas chronologiques (train <= validation <= test)")
    if shared_ids:
        problems.append("%d order_id présents dans plusieurs jeux" % shared_ids)
    if scoring_with_label:
        problems.append("%d commandes à scorer possèdent un label" % scoring_with_label)
    report = {"counts": counts, "expected_counts": expected,
              "periods": {k: {"first": str(v["mn"]), "last": str(v["mx"])} for k, v in rng.items()},
              "chronological": chronological, "order_id_in_several_datasets": shared_ids,
              "scoring_rows_with_label": scoring_with_label, "problems": problems}
    if problems and strict:
        raise RuntimeError("Contrôles de données échoués : " + " | ".join(problems))
    return report


def compare_to_lotb(family, params, thr, val_m, test_m):
    if family != "lr":
        return {"applicable": False, "reason": "référence du Lot B disponible pour la régression logistique seulement"}
    ref = LOTB_REFERENCE
    deltas = {"threshold": round(thr - ref["threshold"], 4)}
    for split, got in (("validation", val_m), ("test", test_m)):
        deltas[split] = {k: round(got[k] - ref[split][k], 4) for k in ref[split]}
    same_params = {k: float(v) for k, v in params.items()} == {k: float(v) for k, v in ref["params"].items()}
    ok = (same_params and abs(deltas["threshold"]) <= THRESHOLD_TOLERANCE
          and all(abs(deltas[s][m]) <= AUC_TOLERANCE for s in ("validation", "test") for m in ("pr_auc", "roc_auc")))
    return {"applicable": True, "reference": ref, "deltas_emr_minus_lotB": deltas, "same_hyperparameters": same_params,
            "auc_tolerance": AUC_TOLERANCE, "threshold_tolerance": THRESHOLD_TOLERANCE, "reproduced": bool(ok)}


def run(args):
    t_start, started = time.time(), datetime.now(timezone.utc).isoformat()
    run_id = args.run_id or new_run_id()
    params = parse_kv(args.params)
    spark = get_session("lotC-emr-%s-%s" % (args.family, run_id), cores_max=args.cores_max,
                        extra_conf={"spark.sql.shuffle.partitions": str(args.shuffle_partitions)})
    sc = spark.sparkContext
    spark.sparkContext.setLogLevel("WARN")
    log("run_id=%s famille=%s params=%s master=%s appId=%s" % (run_id, args.family, params, sc.master, sc.applicationId))

    uri = {"model": join_uri(args.results_dir, "model", "run_id=" + run_id),
           "metrics": join_uri(args.results_dir, "metrics", "run_id=" + run_id),
           "predictions": join_uri(args.results_dir, "predictions", "run_id=" + run_id)}
    timing = {}

    # 1) lecture des datasets préparés (quatre jeux distincts : le scoring n'est jamais mélangé au test)
    t0 = time.time()
    frames = {n: spark.read.parquet(join_uri(args.processed_dir, n)) for n in ("train", "validation", "test", "scoring")}
    checks = data_checks(spark, frames, EXPECTED_COUNTS, strict=not args.no_strict)
    log("effectifs %s | chronologique=%s | chevauchement=%s | problèmes=%s"
        % (checks["counts"], checks["chronological"], checks["order_id_in_several_datasets"], checks["problems"] or "aucun"))
    train, val, test, scoring = frames["train"], frames["validation"], frames["test"], frames["scoring"]
    timing["read_and_checks_s"] = round(time.time() - t0, 1)

    # 2) préparation identique au Lot B : transformations apprises sur le TRAIN uniquement
    t0 = time.time()
    bounds = P.fit_clip_bounds(train)
    prep = lambda df: P.apply_feature_transforms(df, bounds)
    feature_model = Pipeline(stages=P.build_feature_stages()).fit(prep(train))
    train_f = P.to_model_frame(feature_model, prep(train)).repartition(args.train_partitions).cache()
    val_f = P.to_model_frame(feature_model, prep(val)).cache()
    test_f = P.to_model_frame(feature_model, prep(test)).cache()
    n_train = train_f.count()
    n_pos = int(train_f.filter(F.col("label") == 1.0).count())
    pos_weight = (n_train - n_pos) / float(n_pos)
    train_f = P.add_class_weight(train_f, pos_weight).cache()
    names = P.feature_names(train_f)
    timing["features_s"] = round(time.time() - t0, 1)
    log("train=%d positifs=%d poids_classe_retard=%.4f dimensions=%d" % (n_train, n_pos, pos_weight, len(names)))

    # 3) réentraînement du modèle retenu (distribué sur les exécuteurs Spark)
    t0 = time.time()
    model = make_estimator(args.family, params, pos_weight, args.xgb_workers, args.seed).fit(train_f)
    timing["fit_s"] = round(time.time() - t0, 1)
    log("entraînement terminé en %.1f s" % timing["fit_s"])

    # 4) seuil fixé sur la VALIDATION, puis TEST évalué une seule fois
    t0 = time.time()
    pred_val = score_frame(model, val_f).cache()
    val_m = evaluate_predictions(pred_val, None, args.beta)
    thr = val_m["threshold"]
    pred_test = score_frame(model, test_f).cache()
    test_m = evaluate_predictions(pred_test, thr, args.beta)
    timing["evaluation_s"] = round(time.time() - t0, 1)
    log("VALIDATION seuil=%.2f PR-AUC=%.4f ROC-AUC=%.4f précision=%.4f rappel=%.4f F1=%.4f"
        % (thr, val_m["pr_auc"], val_m["roc_auc"], val_m["precision"], val_m["recall"], val_m["f1"]))
    log("TEST       seuil=%.2f PR-AUC=%.4f ROC-AUC=%.4f précision=%.4f rappel=%.4f F1=%.4f"
        % (thr, test_m["pr_auc"], test_m["roc_auc"], test_m["precision"], test_m["recall"], test_m["f1"]))
    log("matrice de confusion (test) : %s" % test_m["confusion"])

    # 5) prédictions des commandes à scorer (sans label)
    t0 = time.time()
    scoring_f = P.to_model_frame(feature_model, prep(scoring), with_label=False)
    sp = add_probability(model.transform(scoring_f).select("order_id", "probability"))
    scored = (sp.select("order_id", (F.col("p1") >= F.lit(thr)).cast("int").alias("prediction"),
                        F.col("p1").alias("probability_delay"))
                .withColumn("run_id", F.lit(run_id)).withColumn("model", F.lit(FAMILY_NAMES[args.family]))
                .withColumn("threshold", F.lit(float(thr))).cache())
    n_scored = scored.count()
    n_alert = scored.filter(F.col("prediction") == 1).count()
    test_pred = (pred_test.select("order_id", "label", F.col("p1").alias("probability_delay"),
                                  (F.col("p1") >= F.lit(thr)).cast("int").alias("prediction"))
                 .withColumn("run_id", F.lit(run_id)))

    # 6) sauvegardes dans S3 : modèle, métriques, prédictions
    feature_model.write().overwrite().save(join_uri(uri["model"], "feature_model"))
    model.write().overwrite().save(join_uri(uri["model"], "model"))
    scored.coalesce(1).write.mode("overwrite").parquet(join_uri(uri["predictions"], "scoring"))
    scored.coalesce(1).write.mode("overwrite").option("header", True).csv(join_uri(uri["predictions"], "scoring_csv"))
    test_pred.coalesce(1).write.mode("overwrite").parquet(join_uri(uri["predictions"], "test"))
    timing["scoring_and_save_s"] = round(time.time() - t0, 1)
    reload = reload_check(spark, args.family, join_uri(uri["model"], "model"), scoring_f, model)
    log("scoring : %d commandes, %d prédites en retard (%.1f %%) ; rechargement du modèle : %s"
        % (n_scored, n_alert, 100.0 * n_alert / max(n_scored, 1), reload))

    # 7) métriques, configuration retenue, manifeste d'exécution (preuves)
    executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1          # moins le driver
    hosts = sorted(set(sc.parallelize(range(64), 16).map(lambda _: socket.gethostname()).collect()))
    metrics = {
        "run_id": run_id,
        "selection": {"family": FAMILY_NAMES[args.family], "params": params, "threshold": thr,
                      "threshold_rule": "max F%g sur la validation" % args.beta,
                      "criterion": "PR-AUC sur la validation (choix fait au Lot B)"},
        "datasets": {"train": {"n": n_train, "positives": n_pos},
                     "validation": {"n": val_m["n"], "positives": val_m["positives"]},
                     "test": {"n": test_m["n"], "positives": test_m["positives"]},
                     "scoring": {"n": n_scored, "predicted_delayed": n_alert}},
        "class_weight_positive": pos_weight, "clip_bounds": bounds,
        "validation": {k: v for k, v in val_m.items() if k != "pr_curve"},
        "test": test_m,
        "feature_importance": importances(args.family, model, names),
        "interpretation": interpretation_lines(FAMILY_NAMES[args.family], val_m, test_m, args.beta),
        "reproducibility_vs_lotB": compare_to_lotb(args.family, params, thr, val_m, test_m),
    }
    config = {"run_id": run_id, "family": args.family, "params": params, "seed": args.seed, "beta": args.beta,
              "class_weight_positive": pos_weight, "train_partitions": args.train_partitions,
              "shuffle_partitions": args.shuffle_partitions, "processed_dir": args.processed_dir}
    manifest = {
        "run_id": run_id, "started_utc": started, "finished_utc": datetime.now(timezone.utc).isoformat(),
        "duration_total_s": round(time.time() - t_start, 1), "timing": timing,
        "environment": {"spark": spark.version, "python": platform.python_version(), "master": sc.master,
                        "application_id": sc.applicationId, "executors": executors, "task_hosts": hosts,
                        "default_parallelism": sc.defaultParallelism, "driver_host": socket.gethostname()},
        "data_checks": checks, "model_reload_check": reload,
        "outputs": {"model": uri["model"], "metrics": uri["metrics"], "predictions": uri["predictions"]},
    }
    write_json(spark, join_uri(uri["metrics"], "metrics.json"), metrics)
    write_json(spark, join_uri(uri["metrics"], "config_retained.json"), config)
    write_json(spark, join_uri(uri["metrics"], "run_manifest.json"), manifest)
    log("exécuteurs=%d hôtes=%s" % (executors, hosts))
    log("modèle      -> %s" % uri["model"])
    log("métriques   -> %s" % uri["metrics"])
    log("prédictions -> %s" % uri["predictions"])
    repro = metrics["reproducibility_vs_lotB"]
    if repro.get("applicable"):
        log("reproductibilité vs Lot B : %s | écarts %s" % (repro["reproduced"], repro["deltas_emr_minus_lotB"]))
    log("TERMINÉ OK en %.1f s" % manifest["duration_total_s"])
    spark.stop()
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--processed-dir", required=True, help="dossier des datasets préparés (train/validation/test/scoring)")
    ap.add_argument("--results-dir", required=True, help="racine des résultats (model/, metrics/, predictions/)")
    ap.add_argument("--run-id", default=None, help="identifiant d'exécution (défaut : horodatage UTC)")
    ap.add_argument("--family", default="lr", choices=["lr", "rf", "xgb"])
    ap.add_argument("--params", default="regParam=0.01,elasticNetParam=0.5", help="hyperparamètres retenus, k=v séparés par des virgules")
    ap.add_argument("--beta", type=float, default=1.0)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--xgb-workers", type=int, default=2)
    ap.add_argument("--train-partitions", type=int, default=4, help="répartition du train sur les exécuteurs")
    ap.add_argument("--shuffle-partitions", type=int, default=8)
    ap.add_argument("--cores-max", type=int, default=4, help="cluster Docker uniquement")
    ap.add_argument("--no-strict", action="store_true", help="n'arrête pas l'exécution si un contrôle de données échoue")
    return run(ap.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
