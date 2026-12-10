"""Métriques adaptées au déséquilibre (PR-AUC, rappel, F-beta, matrice de confusion). Réutilisable sur EMR."""
from __future__ import annotations

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

THRESHOLDS = [i / 100.0 for i in range(1, 100)]


def add_probability(df, prob_col="probability"):
    return df.withColumn("p1", vector_to_array(F.col(prob_col))[1])


def auc_metrics(df, label_col="label", prob_col="probability"):
    ev = lambda m: BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol=prob_col, metricName=m).evaluate(df)
    return ev("areaUnderROC"), ev("areaUnderPR")


def grid_counts(df, label_col="label", p_col="p1", thresholds=THRESHOLDS):
    exprs = [F.count(F.lit(1)).alias("n"), F.sum(F.when(F.col(label_col) == 1.0, 1).otherwise(0)).alias("pos")]
    for i, t in enumerate(thresholds):
        pred = F.col(p_col) >= F.lit(t)
        exprs.append(F.sum(F.when(pred & (F.col(label_col) == 1.0), 1).otherwise(0)).alias("tp_%d" % i))
        exprs.append(F.sum(F.when(pred & (F.col(label_col) == 0.0), 1).otherwise(0)).alias("fp_%d" % i))
    r = df.agg(*exprs).first()
    n, pos = int(r["n"]), int(r["pos"])
    out = []
    for i, t in enumerate(thresholds):
        tp, fp = int(r["tp_%d" % i]), int(r["fp_%d" % i])
        out.append({"threshold": t, "tp": tp, "fp": fp, "fn": pos - tp, "tn": n - pos - fp})
    return out


def counts_metrics(c, beta=1.0):
    tp, fp, fn, tn = c["tp"], c["fp"], c["fn"], c["tn"]
    n = tp + fp + fn + tn
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0

    def fb(b):
        d = b * b * precision + recall
        return (1 + b * b) * precision * recall / d if d else 0.0
    return {"threshold": c["threshold"], "precision": precision, "recall": recall, "f1": fb(1.0), "f2": fb(2.0),
            "fbeta": fb(beta), "accuracy": (tp + tn) / n if n else 0.0,
            "confusion": {"tn": tn, "fp": fp, "fn": fn, "tp": tp}}


def best_threshold(grid, beta=1.0):
    """Seuil maximisant le F-beta (à calculer sur la VALIDATION uniquement)."""
    return max(grid, key=lambda c: (counts_metrics(c, beta)["fbeta"], c["threshold"]))["threshold"]


def evaluate_predictions(pred_df, threshold=None, beta=1.0):
    """pred_df : colonnes label, probability, p1. threshold=None -> seuil optimal (validation)."""
    roc, pr = auc_metrics(pred_df)
    grid = grid_counts(pred_df)
    if threshold is None:
        threshold = best_threshold(grid, beta)
    entry = min(grid, key=lambda c: abs(c["threshold"] - threshold))
    n = entry["tp"] + entry["fp"] + entry["fn"] + entry["tn"]
    pos = entry["tp"] + entry["fn"]
    out = {"n": n, "positives": pos, "prevalence": pos / n if n else 0.0, "roc_auc": roc, "pr_auc": pr}
    out.update(counts_metrics(entry, beta))
    out["pr_curve"] = [{"threshold": c["threshold"], "precision": counts_metrics(c)["precision"],
                        "recall": counts_metrics(c)["recall"]} for c in grid[::5]]
    return out


def interpretation_lines(name, val, test, beta):
    """Lecture factuelle (générée depuis les chiffres) : déséquilibre, coût des FN/FP, limites."""
    cm = test["confusion"]
    lines = [
        "Modèle retenu : %s (critère principal : PR-AUC sur la validation ; seuil = max F%g sur la validation)." % (name, beta),
        "Prévalence des retards : validation %.2f %%, test %.2f %%. Toujours prédire 'à l'heure' donnerait %.1f %% "
        "d'accuracy sur le test : l'accuracy seule est donc trompeuse." % (100 * val["prevalence"], 100 * test["prevalence"], 100 * (1 - test["prevalence"])),
        "PR-AUC : validation %.3f, test %.3f, contre une référence aléatoire égale à la prévalence (%.3f / %.3f) ; "
        "gain x%.1f / x%.1f." % (val["pr_auc"], test["pr_auc"], val["prevalence"], test["prevalence"],
                                  val["pr_auc"] / max(val["prevalence"], 1e-9), test["pr_auc"] / max(test["prevalence"], 1e-9)),
        "ROC-AUC : validation %.3f, test %.3f." % (val["roc_auc"], test["roc_auc"]),
        "Test au seuil %.2f : précision %.3f, rappel %.3f, F1 %.3f." % (test["threshold"], test["precision"], test["recall"], test["f1"]),
        "Matrice de confusion (test) : %d retards détectés (VP), %d retards manqués (FN), %d fausses alertes (FP), %d à l'heure bien classés (VN)."
        % (cm["tp"], cm["fn"], cm["fp"], cm["tn"]),
        "Coût métier : un FN est un retard non anticipé (client non prévenu) ; un FP est une alerte inutile (coût opérationnel). "
        "Le seuil F%g arbitre ce compromis ; abaisser le seuil augmente le rappel au prix de plus de FP." % beta,
        "Limite : la prévalence baisse entre train (~7,8 %) et validation/test (~4,3 %) : la dérive temporelle dégrade la calibration "
        "des probabilités ; les comparaisons de PR-AUC se lisent par rapport à la prévalence de chaque jeu.",
    ]
    return lines
