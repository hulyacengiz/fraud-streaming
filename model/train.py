"""Phase 2.2 — Offline model training (Spark MLlib).

Steps ("Train offline, predict on the stream"):
  1. Split      : history.csv is split by time -> train (80%) / test (20%)
  2. Pre-process: INSIDE the pipeline -> SQLTransformer (log_amount, hour) + VectorAssembler + StandardScaler
  3. Train      : 3 algorithms (Logistic Regression, Random Forest, GBT)
                  x 2 class-weighting strategies (balanced, sqrt) = 6 candidates
  4. Evaluate   : ROC-AUC, PR-AUC, precision, recall, F1 on the test set (+ decision threshold selection)
  5. Save model : best pipeline (by PR-AUC) -> models/fraud_pipeline, metrics -> models/metrics.json

Usage:
    docker compose run --rm spark-train
"""
import json
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
HISTORY_CSV = ROOT / "data" / "splits" / "history.csv"
MODEL_DIR = ROOT / "models" / "fraud_pipeline"
METRICS_JSON = ROOT / "models" / "metrics.json"

V_COLS = [f"V{i}" for i in range(1, 29)]
FEATURES = V_COLS + ["log_amount", "hour"]
TEST_RATIO = 0.20
THRESHOLDS = [round(x * 0.05, 2) for x in range(2, 20)]  # 0.10 … 0.95


def build_pipeline(classifier) -> Pipeline:
    """Pre-processing + model. The exact same steps run on the stream."""
    feature_eng = SQLTransformer(statement="""
        SELECT *,
               LOG1P(Amount)                          AS log_amount,
               CAST(FLOOR(Time / 3600) % 24 AS DOUBLE) AS hour
        FROM __THIS__
    """)
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features", handleInvalid="keep")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    return Pipeline(stages=[feature_eng, assembler, scaler, classifier])


def add_class_weights(df):
    """Imbalanced data: give fraud samples (the rare class) a higher weight.

    Two strategies are compared (normal transactions always have weight 1):
      - balanced : fraud weight = n_normal / n_fraud        (both classes count equally in total)
      - sqrt     : fraud weight = sqrt(n_normal / n_fraud)  (softer; fewer false alarms)
    """
    n_fraud = df.filter("Class = 1").count()
    ratio = (df.count() - n_fraud) / n_fraud
    weights = {"balanced": ratio, "sqrt": ratio ** 0.5}
    print("Fraud weights -> " + "  ".join(f"{k}: {v:.1f}" for k, v in weights.items()))
    for name, w in weights.items():
        df = df.withColumn(f"w_{name}", F.when(F.col("Class") == 1, w).otherwise(1.0))
    return df, weights


def make_classifier(algo: str, weight_col: str):
    common = dict(labelCol="Class", featuresCol="features", weightCol=weight_col)
    if algo == "logistic_regression":
        return LogisticRegression(maxIter=100, regParam=0.01, **common)
    if algo == "random_forest":
        return RandomForestClassifier(numTrees=100, maxDepth=8, seed=42, **common)
    if algo == "gbt":
        return GBTClassifier(maxIter=60, maxDepth=5, stepSize=0.1, seed=42, **common)
    raise ValueError(algo)


def evaluate(pred_df) -> dict:
    """Threshold-independent AUCs + precision/recall/F1 for each threshold."""
    roc = BinaryClassificationEvaluator(labelCol="Class", metricName="areaUnderROC").evaluate(pred_df)
    pr = BinaryClassificationEvaluator(labelCol="Class", metricName="areaUnderPR").evaluate(pred_df)

    scored = pred_df.select(F.col("Class").cast("int").alias("y"),
                            vector_to_array("probability")[1].alias("p")).cache()
    rows = []
    for t in THRESHOLDS:
        c = scored.agg(
            F.sum(((F.col("p") >= t) & (F.col("y") == 1)).cast("int")).alias("tp"),
            F.sum(((F.col("p") >= t) & (F.col("y") == 0)).cast("int")).alias("fp"),
            F.sum(((F.col("p") < t) & (F.col("y") == 1)).cast("int")).alias("fn"),
        ).first()
        tp, fp, fn = c.tp or 0, c.fp or 0, c.fn or 0
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        rows.append({"threshold": t, "tp": tp, "fp": fp, "fn": fn,
                     "precision": round(prec, 4), "recall": round(rec, 4), "f1": round(f1, 4)})
    scored.unpersist()

    best = max(rows, key=lambda r: r["f1"])
    return {"roc_auc": round(roc, 4), "pr_auc": round(pr, 4), "best_threshold": best, "by_threshold": rows}


def main() -> None:
    spark = (SparkSession.builder.appName("fraud-train")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # ---- 1. Data + time-based train/test split ----
    df = spark.read.csv(str(HISTORY_CSV), header=True, inferSchema=True)
    df = df.withColumn("Class", F.col("Class").cast("double"))
    cut_time = df.approxQuantile("Time", [1 - TEST_RATIO], 0.001)[0]
    train, weights = add_class_weights(df.filter(F.col("Time") < cut_time))
    train = train.cache()
    test = df.filter(F.col("Time") >= cut_time).cache()
    print(f"Train: {train.count():,} rows | Test: {test.count():,} rows | split at Time = {cut_time:,.0f} s")

    # ---- 2-4. Train and compare models ----
    results, models = {}, {}
    for algo in ["logistic_regression", "random_forest", "gbt"]:
        for weighting in weights:
            name = f"{algo}__{weighting}"
            t0 = time.time()
            model = build_pipeline(make_classifier(algo, f"w_{weighting}")).fit(train)
            m = evaluate(model.transform(test))
            m.update(algorithm=algo, weighting=weighting, fraud_weight=round(weights[weighting], 2),
                     train_seconds=round(time.time() - t0, 1))
            results[name], models[name] = m, model
            b = m["best_threshold"]
            print(f"[{name:30s}] ROC-AUC={m['roc_auc']:.4f}  PR-AUC={m['pr_auc']:.4f}  "
                  f"F1={b['f1']:.4f} @ {b['threshold']:.2f}  ({m['train_seconds']} s)")

    # ---- Comparison table (sorted by PR-AUC) ----
    print(f"\n{'model':32s}{'ROC-AUC':>9s}{'PR-AUC':>9s}{'thr':>6s}{'prec':>7s}{'recall':>8s}"
          f"{'F1':>7s}{'TP':>5s}{'FP':>5s}{'FN':>5s}")
    for name, m in sorted(results.items(), key=lambda kv: -kv[1]["pr_auc"]):
        b = m["best_threshold"]
        print(f"{name:32s}{m['roc_auc']:9.4f}{m['pr_auc']:9.4f}{b['threshold']:6.2f}{b['precision']:7.3f}"
              f"{b['recall']:8.3f}{b['f1']:7.3f}{b['tp']:5d}{b['fp']:5d}{b['fn']:5d}")

    # ---- 5. Save the best model (by PR-AUC) ----
    best_name = max(results, key=lambda k: results[k]["pr_auc"])
    models[best_name].write().overwrite().save(str(MODEL_DIR))
    summary = {
        "selected_model": best_name,
        "selected_algorithm": results[best_name]["algorithm"],
        "selected_weighting": results[best_name]["weighting"],
        "selection_metric": "pr_auc",
        "threshold": results[best_name]["best_threshold"]["threshold"],
        "features": FEATURES,
        "train_rows": train.count(),
        "test_rows": test.count(),
        "test_split_time": cut_time,
        "models": results,
    }
    METRICS_JSON.write_text(json.dumps(summary, indent=2))
    print(f"\nSelected model: {best_name} (threshold {summary['threshold']})")
    print(f"Saved -> {MODEL_DIR.relative_to(ROOT)}  and  {METRICS_JSON.relative_to(ROOT)}")
    spark.stop()


if __name__ == "__main__":
    main()