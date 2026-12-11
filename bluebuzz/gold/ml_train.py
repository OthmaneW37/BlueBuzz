"""Entrainement et evaluation temporelle des modeles MLlib avec suivi et registre MLflow.

Protocole sans fuite (docs/volet2/definition_label.md) :
- Split chronologique strict (train / validation / test) avec embargo >= 60 min aux frontieres
  afin qu'aucun label H+1 ne deborde sur la periode suivante.
- Seuil viral P99 calcule UNIQUEMENT sur train puis applique a validation et test.
- Desequilibre de classe (~1 %) traite par ponderation de classe (weightCol sur train).
- Comparaison : baseline heuristique (engagement_10m), LogisticRegression, GBTClassifier.
- Selection du modele champion et du seuil de decision UNIQUEMENT sur validation (PR-AUC).
- Enregistrement dans le registre MLflow (modele 'bluebuzz-virality', alias 'champion')
  puis verification du rechargement effectif.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import subprocess

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bluebuzz.gold.features import CATEGORICAL_FEATURE_COLS, NUMERIC_FEATURE_COLS
from bluebuzz.gold.tables import GOLD_DB

REGISTERED_MODEL_NAME = "bluebuzz-virality"
DEFAULT_EXPERIMENT = "bluebuzz-virality-h1"


def _parse_ts(iso: str) -> datetime:
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _ts_lit(dt: datetime) -> F.Column:
    return F.timestamp_micros(F.lit(int(round(dt.timestamp() * 1_000_000))))


def _git_commit(repo: str = "/app") -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", repo, "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except Exception:
        return "unknown"


def split_chronological(
    df: DataFrame,
    train_end: datetime,
    val_start: datetime,
    val_end: datetime,
    test_start: datetime,
    test_end: datetime | None = None,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Decoupe chronologiquement les lignes eligibles H+1 avec embargo aux frontieres."""
    if val_start < train_end or val_end < val_start or test_start < val_end:
        raise ValueError("Les bornes chronologiques doivent verifier train_end <= val_start <= val_end <= test_start")

    eligible = df.where(F.col("is_h1_eligible") == F.lit(True))
    train_df = eligible.where(F.col("event_ts") < _ts_lit(train_end))
    val_df = eligible.where((F.col("event_ts") >= _ts_lit(val_start)) & (F.col("event_ts") < _ts_lit(val_end)))
    if test_end is not None:
        test_df = eligible.where((F.col("event_ts") >= _ts_lit(test_start)) & (F.col("event_ts") < _ts_lit(test_end)))
    else:
        test_df = eligible.where(F.col("event_ts") >= _ts_lit(test_start))
    return train_df, val_df, test_df


def compute_train_threshold(train_df: DataFrame, quantile: float = 0.99) -> int:
    """Calcule ceil(percentile(engagement_60m, q)) strictement sur l'ensemble d'entrainement."""
    row = train_df.agg(F.expr(f"percentile(engagement_60m, {float(quantile)})").alias("q")).first()
    if row is None or row["q"] is None:
        raise ValueError("Ensemble d'entrainement vide : impossible de calculer le seuil P99")
    return max(1, int(math.ceil(float(row["q"]))))


def attach_label_and_weight(
    df: DataFrame,
    threshold: int,
    pos_weight: float | None = None,
) -> DataFrame:
    labeled = df.withColumn(
        "label",
        F.when(F.col("engagement_60m") >= F.lit(int(threshold)), F.lit(1.0)).otherwise(F.lit(0.0)).cast("double"),
    )
    if pos_weight is not None:
        labeled = labeled.withColumn(
            "class_weight",
            F.when(F.col("label") == F.lit(1.0), F.lit(float(pos_weight))).otherwise(F.lit(1.0)).cast("double"),
        )
    return labeled


def evaluate_scored(
    scored_df: DataFrame,
    score_col: str = "score",
    decision_threshold: float | None = None,
) -> dict:
    """Calcule PR-AUC, ROC-AUC, Precision@k / Recall@k et F1 sans utiliser le test pour regler le seuil."""
    total = scored_df.count()
    positives = scored_df.where(F.col("label") == F.lit(1.0)).count()
    if total == 0 or positives == 0 or positives == total:
        return {
            "n": total,
            "positives": positives,
            "positive_rate": round(positives / total, 6) if total else 0.0,
            "pr_auc": 0.0,
            "roc_auc": 0.0,
            "precision_at_50": 0.0,
            "precision_at_100": 0.0,
            "precision_at_top1pct": 0.0,
            "recall_at_top1pct": 0.0,
            "decision_threshold": float(decision_threshold or 0.5),
            "precision": 0.0,
            "recall": 0.0,
            "f1": 0.0,
        }

    pr_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol=score_col, metricName="areaUnderPR"
    )
    roc_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol=score_col, metricName="areaUnderROC"
    )
    pr_auc = float(pr_eval.evaluate(scored_df))
    roc_auc = float(roc_eval.evaluate(scored_df))

    top1pct_k = max(1, int(round(0.01 * total)))
    max_k = max(100, top1pct_k)
    top_rows = (
        scored_df.select(F.col(score_col).cast("double").alias("s"), F.col("label").cast("double").alias("y"))
        .orderBy(F.desc("s"), F.desc("y"))
        .limit(max_k)
        .collect()
    )

    def _prec_at(k: int) -> float:
        kk = min(k, len(top_rows))
        if kk == 0:
            return 0.0
        hits = sum(1 for r in top_rows[:kk] if r["y"] == 1.0)
        return hits / kk

    hits_top1 = sum(1 for r in top_rows[:top1pct_k] if r["y"] == 1.0)
    prec_top1 = hits_top1 / min(top1pct_k, len(top_rows)) if top_rows else 0.0
    rec_top1 = hits_top1 / positives if positives else 0.0

    # Si aucun seuil fourni (cas validation), selection du meilleur seuil F1 sur une grille fixe
    if decision_threshold is None:
        best_thr, best_f1, best_p, best_r = 0.5, -1.0, 0.0, 0.0
        candidates = [0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.85, 0.9, 0.95]
        for thr in candidates:
            cm = scored_df.agg(
                F.sum(F.when((F.col(score_col) >= thr) & (F.col("label") == 1.0), 1).otherwise(0)).alias("tp"),
                F.sum(F.when((F.col(score_col) >= thr) & (F.col("label") == 0.0), 1).otherwise(0)).alias("fp"),
                F.sum(F.when((F.col(score_col) < thr) & (F.col("label") == 1.0), 1).otherwise(0)).alias("fn"),
            ).first()
            tp, fp, fn = int(cm["tp"] or 0), int(cm["fp"] or 0), int(cm["fn"] or 0)
            p = tp / (tp + fp) if (tp + fp) else 0.0
            r = tp / (tp + fn) if (tp + fn) else 0.0
            f1 = (2 * p * r / (p + r)) if (p + r) else 0.0
            if f1 > best_f1:
                best_thr, best_f1, best_p, best_r = thr, f1, p, r
        chosen_thr, prec, rec, f1 = best_thr, best_p, best_r, max(0.0, best_f1)
    else:
        chosen_thr = float(decision_threshold)
        cm = scored_df.agg(
            F.sum(F.when((F.col(score_col) >= chosen_thr) & (F.col("label") == 1.0), 1).otherwise(0)).alias("tp"),
            F.sum(F.when((F.col(score_col) >= chosen_thr) & (F.col("label") == 0.0), 1).otherwise(0)).alias("fp"),
            F.sum(F.when((F.col(score_col) < chosen_thr) & (F.col("label") == 1.0), 1).otherwise(0)).alias("fn"),
        ).first()
        tp, fp, fn = int(cm["tp"] or 0), int(cm["fp"] or 0), int(cm["fn"] or 0)
        prec = tp / (tp + fp) if (tp + fp) else 0.0
        rec = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0

    return {
        "n": total,
        "positives": positives,
        "positive_rate": round(positives / total, 6),
        "pr_auc": round(pr_auc, 6),
        "roc_auc": round(roc_auc, 6),
        "precision_at_50": round(_prec_at(50), 6),
        "precision_at_100": round(_prec_at(100), 6),
        "precision_at_top1pct": round(prec_top1, 6),
        "recall_at_top1pct": round(rec_top1, 6),
        "top1pct_k": top1pct_k,
        "decision_threshold": round(chosen_thr, 4),
        "precision": round(prec, 6),
        "recall": round(rec, 6),
        "f1": round(f1, 6),
    }


def _build_lr_pipeline(reg_param: float = 0.05, elastic_net: float = 0.1, max_iter: int = 80) -> Pipeline:
    indexer = StringIndexer(inputCol="primary_lang", outputCol="lang_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["lang_idx"], outputCols=["lang_ohe"], handleInvalid="keep")
    assembler = VectorAssembler(
        inputCols=[*NUMERIC_FEATURE_COLS, "lang_ohe"],
        outputCol="raw_features",
        handleInvalid="keep",
    )
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=False, withStd=True)
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="class_weight",
        maxIter=max_iter,
        regParam=reg_param,
        elasticNetParam=elastic_net,
    )
    return Pipeline(stages=[indexer, encoder, assembler, scaler, lr])


def _build_gbt_pipeline(max_iter: int = 40, max_depth: int = 5, step_size: float = 0.1) -> Pipeline:
    indexer = StringIndexer(inputCol="primary_lang", outputCol="lang_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["lang_idx"], outputCols=["lang_ohe"], handleInvalid="keep")
    assembler = VectorAssembler(
        inputCols=[*NUMERIC_FEATURE_COLS, "lang_ohe"],
        outputCol="features",
        handleInvalid="keep",
    )
    gbt = GBTClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="class_weight",
        maxIter=max_iter,
        maxDepth=max_depth,
        stepSize=step_size,
        seed=42,
    )
    return Pipeline(stages=[indexer, encoder, assembler, gbt])


def _add_prob_col(pred_df: DataFrame) -> DataFrame:
    return pred_df.withColumn("score", vector_to_array(F.col("probability")).getItem(1).cast("double"))


def train_and_evaluate(
    spark: SparkSession,
    gold_db: str = GOLD_DB,
    train_end: datetime = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc),
    val_start: datetime = datetime(2026, 12, 2, 11, 0, 0, tzinfo=timezone.utc),
    val_end: datetime = datetime(2026, 12, 2, 12, 30, 0, tzinfo=timezone.utc),
    test_start: datetime = datetime(2026, 12, 2, 13, 30, 0, tzinfo=timezone.utc),
    test_end: datetime | None = datetime(2026, 12, 2, 15, 0, 0, tzinfo=timezone.utc),
    tracking_uri: str | None = None,
    experiment_name: str = DEFAULT_EXPERIMENT,
    register_model: bool = True,
    dfs_tmpdir: str = "/lakehouse/mlflow/tmp",
    gbt_max_iter: int = 40,
    lr_max_iter: int = 80,
    weight_mode: str = "sqrt",
) -> dict:
    """Execute la comparaison baseline / LR / GBT, trace dans MLflow et enregistre le champion."""
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    uri = tracking_uri or os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment(experiment_name)
    Path(dfs_tmpdir).mkdir(parents=True, exist_ok=True)

    features_df = spark.table(f"{gold_db}.ml_features")
    train_raw, val_raw, test_raw = split_chronological(
        features_df,
        train_end=train_end,
        val_start=val_start,
        val_end=val_end,
        test_start=test_start,
        test_end=test_end,
    )

    train_threshold = compute_train_threshold(train_raw, quantile=0.99)
    train_labeled = attach_label_and_weight(train_raw, train_threshold)
    n_train = train_labeled.count()
    n_pos = train_labeled.where(F.col("label") == 1.0).count()
    n_neg = n_train - n_pos
    if n_pos == 0 or n_neg == 0:
        raise ValueError(f"Split train degenere : n_train={n_train}, n_pos={n_pos}")

    if weight_mode == "balanced":
        pos_weight = float(n_neg) / float(n_pos)
    elif weight_mode == "sqrt":
        pos_weight = math.sqrt(float(n_neg) / float(n_pos))
    elif weight_mode == "none":
        pos_weight = 1.0
    else:
        raise ValueError(f"weight_mode inconnu : {weight_mode}")
    train_df = attach_label_and_weight(train_raw, train_threshold, pos_weight=pos_weight).cache()
    val_df = attach_label_and_weight(val_raw, train_threshold).cache()
    test_df = attach_label_and_weight(test_raw, train_threshold).cache()

    common_params = {
        "train_end": train_end.isoformat(),
        "val_start": val_start.isoformat(),
        "val_end": val_end.isoformat(),
        "test_start": test_start.isoformat(),
        "test_end": test_end.isoformat() if test_end else "",
        "embargo_train_val_min": int((val_start - train_end).total_seconds() // 60),
        "embargo_val_test_min": int((test_start - val_end).total_seconds() // 60),
        "viral_threshold_train_p99": train_threshold,
        "weight_mode": weight_mode,
        "pos_weight": round(pos_weight, 4),
        "num_numeric_features": len(NUMERIC_FEATURE_COLS),
        "num_categorical_features": len(CATEGORICAL_FEATURE_COLS),
        "git_commit": _git_commit(),
        "spark_version": spark.version,
        "mlflow_version": mlflow.__version__,
    }

    results: dict[str, dict] = {}
    fitted_models: dict[str, PipelineModel] = {}
    run_ids: dict[str, str] = {}

    try:
        # 1) Baseline heuristique : classement simple sur engagement_10m
        with mlflow.start_run(run_name="baseline_heuristic_t10") as run:
            mlflow.log_params({**common_params, "model_family": "heuristic_t10"})
            val_h = val_df.withColumn("score", F.col("engagement_10m").cast("double") / (F.col("engagement_10m").cast("double") + F.lit(10.0)))
            test_h = test_df.withColumn("score", F.col("engagement_10m").cast("double") / (F.col("engagement_10m").cast("double") + F.lit(10.0)))
            val_m = evaluate_scored(val_h, score_col="score", decision_threshold=None)
            test_m = evaluate_scored(test_h, score_col="score", decision_threshold=val_m["decision_threshold"])
            mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items() if isinstance(v, (int, float))})
            mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items() if isinstance(v, (int, float))})
            results["heuristic_t10"] = {"run_id": run.info.run_id, "val": val_m, "test": test_m}
            run_ids["heuristic_t10"] = run.info.run_id

        # 2) LogisticRegression (baseline MLlib)
        with mlflow.start_run(run_name="mllib_logistic_regression") as run:
            lr_params = {**common_params, "model_family": "logistic_regression", "reg_param": 0.01, "elastic_net": 0.1, "max_iter": lr_max_iter}
            mlflow.log_params(lr_params)
            lr_model = _build_lr_pipeline(reg_param=0.01, elastic_net=0.1, max_iter=lr_max_iter).fit(train_df)
            val_pred = _add_prob_col(lr_model.transform(val_df))
            test_pred = _add_prob_col(lr_model.transform(test_df))
            val_m = evaluate_scored(val_pred, score_col="score", decision_threshold=None)
            test_m = evaluate_scored(test_pred, score_col="score", decision_threshold=val_m["decision_threshold"])
            mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items() if isinstance(v, (int, float))})
            mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items() if isinstance(v, (int, float))})
            mlflow.set_tag("decision_threshold", str(val_m["decision_threshold"]))
            mlflow.spark.log_model(lr_model, artifact_path="spark-model", dfs_tmpdir=dfs_tmpdir)
            results["logistic_regression"] = {"run_id": run.info.run_id, "val": val_m, "test": test_m}
            fitted_models["logistic_regression"] = lr_model
            run_ids["logistic_regression"] = run.info.run_id

        # 3) GBTClassifier
        with mlflow.start_run(run_name="mllib_gbt_classifier") as run:
            gbt_params = {**common_params, "model_family": "gbt_classifier", "max_iter": gbt_max_iter, "max_depth": 5, "step_size": 0.1}
            mlflow.log_params(gbt_params)
            gbt_model = _build_gbt_pipeline(max_iter=gbt_max_iter, max_depth=5, step_size=0.1).fit(train_df)
            val_pred = _add_prob_col(gbt_model.transform(val_df))
            test_pred = _add_prob_col(gbt_model.transform(test_df))
            val_m = evaluate_scored(val_pred, score_col="score", decision_threshold=None)
            test_m = evaluate_scored(test_pred, score_col="score", decision_threshold=val_m["decision_threshold"])
            mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items() if isinstance(v, (int, float))})
            mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items() if isinstance(v, (int, float))})
            mlflow.set_tag("decision_threshold", str(val_m["decision_threshold"]))
            mlflow.spark.log_model(gbt_model, artifact_path="spark-model", dfs_tmpdir=dfs_tmpdir)
            results["gbt_classifier"] = {"run_id": run.info.run_id, "val": val_m, "test": test_m}
            fitted_models["gbt_classifier"] = gbt_model
            run_ids["gbt_classifier"] = run.info.run_id

        # Selection du champion MLlib strictement sur val_pr_auc (jamais sur le test)
        ml_candidates = ["logistic_regression", "gbt_classifier"]
        champion_family = max(ml_candidates, key=lambda m: results[m]["val"]["pr_auc"])
        champion_run_id = run_ids[champion_family]
        champion_threshold = results[champion_family]["val"]["decision_threshold"]

        registry_info = {
            "registered": False,
            "model_name": REGISTERED_MODEL_NAME,
            "champion_family": champion_family,
            "champion_run_id": champion_run_id,
            "decision_threshold": champion_threshold,
            "version": None,
            "reload_verified": False,
        }

        if register_model:
            model_uri = f"runs:/{champion_run_id}/spark-model"
            mv = mlflow.register_model(model_uri=model_uri, name=REGISTERED_MODEL_NAME)
            client = MlflowClient()
            client.set_registered_model_alias(REGISTERED_MODEL_NAME, "champion", mv.version)
            client.set_model_version_tag(REGISTERED_MODEL_NAME, mv.version, "model_family", champion_family)
            client.set_model_version_tag(REGISTERED_MODEL_NAME, mv.version, "decision_threshold", str(champion_threshold))
            client.set_model_version_tag(REGISTERED_MODEL_NAME, mv.version, "viral_threshold_train_p99", str(train_threshold))

            # Verification reelle du rechargement depuis le registre
            reloaded = mlflow.spark.load_model(f"models:/{REGISTERED_MODEL_NAME}@champion", dfs_tmpdir=dfs_tmpdir)
            sample_scored = reloaded.transform(val_df.limit(5))
            reloaded_count = sample_scored.count()
            registry_info.update({
                "registered": True,
                "version": str(mv.version),
                "alias": "champion",
                "reload_verified": reloaded_count == min(5, val_df.count()),
            })

        return {
            "experiment": experiment_name,
            "tracking_uri": uri,
            "splits": {
                "train_rows": n_train,
                "train_positives": n_pos,
                "val_rows": val_df.count(),
                "test_rows": test_df.count(),
                **{k: common_params[k] for k in ("train_end", "val_start", "val_end", "test_start", "test_end",
                                                  "embargo_train_val_min", "embargo_val_test_min",
                                                  "viral_threshold_train_p99", "pos_weight")},
            },
            "models": results,
            "champion": registry_info,
        }
    finally:
        train_df.unpersist()
        val_df.unpersist()
        test_df.unpersist()


def main(argv) -> None:
    from bluebuzz.spark import get_spark

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--gold-db", default=GOLD_DB)
    ap.add_argument("--train-end", default="2026-12-02T10:00:00Z")
    ap.add_argument("--val-start", default="2026-12-02T11:00:00Z")
    ap.add_argument("--val-end", default="2026-12-02T12:30:00Z")
    ap.add_argument("--test-start", default="2026-12-02T13:30:00Z")
    ap.add_argument("--test-end", default="2026-12-02T15:00:00Z")
    ap.add_argument("--tracking-uri", default=None)
    ap.add_argument("--experiment", default=DEFAULT_EXPERIMENT)
    ap.add_argument("--gbt-max-iter", type=int, default=40)
    ap.add_argument("--lr-max-iter", type=int, default=80)
    ap.add_argument("--weight-mode", choices=["sqrt", "balanced", "none"], default="sqrt")
    ap.add_argument("--no-register", action="store_true")
    ap.add_argument("--output", help="Fichier JSON pour enregistrer les resultats comparatifs")
    args = ap.parse_args(argv)

    spark = get_spark("ml-train")
    try:
        report = train_and_evaluate(
            spark,
            gold_db=args.gold_db,
            train_end=_parse_ts(args.train_end),
            val_start=_parse_ts(args.val_start),
            val_end=_parse_ts(args.val_end),
            test_start=_parse_ts(args.test_start),
            test_end=_parse_ts(args.test_end) if args.test_end else None,
            tracking_uri=args.tracking_uri,
            experiment_name=args.experiment,
            register_model=not args.no_register,
            gbt_max_iter=args.gbt_max_iter,
            lr_max_iter=args.lr_max_iter,
            weight_mode=args.weight_mode,
        )
        payload = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            target = Path(args.output)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(payload + "\n", encoding="utf-8")
        print("ML-TRAIN " + payload)
    finally:
        spark.stop()
