"""Tests Spark pour le split chronologique, le calcul P99 sur train et le pipeline MLlib/MLflow."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from bluebuzz.gold.features import NUMERIC_FEATURE_COLS
from bluebuzz.gold.ml_train import (
    compute_train_threshold,
    split_chronological,
    train_and_evaluate,
)
from bluebuzz.gold.tables import create_gold_table, gold_location

T0 = datetime(2026, 12, 2, 4, 0, 0, tzinfo=timezone.utc)


def _synthetic_ml_features_rows(n_per_hour: int = 20):
    rows = []
    idx = 0
    for h in range(11):  # 04:00 -> 14:59 (11 heures eligibles)
        for j in range(n_per_hour):
            idx += 1
            ts = T0 + timedelta(hours=h, minutes=(j * 2) % 58)
            is_hot = (j == 0)  # ~5% de posts tres actifs pour tester le classement
            e5 = 12 if is_hot else (j % 2)
            e10 = 28 if is_hot else (e5 + (j % 2))
            e60 = 60 if is_hot else (e10 + (j % 3))
            l5, r5 = e5 - (e5 // 3), e5 // 3
            l10, r10 = e10 - (e10 // 3), e10 // 3
            uri = f"at://{'a' * 64}/app.bsky.feed.post/p{idx}"
            rows.append((
                uri, "a" * 64, ts, ts.date(), ts + timedelta(minutes=10),
                l5, r5, e5, l10, r10, e10,
                l10 - l5, r10 - r5, e10 - e5,
                e10 / 10.0, float((e10 - e5) - e5),
                r10 / (e10 + 1.0), e10 / (e5 + 1.0),
                120 if is_hot else 40, 2 if is_hot else 0, 0, 1 if is_hot else 0,
                1 if is_hot else 0, 1 if is_hot else 0, 1 if is_hot else 0,
                0, 0, "en" if j % 2 == 0 else "fr", 1,
                ts.hour, 0.5, 0.5,
                5 if is_hot else 1, 40 if is_hot else 1, 10 if is_hot else 0, 3 if is_hot else 0,
                8.0 if is_hot else 0.5,
                e60, True, 1 if is_hot else 0, ts,
            ))
    return rows


def test_chronological_split_embargo_and_mlflow_training(spark, lakehouse, tmp_path):
    pytest.importorskip("mlflow")
    gdb = "gold_ml_test"
    create_gold_table(spark, "ml_features", db=gdb, root=str(lakehouse))
    loc = gold_location("ml_features", root=str(lakehouse))

    rows = _synthetic_ml_features_rows(n_per_hour=20)
    schema = spark.table(f"{gdb}.ml_features").schema
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").save(loc)

    df = spark.table(f"{gdb}.ml_features")
    t_end = T0 + timedelta(hours=6)     # 10:00
    v_start = T0 + timedelta(hours=7)   # 11:00 (embargo 60m)
    v_end = T0 + timedelta(hours=8, minutes=30)
    te_start = T0 + timedelta(hours=9, minutes=30)  # embargo 60m
    te_end = T0 + timedelta(hours=11)

    tr, va, te = split_chronological(df, t_end, v_start, v_end, te_start, te_end)
    assert tr.count() > 0 and va.count() > 0 and te.count() > 0
    assert tr.agg({"event_ts": "max"}).first()[0] < v_start.replace(tzinfo=None)
    assert va.agg({"event_ts": "max"}).first()[0] < te_start.replace(tzinfo=None)

    thr = compute_train_threshold(tr, quantile=0.99)
    assert thr >= 20

    mlflow_db = tmp_path / "mlflow.db"
    dfs_tmp = tmp_path / "dfs_tmp"
    report = train_and_evaluate(
        spark,
        gold_db=gdb,
        train_end=t_end,
        val_start=v_start,
        val_end=v_end,
        test_start=te_start,
        test_end=te_end,
        tracking_uri=f"sqlite:///{mlflow_db}",
        experiment_name="test-virality",
        register_model=True,
        dfs_tmpdir=str(dfs_tmp),
        gbt_max_iter=5,
        lr_max_iter=15,
    )

    assert set(report["models"]) == {"heuristic_t10", "logistic_regression", "gbt_classifier"}
    assert report["champion"]["registered"] is True
    assert report["champion"]["reload_verified"] is True
    assert report["models"]["logistic_regression"]["val"]["pr_auc"] > 0.5
    assert report["models"]["gbt_classifier"]["val"]["pr_auc"] > 0.5
    assert len(NUMERIC_FEATURE_COLS) == 31
