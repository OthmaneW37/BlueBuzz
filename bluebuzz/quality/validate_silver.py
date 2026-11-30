"""Validation batch des tables Silver avec Great Expectations + Data Docs.

    bin/job validate-silver [--version v1] [--entities posts,likes] [--date 2026-11-30]

À appeler par l'orchestrateur (Airflow, volet 3). Code de sortie : 0 si toutes les
validations réussissent, 1 sinon.

Les tables Silver étant pseudonymisées, les règles portent sur les colonnes
publiées (DID = 64 caractères hexadécimaux, URI at://<hex>/…), plus :
schéma exact (liste ordonnée des colonnes), clé unique, dates plausibles.

Contexte GX « file » : /lakehouse/quality/gx (suites, résultats, Data Docs HTML :
/lakehouse/quality/gx/uncommitted/data_docs/local_site/index.html).
Résumé également écrit dans quality.table_validations.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime

from pyspark.sql import functions as F

from bluebuzz.config import ENTITIES
from bluebuzz.logic import load_logic
from bluebuzz.silver.transform import KEYS, OUTPUT_COLUMNS
from bluebuzz.spark import get_spark

HEX64 = r"^[0-9a-f]{64}$"
PSEUDO_URI = r"^at://[0-9a-f]{64}/[a-zA-Z0-9.-]+/[A-Za-z0-9._:~-]{1,512}$"
LOG_DDL = ("run_ts TIMESTAMP, logic_version STRING, entity STRING, partition_date STRING, rows BIGINT, "
           "success BOOLEAN, failed_expectations ARRAY<STRING>, data_docs STRING")


def silver_expectations(entity: str, cfg: dict):
    import great_expectations as gx
    E = gx.expectations
    min_dt = datetime.fromisoformat(cfg["created_at"]["min_date"])
    exps = [
        E.ExpectTableColumnsToMatchOrderedList(column_list=OUTPUT_COLUMNS[entity]),
        E.ExpectColumnValuesToNotBeNull(column="did"),
        E.ExpectColumnValuesToMatchRegex(column="did", regex=HEX64),
        E.ExpectColumnValuesToNotBeNull(column="rkey"),
        E.ExpectColumnValuesToNotBeNull(column="event_ts"),
        E.ExpectColumnValuesToMatchRegex(column="uri", regex=PSEUDO_URI),
        E.ExpectCompoundColumnsToBeUnique(column_list=KEYS[entity] + (["rev"] if entity == "posts" else [])),
    ]
    if entity != "deletes":
        exps += [E.ExpectColumnValuesToNotBeNull(column="created_at"),
                 E.ExpectColumnValuesToBeBetween(column="created_at", min_value=min_dt)]
    if entity in ("likes", "reposts"):
        exps += [E.ExpectColumnValuesToMatchRegex(column="subject_uri", regex=PSEUDO_URI),
                 E.ExpectColumnValuesToMatchRegex(column="subject_did", regex=HEX64)]
    if entity == "follows":
        exps += [E.ExpectColumnValuesToMatchRegex(column="subject_did", regex=HEX64)]
    if entity == "posts":
        exps += [E.ExpectColumnValuesToBeInSet(column="operation", value_set=["create", "update"]),
                 E.ExpectColumnValuesToBeBetween(column="text_length", min_value=0)]
    if entity == "deletes":
        exps += [E.ExpectColumnValuesToBeInSet(column="target_entity",
                                               value_set=["posts", "likes", "reposts", "follows"])]
    return exps


def main(argv) -> None:
    import great_expectations as gx

    ap = argparse.ArgumentParser(prog="bin/job validate-silver")
    ap.add_argument("--version", default=None)
    ap.add_argument("--entities", default=",".join(ENTITIES))
    ap.add_argument("--date", default=None, help="ne valider qu'une partition event_date (YYYY-MM-DD)")
    ap.add_argument("--gx-root", default=None, help="défaut : <lakehouse>/<prefix>quality/gx")
    args = ap.parse_args(argv)

    logic = load_logic(args.version)
    spark = get_spark(f"validate-silver-{logic.version}")
    root = args.gx_root or logic.location("quality", "gx")
    context = gx.get_context(mode="file", project_root_dir=root)
    ds_name = f"silver_tables_{logic.version}"
    try:
        ds = context.data_sources.get(ds_name)
    except Exception:  # noqa: BLE001
        ds = context.data_sources.add_spark(name=ds_name)

    summary, all_ok = [], True
    for entity in args.entities.split(","):
        df = spark.table(logic.table("silver", entity))
        if args.date:
            df = df.where(F.col("event_date") == F.lit(args.date))
        n = df.count()
        asset_name = f"{logic.target_db}_{entity}"
        try:
            asset = ds.get_asset(asset_name)
        except Exception:  # noqa: BLE001
            asset = ds.add_dataframe_asset(name=asset_name)
        try:
            bd = asset.get_batch_definition("whole")
        except Exception:  # noqa: BLE001
            bd = asset.add_batch_definition_whole_dataframe("whole")
        suite_name = f"{asset_name}_suite"
        for coll, name in ((context.checkpoints, f"{asset_name}_checkpoint"),
                           (context.validation_definitions, f"{asset_name}_vd"),
                           (context.suites, suite_name)):
            try:
                coll.delete(name)
            except Exception:  # noqa: BLE001
                pass
        suite = context.suites.add(gx.ExpectationSuite(name=suite_name))
        for e in silver_expectations(entity, logic.rules):
            suite.add_expectation(e)
        vd = context.validation_definitions.add(
            gx.ValidationDefinition(name=f"{asset_name}_vd", data=bd, suite=suite))
        cp = context.checkpoints.add(gx.Checkpoint(
            name=f"{asset_name}_checkpoint", validation_definitions=[vd],
            actions=[gx.checkpoints.UpdateDataDocsAction(name="update_data_docs")],
            result_format={"result_format": "SUMMARY"}))
        result = cp.run(batch_parameters={"dataframe": df})
        failed = []
        for vr in result.run_results.values():
            for r in vr.results:
                if not r.success:
                    failed.append(f"{r.expectation_config.type}({r.expectation_config.kwargs.get('column') or r.expectation_config.kwargs.get('column_list')})")
        ok = bool(result.success)
        all_ok &= ok
        summary.append({"logic_version": logic.version, "entity": entity, "partition_date": args.date or "ALL",
                        "rows": n, "success": ok, "failed_expectations": failed})
        print("VALIDATE " + json.dumps(summary[-1]))

    docs = f"{root}/uncommitted/data_docs/local_site/index.html"
    log_table = logic.table("quality", "table_validations")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {log_table} ({LOG_DDL}) USING DELTA "
              f"LOCATION '{logic.location('quality', 'table_validations')}'")
    (spark.createDataFrame(summary, "logic_version STRING, entity STRING, partition_date STRING, rows BIGINT, "
                                    "success BOOLEAN, failed_expectations ARRAY<STRING>")
     .withColumn("run_ts", F.current_timestamp()).withColumn("data_docs", F.lit(docs))
     .select("run_ts", "logic_version", "entity", "partition_date", "rows", "success",
             "failed_expectations", "data_docs")
     .write.format("delta").mode("append").saveAsTable(log_table))
    print(f"DATA_DOCS {docs}")
    spark.stop()
    sys.exit(0 if all_ok else 1)
