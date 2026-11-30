"""Création de la SparkSession.

La configuration (Delta, metastore Hive/Postgres, fuseau UTC) vient de
/opt/spark/conf/spark-defaults.conf dans l'image ``bluebuzz/spark``. Ici on ne
fixe que le nom de l'application ; le master est choisi par ``bin/job``
(``spark://spark-master:7077`` ou ``local[*]``).
"""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(f"bluebuzz-{app_name}").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_database(spark: SparkSession, name: str) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {name}")


def register_table(spark: SparkSession, full_name: str, location: str) -> None:
    """Enregistre une table Delta externe (par chemin) dans le metastore."""
    db = full_name.split(".")[0]
    ensure_database(spark, db)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_name} USING DELTA LOCATION '{location}'")
