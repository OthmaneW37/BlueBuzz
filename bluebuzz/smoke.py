"""Test de fumée de l'étape 3 : versions, Delta, Kafka, metastore persistant, exécution distribuée."""
from __future__ import annotations

import json
import os

from bluebuzz.config import KAFKA_BOOTSTRAP, path
from bluebuzz.spark import get_spark, register_table


def main_write(_args) -> None:
    spark = get_spark("smoke")
    sc = spark.sparkContext
    import delta  # noqa: F401  (paquet python delta-spark)
    from importlib.metadata import version
    info = {
        "spark": spark.version,
        "master": sc.master,
        "python": os.sys.version.split()[0],
        "delta_spark_py": version("delta-spark"),
        "jars": sorted(j for j in os.listdir("/opt/spark/jars")
                       if j.startswith(("delta-", "spark-sql-kafka", "kafka-clients", "postgresql"))),
    }
    # Exécution distribuée : les tâches tournent dans le worker
    hosts = sc.parallelize(range(8), 4).map(lambda _: os.uname().nodename).distinct().collect()
    info["task_hosts"] = sorted(hosts)

    # Delta : écriture, lecture, historique
    p = path("_smoke", "delta_table")
    spark.range(0, 1000).withColumnRenamed("id", "n").write.format("delta").mode("overwrite").save(p)
    info["delta_count"] = spark.read.format("delta").load(p).count()
    info["delta_history_ops"] = [r.operation for r in spark.sql(f"DESCRIBE HISTORY delta.`{p}`").collect()]

    # Metastore : table enregistrée dans un catalogue persistant
    register_table(spark, "smoke.numbers", p)

    # Kafka (lecture batch de quelques messages)
    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribe", "bsky.posts").option("startingOffsets", "earliest")
         .option("endingOffsets", "latest").load().limit(3))
    info["kafka_sample_topics"] = [r.topic for r in k.select("topic").collect()]
    print("SMOKE " + json.dumps(info))
    spark.stop()


def main_read(_args) -> None:
    spark = get_spark("smoke-read")
    n = spark.table("smoke.numbers").count()
    dbs = [r.namespace for r in spark.sql("SHOW DATABASES").collect()]
    print("SMOKE-READ " + json.dumps({"smoke.numbers": n, "databases": dbs}))
    spark.stop()
