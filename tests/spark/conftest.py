"""Fixtures Spark (exécutées dans le conteneur spark-master : `bin/test-spark`)."""
import json
import os

import pytest

pyspark = pytest.importorskip("pyspark")

T_US = 1796052941380773            # 2026-11-30T15:35:41Z
CREATED = "2026-11-30T15:35:40.387Z"
AUTHOR = "did:plc:vchsspukj2hrq75nv5rsah5i"
LIKER = "did:plc:wnfxpfneemlgorc4nqdjynrg"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    wh = tmp_path_factory.mktemp("warehouse")
    os.environ.setdefault("PSEUDO_HMAC_KEY", "test-key-0123456789")
    s = (SparkSession.builder.master("local[2]").appName("bluebuzz-tests")
         .config("spark.sql.catalogImplementation", "in-memory")      # pas de metastore en test
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.warehouse.dir", str(wh))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def lakehouse(tmp_path, monkeypatch):
    """Racine de lakehouse temporaire."""
    import bluebuzz.config as cfg
    import bluebuzz.logic as lg
    monkeypatch.setattr(cfg, "LAKEHOUSE", str(tmp_path))
    monkeypatch.setattr(lg, "LAKEHOUSE", str(tmp_path))
    return tmp_path


def msg(did, collection, rkey, record=None, op="create", time_us=T_US, rev="3n3k2oswgqs2y"):
    commit = {"rev": rev, "operation": op, "collection": collection, "rkey": rkey}
    if op != "delete":
        commit["record"] = record
        commit["cid"] = "bafyreitest"
    return json.dumps({"did": did, "time_us": time_us, "kind": "commit", "commit": commit,
                       "_ingest_ts": time_us / 1e6 + 2, "_source": "test"})


def post_record(**kw):
    r = {"$type": "app.bsky.feed.post", "createdAt": CREATED, "text": "Bonjour #BlueSky #bluesky",
         "langs": ["fr"],
         "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "BlueSky"}]},
                    {"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "bluesky"}]}]}
    r.update(kw)
    return r


def like_record(subject_uri, created=CREATED):
    return {"$type": "app.bsky.feed.like", "createdAt": created,
            "subject": {"uri": subject_uri, "cid": "bafyreisubject"}}


@pytest.fixture
def bronze_rows(spark):
    """Construit un DataFrame au format Bronze à partir d'une liste (topic, value)."""
    from pyspark.sql import functions as F

    def _make(items):
        rows = [(t, i % 3, 1000 + i, v) for i, (t, v) in enumerate(items)]
        df = spark.createDataFrame(rows, "topic STRING, partition INT, offset BIGINT, value STRING")
        return (df.withColumn("key", F.get_json_object("value", "$.did"))
                  .withColumn("kafka_timestamp", F.current_timestamp())
                  .withColumn("ingest_ts", F.coalesce(
                      F.timestamp_seconds(F.get_json_object("value", "$._ingest_ts").cast("double")),
                      F.current_timestamp()))
                  .withColumn("source", F.lit("test"))
                  .withColumn("bronze_ts", F.current_timestamp())
                  .withColumn("ingest_date", F.to_date("ingest_ts")))
    return _make
