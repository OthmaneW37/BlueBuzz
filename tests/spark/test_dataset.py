"""Jeu de données transmissible : export (fenêtre + échantillon par compte) puis import."""
import hashlib
import json
import os
import tarfile

import pytest

from bluebuzz.logic import load_logic
from tests.spark.conftest import LIKER, T_US, like_record, msg, post_record

LOGIC_DIR = "/app/conf/silver_logic"
HOUR = 3600 * 10**6
SILVER = ["silver.posts", "silver.likes", "silver.reposts", "silver.follows", "silver.deletes"]


@pytest.fixture
def clean_catalog(spark):
    """Le catalogue de test est partagé : ne pas laisser de tables silver.* pointant vers
    les répertoires de ce test aux tests suivants (create_all les réutiliserait)."""
    yield
    for db in ("silver", "quarantine", "quality"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    # ~40 tables Delta créées par ce test : libérer les journaux mis en cache par le driver
    # (bin/test-spark limite le driver à 512 Mo ; sans cela les tests suivants manquent de heap)
    spark.catalog.clearCache()
    spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
    spark._jvm.System.gc()


def _py_bucket(x: str) -> int:
    """Référence Python de dataset.bucket (60 premiers bits du SHA-256 hexadécimal)."""
    return int(hashlib.sha256(x.encode("utf-8")).hexdigest()[:15], 16) % 10_000


def _silver(spark, bronze_rows, logic):
    from bluebuzz import tables
    from bluebuzz.silver.job import SilverBatchProcessor, with_dedup_keys
    for db in (logic.target_db, logic.quarantine_db, logic.quality_db):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    tables.create_all(spark, logic)
    authors = [f"did:plc:author{i:03d}" for i in range(40)]
    items = []
    for a in authors:
        post = f"at://{a}/app.bsky.feed.post/p"
        items += [("bsky.posts", msg(a, "app.bsky.feed.post", "p", post_record())),
                  ("bsky.likes", msg(LIKER, "app.bsky.feed.like", f"l{a[-3:]}", like_record(post))),
                  ("bsky.follows", msg(LIKER, "app.bsky.graph.follow", f"f{a[-3:]}",
                                       {"$type": "app.bsky.graph.follow", "subject": a,
                                        "createdAt": "2026-11-30T15:35:40.387Z"})),
                  # suppression du like par LIKER : gardée si le like est exporté
                  ("bsky.deletes", msg(LIKER, "app.bsky.feed.like", f"l{a[-3:]}", op="delete",
                                       time_us=T_US + 5))]
    # hors fenêtre (2 h plus tard) : jamais exporté
    items.append(("bsky.posts", msg(authors[0], "app.bsky.feed.post", "late", post_record(),
                                    time_us=T_US + 2 * HOUR)))
    items.append(("bsky.posts", msg(authors[0], "app.bsky.feed.post", "bad", post_record(createdAt="nope"))))
    SilverBatchProcessor(spark, logic, run_gx=False)(with_dedup_keys(bronze_rows(items)), 0)


def test_bucket_matches_python_reference(spark):
    from bluebuzz.dataset import bucket
    vals = [f"v{i}" for i in range(50)] + ["a" * 64]
    df = spark.createDataFrame([(v,) for v in vals], "v STRING")
    got = {r.v: r.b for r in df.select("v", bucket(df.v).alias("b")).collect()}
    assert got == {v: _py_bucket(v) for v in vals}


def test_export_then_import_into_fresh_lakehouse(spark, bronze_rows, lakehouse, tmp_path, monkeypatch,
                                                 clean_catalog):
    import bluebuzz.config as cfg
    import bluebuzz.logic as lg
    from bluebuzz.dataset import export_dataset, import_dataset

    logic = load_logic("v1", LOGIC_DIR)
    _silver(spark, bronze_rows, logic)
    posts = spark.table("silver.posts").collect()
    assert len(posts) == 41 and spark.table("silver.likes").count() == 40
    sampled = {r.did for r in posts if _py_bucket(r.did) < 5000}
    assert 5 < len(sampled) < 35                                     # échantillon non trivial
    liker_in = _py_bucket(spark.table("silver.likes").first().did) < 5000
    bad_did = spark.table("quarantine.posts").first().did

    out = str(tmp_path / "datasets")
    rep = export_dataset(spark, logic, "jeu", "2026-11-30T15:00:00Z", "2026-11-30T16:00:00Z", 50.0,
                         out_dir=out)
    rows = rep["rows"]
    # posts : ceux des auteurs retenus, dans la fenêtre (pas « late »)
    assert rows["silver.posts"] == len(sampled)
    # likes / follows : tous ceux REÇUS par les auteurs retenus (engagement complet)
    assert rows["silver.likes"] == len(sampled) and rows["silver.follows"] == len(sampled)
    # deletes : ceux de LIKER s'il est retenu, sinon ceux qui visent un like exporté
    assert rows["silver.deletes"] == (40 if liker_in else len(sampled))
    assert rows["quarantine.posts"] == (1 if bad_did in sampled else 0)
    assert rows["quality.batches"] == spark.table("quality.batches").count()
    assert not os.path.exists(os.path.join(str(lakehouse), "export", "jeu"))   # temporaire supprimé
    with open(os.path.join(out, "jeu.manifest.json"), encoding="utf-8") as f:
        man = json.load(f)
    assert man["sample_pct"] == 50.0 and man["window"]["from"] == "2026-11-30T15:00:00+00:00"
    assert {t["table"]: t["path"] for t in man["tables"]}["silver.posts"] == "silver/posts"
    with tarfile.open(rep["archive"]) as tf:
        assert not any("bronze" in n for n in tf.getnames())
    exported_posts = sorted((r.did, r.rkey) for r in posts if r.did in sampled and r.rkey == "p")
    with pytest.raises(FileExistsError):                             # jamais d'écrasement
        export_dataset(spark, logic, "jeu", pct=50.0, out_dir=out)

    # PC du coéquipier : lakehouse vide, catalogue vide
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    monkeypatch.setattr(cfg, "LAKEHOUSE", str(fresh))
    monkeypatch.setattr(lg, "LAKEHOUSE", str(fresh))
    for db in ("silver", "quarantine", "quality"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    got = import_dataset(spark, rep["archive"])
    assert got["rows"] == rows and got["same_hmac_key"] is True
    assert os.listdir(fresh / "import_staging") == []               # extraction nettoyée
    assert sorted((r.did, r.rkey) for r in spark.table("silver.posts").collect()) == exported_posts
    detail = spark.sql("DESCRIBE DETAIL silver.posts").first()
    assert detail.location.endswith(str(fresh / "silver" / "posts"))
    assert detail.partitionColumns == ["event_date"]
    lk, ps = spark.table("silver.likes"), spark.table("silver.posts")
    assert lk.join(ps, lk.subject_uri == ps.uri).count() == len(sampled)      # jointure intacte

    # Un manifeste incorrect doit etre signale sans modifier le jeu importe.
    from bluebuzz.verify_dataset import verify
    wrong = dict(man, tables=[dict(t, rows=t["rows"] + 1)
                             if t["table"] == "silver.posts" else t for t in man["tables"]])
    check = verify(spark, wrong)
    assert check["success"] is False
    assert check["errors"] == ["silver.posts: effectif different du manifeste"]
    assert check["joins"]["likes"]["author_mismatches"] == 0
    assert spark.table("silver.posts").count() == len(exported_posts)

    # le volet suivant ré-exporte au même pourcentage : rien ne change (même bucket)
    again = export_dataset(spark, logic, "jeu-bis", pct=50.0, out_dir=out)
    assert {t: again["rows"][t] for t in SILVER} == {t: rows[t] for t in SILVER}

    # un second import ne remplace jamais des données
    with pytest.raises(FileExistsError):
        import_dataset(spark, rep["archive"])
    assert spark.table("silver.posts").count() == len(exported_posts)
