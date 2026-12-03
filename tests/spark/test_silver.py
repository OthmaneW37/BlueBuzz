"""Silver : parsing, champs dérivés, règles qualité (Spark + GX), pseudonymisation, suppressions."""
import pytest

from bluebuzz.logic import load_logic
from tests.spark.conftest import AUTHOR, CREATED, LIKER, T_US, like_record, msg, post_record

LOGIC_DIR = "/app/conf/silver_logic"


@pytest.fixture
def v1():
    return load_logic("v1", LOGIC_DIR)


# ------------------------------------------------------------------ transformations
def test_posts_derived_fields(bronze_rows):
    from bluebuzz.silver.transform import build_posts
    rec = post_record(
        text="Voir https://ex.com",
        facets=[{"features": [{"$type": "app.bsky.richtext.facet#link", "uri": "https://ex.com"}]},
                {"features": [{"$type": "app.bsky.richtext.facet#mention", "did": "did:plc:m"}]},
                {"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "Python"}]}],
        embed={"$type": "app.bsky.embed.recordWithMedia",
               "record": {"record": {"uri": f"at://{AUTHOR}/app.bsky.feed.post/q1", "cid": "c"}},
               "media": {"$type": "app.bsky.embed.images", "images": []}},
        reply={"root": {"uri": f"at://{AUTHOR}/app.bsky.feed.post/r0", "cid": "c"},
               "parent": {"uri": f"at://{AUTHOR}/app.bsky.feed.post/r1", "cid": "c"}})
    df = build_posts(bronze_rows([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "p1", rec))]))
    r = df.collect()[0]
    assert r.text_length == len("Voir https://ex.com")
    assert r.hashtags == ["python"] and r.mentions_count == 1 and r.links_count == 1
    assert r.has_link and r.has_media and r.is_reply
    assert r.reply_parent_uri_raw.endswith("/r1") and r.reply_root_uri_raw.endswith("/r0")
    assert r.quote_uri_raw.endswith("/q1")
    assert r.created_at.isoformat() == "2026-11-30T15:35:40.387000"
    assert r.event_ts is not None and r.time_us == T_US


def test_posts_null_embed_external_and_no_facets(bronze_rows):
    from bluebuzz.silver.transform import build_posts
    rec = {"$type": "app.bsky.feed.post", "createdAt": CREATED, "text": "x", "langs": ["en"],
           "embed": {"$type": "app.bsky.embed.external", "external": None}}
    r = build_posts(bronze_rows([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "p2", rec))])).collect()[0]
    assert r.hashtags == [] and r.mentions_count == 0 and r.has_link is False and r.has_media is False
    assert r.is_reply is False and r.quote_uri_raw is None


def test_hashtags_dedup_lowercase(bronze_rows):
    from bluebuzz.silver.transform import build_posts
    r = build_posts(bronze_rows([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "p3", post_record()))])).collect()[0]
    assert r.hashtags == ["bluesky"]


def test_like_subject_parsing(bronze_rows):
    from bluebuzz.silver.transform import build_likes
    uri = f"at://{AUTHOR}/app.bsky.feed.post/3n3jpikpka22b"
    r = build_likes(bronze_rows([("bsky.likes", msg(LIKER, "app.bsky.feed.like", "l1", like_record(uri)))])).collect()[0]
    assert r.subject_did_raw == AUTHOR and r.subject_collection == "app.bsky.feed.post"
    assert r.subject_rkey == "3n3jpikpka22b"


def test_delete_target_entity(bronze_rows):
    from bluebuzz.silver.transform import build_deletes
    r = build_deletes(bronze_rows([("bsky.deletes", msg(AUTHOR, "app.bsky.feed.post", "p1", op="delete"))])).collect()[0]
    assert r.target_entity == "posts" and r.record is None


# ------------------------------------------------------------------ qualité
def _checked(bronze_rows, entity, items, logic):
    from bluebuzz.quality.rules import with_checks
    from bluebuzz.silver.transform import BUILDERS
    return with_checks(BUILDERS[entity](bronze_rows(items)), entity, logic.rules)


def test_rules_valid_and_invalid_posts(bronze_rows, v1):
    items = [
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "ok", post_record())),
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "future", post_record(createdAt="2027-06-01T00:00:00Z"))),
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "old", post_record(createdAt="1970-01-01T00:00:00Z"))),
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "badts", post_record(createdAt="hier soir"))),
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "lang", post_record(langs=["fr", "pas une langue!"]))),
        ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "4langs", post_record(langs=["fr", "en", "de", "es"]))),
        ("bsky.posts", msg("not-a-did", "app.bsky.feed.post", "baddid", post_record())),
        ("bsky.posts", "{this is not json"),
    ]
    got = {r.rkey: sorted(r.rejection_reasons) for r in _checked(bronze_rows, "posts", items, v1).collect()}
    assert got["ok"] == []
    assert got["future"] == ["created_at_not_future"]
    assert got["old"] == ["created_at_not_too_old"]
    assert got["badts"] == ["created_at_parseable"]
    assert got["lang"] == ["langs_valid"] and got["4langs"] == ["langs_valid"]
    assert got["baddid"] == ["did_format"]
    assert "json_schema" in got[None] and "did_not_null" in got[None]


def test_rules_subject_uri(bronze_rows, v1):
    items = [("bsky.likes", msg(LIKER, "app.bsky.feed.like", "ok", like_record(f"at://{AUTHOR}/app.bsky.feed.post/x"))),
             ("bsky.likes", msg(LIKER, "app.bsky.feed.like", "bad", like_record("https://not-at-uri"))),
             ("bsky.likes", msg(LIKER, "app.bsky.feed.like", "none", {"$type": "app.bsky.feed.like", "createdAt": CREATED}))]
    got = {r.rkey: sorted(r.rejection_reasons) for r in _checked(bronze_rows, "likes", items, v1).collect()}
    assert got == {"ok": [], "bad": ["subject_uri_format"], "none": ["subject_uri_not_null"]}


def test_v2_backdated_rule(bronze_rows):
    v2 = load_logic("v2", LOGIC_DIR)
    items = [("bsky.likes", msg(LIKER, "app.bsky.feed.like", "old",
                                like_record(f"at://{AUTHOR}/app.bsky.feed.post/x", "2025-01-01T00:00:00Z")))]
    assert _checked(bronze_rows, "likes", items, v2).collect()[0].rejection_reasons == ["created_at_not_backdated"]


def test_gx_counts_match_spark_counts(bronze_rows, v1):
    """GX 1.x sur Spark : unexpected_count de chaque expectation == lignes rejetées par la règle Spark."""
    from bluebuzz.quality.gx_runner import ephemeral_validators
    items = [("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", f"k{i}", post_record())) for i in range(5)]
    items += [("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "future", post_record(createdAt="2027-06-01T00:00:00Z"))),
              ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "lang", post_record(langs=["??"])))]
    df = _checked(bronze_rows, "posts", items, v1).cache()
    spark_counts = {}
    for r in df.collect():
        for reason in r.rejection_reasons:
            spark_counts[reason] = spark_counts.get(reason, 0) + 1
    results = ephemeral_validators(["posts"], v1.rules)["posts"].run(df)
    by_rule = {r["rule"]: r for r in results}
    assert by_rule["created_at_not_future"]["unexpected_count"] == 1
    assert by_rule["langs_valid"]["unexpected_count"] == 1
    assert by_rule["did_not_null"]["unexpected_count"] == 0 and by_rule["did_not_null"]["success"]
    assert by_rule["key_unique"]["success"]
    for rule, n in spark_counts.items():
        assert by_rule[rule]["unexpected_count"] == n, rule


# ------------------------------------------------------------------ pseudonymisation
def test_like_to_post_join_after_pseudonymization(bronze_rows):
    from bluebuzz.silver.transform import build_likes, build_posts, finalize
    posts = finalize(build_posts(bronze_rows([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "p1", post_record()))])),
                     "posts", "v1")
    likes = finalize(build_likes(bronze_rows([
        ("bsky.likes", msg(LIKER, "app.bsky.feed.like", f"l{i}", like_record(f"at://{AUTHOR}/app.bsky.feed.post/p1")))
        for i in range(3)])), "likes", "v1")
    joined = likes.join(posts, likes["subject_uri"] == posts["uri"])
    assert joined.count() == 3
    row = joined.select(posts["did"].alias("author"), likes["subject_did"].alias("sd")).first()
    assert row.author == row.sd and len(row.author) == 64
    dump = " ".join(str(v) for df in (posts, likes) for r in df.collect() for v in r)
    assert "did:plc" not in dump      # aucun DID en clair dans Silver
    # URIs reconstruites en SQL == pseudo_uri() Python (référence)
    from bluebuzz.pseudo import pseudo_uri
    raw = f"at://{AUTHOR}/app.bsky.feed.post/p1"
    assert likes.first().subject_uri == pseudo_uri(raw) == posts.first().uri


# ------------------------------------------------------------------ lot complet + suppressions
def test_batch_processor_and_delete_propagation(spark, bronze_rows, lakehouse):
    from bluebuzz import tables
    from bluebuzz.deletes import propagate
    from bluebuzz.silver.job import SilverBatchProcessor, with_dedup_keys

    logic = load_logic("v1", LOGIC_DIR)
    tables.create_all(spark, logic)
    good = msg(AUTHOR, "app.bsky.feed.post", "p1", post_record())
    items = [("bsky.posts", good), ("bsky.posts", good),                                 # doublon
             ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "p2", post_record())),
             ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "bad", post_record(createdAt="nope"))),
             ("bsky.likes", msg(LIKER, "app.bsky.feed.like", "l1", like_record(f"at://{AUTHOR}/app.bsky.feed.post/p1"))),
             ("bsky.deletes", msg(AUTHOR, "app.bsky.feed.post", "p1", op="delete", time_us=T_US + 10)),
             ("bsky.deletes", msg(LIKER, "app.bsky.feed.like", "l1", op="delete", time_us=T_US + 11))]
    batch = with_dedup_keys(bronze_rows(items))
    proc = SilverBatchProcessor(spark, logic)
    proc(batch, 0)
    proc(batch, 0)        # même batch rejoué (crash simulé) : écritures idempotentes (txnAppId/txnVersion)

    assert spark.table("silver.posts").count() == 2
    assert spark.table("quarantine.posts").count() == 1
    assert spark.table("quarantine.posts").first().rejection_reasons == ["created_at_parseable"]
    assert spark.table("silver.likes").count() == 1 and spark.table("silver.deletes").count() == 2
    b = {r.entity: r for r in spark.table("quality.batches").collect()}
    assert b["posts"].input_rows == 4 and b["posts"].in_batch_duplicates == 1
    assert b["posts"].valid_rows == 2 and b["posts"].quarantined_rows == 1 and b["posts"].gx_success is False
    assert spark.table("quality.gx_results").where("consistent = false").count() == 0

    v_before = spark.sql("DESCRIBE HISTORY silver.posts").agg({"version": "max"}).first()[0]
    res = {(r["layer"], r["entity"]): r for r in propagate(spark, logic)}
    assert res[("silver", "posts")]["rows_deleted"] == 1 and res[("silver", "likes")]["rows_deleted"] == 1
    assert [r.rkey for r in spark.table("silver.posts").collect()] == ["p2"]
    assert spark.table("silver.likes").count() == 0
    res2 = {(r["layer"], r["entity"]): r for r in propagate(spark, logic)}      # idempotent
    assert res2[("silver", "posts")]["rows_deleted"] == 0
    # sans VACUUM, la ligne supprimée reste lisible en time travel
    old = spark.read.format("delta").option("versionAsOf", v_before).load(logic.location("silver", "posts"))
    assert old.where("rkey = 'p1'").count() == 1


# ------------------------------------------------------------------ rattrapage (incident du 03/12)
def _fresh_tables(spark, logic):
    """Le catalogue de test est partagé par la session : on repart de tables vides (sinon
    les txnVersion déjà validés par un test précédent feraient ignorer les écritures)."""
    from bluebuzz import tables
    for db in (logic.target_db, logic.quarantine_db, logic.quality_db):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    tables.create_all(spark, logic)


def _bronze_commit(bronze_rows, items, bronze_ts, first_offset):
    from pyspark.sql import functions as F
    return (bronze_rows(items).withColumn("offset", F.col("offset") - 1000 + first_offset)
            .withColumn("bronze_ts", F.lit(bronze_ts).cast("timestamp")).coalesce(1))


def test_dedup_watermark_survives_catchup_skew(spark, bronze_rows, lakehouse, tmp_path):
    """Pendant un rattrapage, Bronze lit les partitions Kafka à des vitesses inégales :
    un lot peut contenir un événement très en avance en heure d'événement, et le lot
    suivant un événement plus ancien. Le watermark ne doit PAS écarter ce dernier
    (03/12/2026 : 14,9 M lignes écartées quand le watermark portait sur time_us)."""
    from bluebuzz.silver.job import build_query

    logic = load_logic("v1", LOGIC_DIR)
    _fresh_tables(spark, logic)
    src = str(tmp_path / "bronze_src")
    two_hours = 2 * 3600 * 10**6
    commits = [
        ([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "ahead", post_record(), time_us=T_US + two_hours))],
         "2026-12-03 08:00:00"),
        # Spark 3.5 juge les lignes tardives avec le watermark du lot PRÉCÉDENT : il faut
        # un lot intermédiaire pour que le watermark issu de « ahead » s'applique
        ([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "ahead2", post_record(), time_us=T_US + two_hours))],
         "2026-12-03 08:00:30"),
        ([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "behind", post_record()))], "2026-12-03 08:01:00"),
        # doublon Jetstream (reconnexion) de « behind », reçu dans le lot Bronze suivant
        ([("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "behind", post_record()))], "2026-12-03 08:01:30"),
    ]
    for i, (items, ts) in enumerate(commits):
        _bronze_commit(bronze_rows, items, ts, 10 * i).write.format("delta").mode("append").save(src)
    stream = spark.readStream.format("delta").option("maxFilesPerTrigger", 1).load(src)
    q = build_query(spark, stream, logic, str(tmp_path / "cp"), "1 second", available_now=True, run_gx=False)
    q.awaitTermination()
    assert sorted(r.rkey for r in spark.table("silver.posts").collect()) == ["ahead", "ahead2", "behind"]
    dropped = sum(p["stateOperators"][0]["numRowsDroppedByWatermark"] for p in q.recentProgress)
    assert dropped == 0


def test_backfill_fills_only_missing_events(spark, bronze_rows, lakehouse):
    """Backfill : ne retraite que les événements absents de Silver et de la quarantaine,
    sans recréer de doublon, et une relance ne refait rien."""
    from pyspark.sql import functions as F

    from bluebuzz.backfill import BATCH_BASE, run_backfill
    from bluebuzz.silver.job import SilverBatchProcessor, with_dedup_keys

    logic = load_logic("v1", LOGIC_DIR)
    _fresh_tables(spark, logic)
    p1 = msg(AUTHOR, "app.bsky.feed.post", "p1", post_record())
    p2 = msg(AUTHOR, "app.bsky.feed.post", "p2", post_record())
    items = [("bsky.posts", p1),        # offset 1000 : déjà traité par le flux
             ("bsky.posts", p1),        # 1001 : doublon d'une clé présente -> ignoré
             ("bsky.posts", p2),        # 1002 : écarté par le flux -> à retraiter
             ("bsky.posts", p2),        # 1003 : son doublon -> une seule ligne
             ("bsky.posts", msg(AUTHOR, "app.bsky.feed.post", "bad", post_record(createdAt="nope"))),
             ("bsky.likes", msg(LIKER, "app.bsky.feed.like", "l1",
                                like_record(f"at://{AUTHOR}/app.bsky.feed.post/p1")))]
    bronze = bronze_rows(items).withColumn("bronze_ts", F.lit("2026-12-03 08:00:10").cast("timestamp"))
    SilverBatchProcessor(spark, logic, run_gx=False)(with_dedup_keys(bronze.where("offset = 1000")), 0)

    win = ("2026-12-03T08:00:00Z", "2026-12-03T09:00:00Z")
    plan = run_backfill(spark, logic, bronze, *win, run_gx=False, dry_run=True)
    assert plan["window_rows"] == 6 and plan["present_rows"] == 1 and plan["to_process"] == 3
    assert spark.table("silver.posts").count() == 1                 # dry-run : rien d'écrit
    out = run_backfill(spark, logic, bronze, *win, run_gx=False)
    assert out["to_process_by_topic"] == {"bsky.posts": 2, "bsky.likes": 1}
    assert sorted(r.rkey for r in spark.table("silver.posts").collect()) == ["p1", "p2"]
    assert [r.rkey for r in spark.table("quarantine.posts").collect()] == ["bad"]
    assert spark.table("silver.likes").count() == 1
    assert spark.table("quality.batches").where(f"batch_id >= {BATCH_BASE}").count() == 2   # posts + likes
    again = run_backfill(spark, logic, bronze, *win, run_gx=False)   # relance : rien à refaire
    assert again["to_process"] == 0 and spark.table("silver.posts").count() == 2
