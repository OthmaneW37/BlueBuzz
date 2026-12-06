"""Jeu de données transmissible entre volets : export / import d'un lakehouse réduit.

But : qu'un coéquipier (volet 2, puis volet 3) reparte des tables déjà calculées, sans
relancer l'ingestion Jetstream → Kafka → Bronze → Silver.

    # volet 1 : fenêtre de 12 h de Silver, 10 % des comptes
    bin/job dataset-export --name bluebuzz-silver-12h \\
        --from 2026-12-02T03:00:00Z --until 2026-12-02T15:00:00Z --sample-pct 10
    # volet 2 : tout ce qui a été importé + ses tables Gold, sans nouveau filtre
    bin/job dataset-export --name bluebuzz-volet2 --include 'gold.*'
    # chez le destinataire (archive copiée dans data/datasets/)
    bin/job dataset-import data/datasets/bluebuzz-silver-12h.tar.gz

Export
------
* ``silver.*`` : lignes dont ``event_ts`` est dans [from, until[ (si une fenêtre est donnée),
  échantillonnées **par compte** sur le DID déjà pseudonymisé :
  ``bucket(x) = conv(substr(sha2(x, 256), 1, 15), 16, 10) % 10000 < pct × 100`` avec
  - posts : ``did`` (l'auteur : tous ses posts) ;
  - likes / reposts : ``subject_did`` (l'auteur de l'objet visé : tous les likes et
    reposts reçus par un compte retenu, donc compteurs d'engagement complets) ;
  - follows : ``subject_did`` (le compte suivi : tous ses abonnés) ;
  - deletes : ``did`` retenu, ou ``uri`` d'un enregistrement exporté.
  Le pseudonyme étant une fonction fixe du DID, c'est le même principe que
  ``SAMPLE_PCT`` du producteur (ingestion/routing.py), mais pas les mêmes comptes : le
  producteur hache le DID en clair, ici on hache le pseudonyme. Ré-exporter un jeu déjà
  échantillonné avec le même pourcentage ne change rien (même bucket).
* ``quarantine.*`` : même fenêtre (sur ``coalesce(event_ts, ingest_ts)``), échantillon sur
  ``did`` (lignes sans DID conservées).
* ``quality.*`` : copiées en entier (métriques par micro-lot du flux complet, petites).
* ``--include db.table`` / ``'db.*'`` : tables copiées en entier (Gold du volet 2…).
* Bronze n'est **jamais** exporté : il contient les DID en clair.

Chaque table est réécrite comme une **nouvelle** table Delta (une seule version, pas
d'historique : les lignes supprimées par ``propagate-deletes`` ne sont pas récupérables
par time travel), sous ``/lakehouse/export/<nom>/<chemin d'origine>``, puis l'ensemble est
archivé dans ``<out>/<nom>.tar.gz`` (défaut : ``/app/data/datasets``, ignoré par Git) avec
``manifest.json`` (fenêtre, pourcentage, lignes par table, commit Git, empreinte de clé).
Le répertoire intermédiaire est supprimé ensuite.

Import
------
Extrait l'archive dans ``/lakehouse/import_staging/<nom>``, vérifie qu'aucune table cible
n'existe déjà (sauf table vide avec ``--replace-empty``), déplace chaque table à son chemin
d'origine (``/lakehouse/silver/posts``…) et l'enregistre dans le metastore. Les noms de
tables (``silver.posts``…) sont donc ceux de la chaîne normale : le code aval ne change pas.

Clé HMAC : le manifeste contient ``key_check`` = HMAC(clé, constante) tronqué, qui ne
révèle pas la clé. À l'import, il est comparé à la clé locale si elle est définie. Une
clé différente n'empêche pas de travailler sur le jeu importé ; elle interdit seulement
d'y ajouter des données ingérées localement (les pseudonymes ne correspondraient pas).
"""
from __future__ import annotations

import argparse
import fnmatch
import hashlib
import hmac
import json
import logging
import os
import shutil
import tarfile
import tempfile
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bluebuzz import config
from bluebuzz.config import ENTITIES
from bluebuzz.logic import Logic, load_logic
from bluebuzz.spark import get_spark, register_table

FORMAT = "bluebuzz-dataset/1"
MANIFEST = "manifest.json"
DEFAULT_OUT = "/app/data/datasets"
KEY_CHECK_MSG = b"bluebuzz-dataset-key-check"
QUALITY_TABLES = ["batches", "rejections", "gx_results", "table_validations", "delete_propagation"]
log = logging.getLogger("bluebuzz.dataset")


# ------------------------------------------------------------------ utilitaires
def bucket(col) -> F.Column:
    """0..9999, stable pour une valeur donnée (60 premiers bits du SHA-256 hexadécimal)."""
    return F.conv(F.substring(F.sha2(col, 256), 1, 15), 16, 10).cast("bigint") % 10_000


def in_sample(col, pct: float) -> F.Column:
    if pct >= 100:
        return F.lit(True)
    return col.isNotNull() & (bucket(col) < F.lit(int(round(pct * 100))))


def _ts(iso: str) -> datetime:
    d = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _window(ts_col, start: datetime | None, until: datetime | None) -> F.Column:
    """Filtre [start, until[ sur un timestamp, plus event_date pour l'élagage des partitions."""
    def us(d: datetime):            # littéral indépendant du fuseau du driver
        return F.timestamp_micros(F.lit(int(d.timestamp() * 1_000_000)))
    cond = F.lit(True)
    if start is not None:
        cond = cond & (ts_col >= us(start)) & (F.col("event_date") >= F.lit(start.date()))
    if until is not None:
        cond = cond & (ts_col < us(until)) & (F.col("event_date") <= F.lit(until.date()))
    return cond


def key_check() -> str | None:
    k = os.environ.get("PSEUDO_HMAC_KEY", "")
    if not k or k == "change-me":
        return None
    return hmac.new(k.encode("utf-8"), KEY_CHECK_MSG, hashlib.sha256).hexdigest()[:16]


def git_commit(repo: str = "/app") -> str | None:
    """Commit courant lu dans .git (git n'est pas installé dans l'image Spark)."""
    try:
        with open(os.path.join(repo, ".git", "HEAD"), encoding="utf-8") as f:
            head = f.read().strip()
        if not head.startswith("ref: "):
            return head
        ref = head[5:]
        p = os.path.join(repo, ".git", *ref.split("/"))
        if os.path.exists(p):
            with open(p, encoding="utf-8") as f:
                return f.read().strip()
        with open(os.path.join(repo, ".git", "packed-refs"), encoding="utf-8") as f:
            for line in f:
                if line.rstrip().endswith(" " + ref):
                    return line.split()[0]
    except OSError:
        pass
    return None


def _rel(location: str) -> str:
    """Chemin d'une table relatif à la racine du lakehouse (silver/posts…)."""
    loc = location.replace("file:", "").rstrip("/")
    root = config.LAKEHOUSE.rstrip("/")
    while loc.startswith("//"):
        loc = loc[1:]
    if not loc.startswith(root + "/"):
        raise ValueError(f"table hors du lakehouse ({root}) : {location}")
    return loc[len(root) + 1:]


def _detail(spark: SparkSession, table: str):
    return spark.sql(f"DESCRIBE DETAIL {table}").select("location", "partitionColumns").first()


def _exists(spark: SparkSession, table: str) -> bool:
    db, name = table.split(".", 1)
    return spark.catalog.databaseExists(db) and spark.catalog.tableExists(name, db)


def _expand(spark: SparkSession, patterns: list[str]) -> list[str]:
    out = []
    for p in patterns:
        db, name = p.split(".", 1)
        if not spark.catalog.databaseExists(db):
            raise ValueError(f"base inconnue : {db}")
        names = [t.name for t in spark.catalog.listTables(db)] if any(c in name for c in "*?[") else [name]
        hits = [f"{db}.{n}" for n in names if fnmatch.fnmatch(n, name)]
        if not hits:
            raise ValueError(f"aucune table ne correspond à {p}")
        out += [h for h in hits if h not in out]
    return out


# ------------------------------------------------------------------ sélection
def select_tables(spark: SparkSession, logic: Logic, start: datetime | None, until: datetime | None,
                  pct: float, with_quality: bool = True, include: list[str] | None = None
                  ) -> dict[str, DataFrame]:
    """Tables à exporter (nom complet -> DataFrame filtré), dans l'ordre d'écriture."""
    sel: dict[str, DataFrame] = {}
    silver = {e: spark.table(logic.table("silver", e)) for e in ENTITIES
              if _exists(spark, logic.table("silver", e))}
    for e, df in silver.items():
        if e == "deletes":
            continue
        df = df.where(_window(F.col("event_ts"), start, until))
        col = "did" if e == "posts" else "subject_did"
        sel[logic.table("silver", e)] = df.where(in_sample(F.col(col), pct))
    if "deletes" in silver:
        dels = silver["deletes"].where(_window(F.col("event_ts"), start, until))
        if pct < 100:
            uris = None
            for t, df in sel.items():
                u = df.select("uri")
                uris = u if uris is None else uris.unionByName(u)
            kept = dels.where(in_sample(F.col("did"), pct))
            if uris is not None:
                by_uri = dels.join(uris.distinct(), "uri", "left_semi").where(~in_sample(F.col("did"), pct))
                kept = kept.unionByName(by_uri)
            dels = kept
        sel[logic.table("silver", "deletes")] = dels
    for e in ENTITIES:
        t = logic.table("quarantine", e)
        if _exists(spark, t):
            q = spark.table(t).where(_window(F.coalesce("event_ts", "ingest_ts"), start, until))
            sel[t] = q.where(F.col("did").isNull() | in_sample(F.col("did"), pct))
    if with_quality:
        for name in QUALITY_TABLES:
            t = logic.table("quality", name)
            if _exists(spark, t):
                sel[t] = spark.table(t)
    for t in _expand(spark, include or []):
        sel[t] = spark.table(t)
    return sel


# ------------------------------------------------------------------ export
def export_dataset(spark: SparkSession, logic: Logic, name: str, start: str | None = None,
                   until: str | None = None, pct: float = 100.0, with_quality: bool = True,
                   include: list[str] | None = None, out_dir: str = DEFAULT_OUT) -> dict:
    t0 = time.time()
    s, u = (_ts(start) if start else None), (_ts(until) if until else None)
    if s and u and s >= u:
        raise ValueError("--from doit précéder --until")
    if not 0 < pct <= 100:
        raise ValueError("--sample-pct doit être dans ]0, 100]")
    stage = config.path("export", name)
    archive = os.path.join(out_dir, f"{name}.tar.gz")
    for p in (stage, archive):
        if os.path.exists(p):
            raise FileExistsError(f"{p} existe déjà : choisir un autre --name")

    tables = []
    for table, df in select_tables(spark, logic, s, u, pct, with_quality, include).items():
        d = _detail(spark, table)
        rel = _rel(d.location)
        parts = list(d.partitionColumns)
        df = df.repartition(*parts) if parts else df.coalesce(1)   # un fichier par partition
        w = df.write.format("delta").mode("errorifexists")
        (w.partitionBy(*parts) if parts else w).save(os.path.join(stage, rel))
        rows = spark.read.format("delta").load(os.path.join(stage, rel)).count()
        tables.append({"table": table, "path": rel, "partition_columns": parts, "rows": rows})
        log.info("export %s : %d lignes -> %s", table, rows, rel)

    manifest = {
        "format": FORMAT, "name": name,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "git_commit": git_commit(),
        "logic_version": logic.version,
        "window": {"column": "event_ts", "from": s.isoformat() if s else None,
                   "until": u.isoformat() if u else None},
        "sample_pct": pct,
        "sampling": "bucket(sha2(DID pseudonymisé)) : posts.did, likes/reposts/follows.subject_did, "
                    "deletes.did ou uri exportée, quarantine.did",
        "key_check": key_check(),
        "tables": tables,
    }
    with open(os.path.join(stage, MANIFEST), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    os.makedirs(out_dir, exist_ok=True)
    tmp = archive + ".part"
    with tarfile.open(tmp, "w:gz", compresslevel=1) as tf:     # Parquet déjà compressé
        tf.add(stage, arcname=name)
    os.replace(tmp, archive)
    with open(os.path.join(out_dir, f"{name}.manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    shutil.rmtree(stage)
    return {"archive": archive, "archive_bytes": os.path.getsize(archive),
            "rows": {t["table"]: t["rows"] for t in tables}, "duration_s": round(time.time() - t0, 1)}


# ------------------------------------------------------------------ import
def _safe_extract(tf: tarfile.TarFile, dest: str) -> None:
    root = os.path.realpath(dest)
    for m in tf.getmembers():
        target = os.path.realpath(os.path.join(dest, m.name))
        if not (m.isfile() or m.isdir()) or not (target == root or target.startswith(root + os.sep)):
            raise ValueError(f"entrée d'archive refusée : {m.name}")
    if hasattr(tarfile, "data_filter"):
        tf.extractall(dest, filter="data")
    else:                                                       # pragma: no cover
        tf.extractall(dest)


def _is_empty_delta(spark: SparkSession, path: str) -> bool:
    try:
        return spark.read.format("delta").load(path).limit(1).count() == 0
    except Exception:   # noqa: BLE001 - pas une table Delta lisible
        return False


def import_dataset(spark: SparkSession, archive: str, replace_empty: bool = False) -> dict:
    t0 = time.time()
    os.makedirs(config.path("import_staging"), exist_ok=True)
    stage_root = tempfile.mkdtemp(prefix="import-", dir=config.path("import_staging"))
    try:
        with tarfile.open(archive, "r:*") as tf:
            _safe_extract(tf, stage_root)
        (name,) = os.listdir(stage_root)
        stage = os.path.join(stage_root, name)
        with open(os.path.join(stage, MANIFEST), encoding="utf-8") as f:
            manifest = json.load(f)
        if manifest.get("format") != FORMAT:
            raise ValueError(f"format inconnu : {manifest.get('format')}")

        # 1. vérifications AVANT de déplacer quoi que ce soit
        to_drop = []
        for t in manifest["tables"]:
            target = config.path(t["path"])
            registered = _exists(spark, t["table"])
            occupied = os.path.exists(target) and os.listdir(target)
            if registered or occupied:
                empty = _is_empty_delta(spark, target) if occupied else True
                if not (replace_empty and empty):
                    raise FileExistsError(
                        f"{t['table']} existe déjà ({target}) : l'import ne remplace pas des données. "
                        + ("Elle est vide : relancer avec --replace-empty." if empty else
                           "Importer dans un lakehouse neuf (volume bluebuzz_lakehouse vide)."))
                to_drop.append((t["table"], target if occupied else None))

        # 2. remplacement des tables vides (seulement avec --replace-empty)
        for table, target in to_drop:
            spark.sql(f"DROP TABLE IF EXISTS {table}")
            if target:
                shutil.rmtree(target)

        # 3. déplacement et enregistrement dans le metastore
        rows = {}
        for t in manifest["tables"]:
            target = config.path(t["path"])
            os.makedirs(os.path.dirname(target), exist_ok=True)
            if os.path.exists(target):
                os.rmdir(target)                                # répertoire vide
            shutil.move(os.path.join(stage, t["path"]), target)
            register_table(spark, t["table"], target)
            n = spark.table(t["table"]).count()
            if n != t["rows"]:
                raise RuntimeError(f"{t['table']} : {n} lignes importées, {t['rows']} attendues")
            rows[t["table"]] = n
            log.info("import %s : %d lignes", t["table"], n)
    finally:
        shutil.rmtree(stage_root, ignore_errors=True)
    local = key_check()
    return {"name": manifest["name"], "window": manifest["window"], "sample_pct": manifest["sample_pct"],
            "git_commit": manifest.get("git_commit"), "rows": rows,
            "same_hmac_key": None if local is None or manifest.get("key_check") is None
            else local == manifest["key_check"],
            "duration_s": round(time.time() - t0, 1)}


# ------------------------------------------------------------------ CLI
def main_export(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job dataset-export")
    ap.add_argument("--name", required=True, help="nom de l'archive (<out>/<nom>.tar.gz)")
    ap.add_argument("--from", dest="start", help="début ISO 8601 sur event_ts (inclus)")
    ap.add_argument("--until", help="fin ISO 8601 sur event_ts (exclue)")
    ap.add_argument("--sample-pct", type=float, default=100.0, help="pourcentage de comptes (défaut 100)")
    ap.add_argument("--version", default=None, help="logique Silver (défaut v1)")
    ap.add_argument("--include", nargs="*", default=[], help="tables copiées en entier (db.t ou 'db.*')")
    ap.add_argument("--no-quality", action="store_true", help="sans les tables quality.*")
    ap.add_argument("--out", default=DEFAULT_OUT, help=f"répertoire de sortie (défaut {DEFAULT_OUT})")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    logic = load_logic(a.version)
    spark = get_spark("dataset-export")
    rep = export_dataset(spark, logic, a.name, a.start, a.until, a.sample_pct,
                         with_quality=not a.no_quality, include=a.include, out_dir=a.out)
    print("DATASET-EXPORT " + json.dumps(rep, ensure_ascii=False))
    spark.stop()


def main_import(argv) -> None:
    ap = argparse.ArgumentParser(prog="bin/job dataset-import")
    ap.add_argument("archive", help="chemin de l'archive .tar.gz (ex. data/datasets/<nom>.tar.gz)")
    ap.add_argument("--replace-empty", action="store_true",
                    help="remplace les tables cibles qui existent mais sont VIDES")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    spark = get_spark("dataset-import")
    rep = import_dataset(spark, os.path.abspath(a.archive), replace_empty=a.replace_empty)
    print("DATASET-IMPORT " + json.dumps(rep, ensure_ascii=False))
    if rep["same_hmac_key"] is False:
        print("ATTENTION : PSEUDO_HMAC_KEY locale différente de celle de l'export. Le jeu importé "
              "est utilisable tel quel, mais ne pas y ajouter de données ingérées localement.")
    spark.stop()
