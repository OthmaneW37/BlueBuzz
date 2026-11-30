"""Exécute des requêtes Spark SQL sur le catalogue (inspection, démo, vérifications).

    SPARK_MODE=local bin/job sql "SELECT count(*) FROM silver.posts" ["requête 2" …]

Astuce : en mode local (``SPARK_MODE=local``) la requête ne consomme pas de
ressources du worker (utile quand les jobs de streaming tournent).
"""
from __future__ import annotations

from bluebuzz.spark import get_spark


def main(argv) -> None:
    import argparse
    ap = argparse.ArgumentParser(prog="bin/job sql")
    ap.add_argument("queries", nargs="+")
    ap.add_argument("-n", type=int, default=50, help="lignes affichées")
    args = ap.parse_args(argv)
    spark = get_spark("sql")
    for q in args.queries:
        print(f"-- {q}")
        spark.sql(q).show(args.n, truncate=False)
    spark.stop()
