"""Verifie que toutes les tables Gold se creent en Delta externe sous /lakehouse/gold."""
from __future__ import annotations

from bluebuzz.gold.tables import GOLD_TABLES, create_all_gold_tables, gold_location


def test_create_all_gold_tables_delta_external(spark, lakehouse):
    created = create_all_gold_tables(spark, db="gold_test", root=str(lakehouse))
    assert len(created) == len(GOLD_TABLES)
    for name in GOLD_TABLES:
        full = f"gold_test.{name}"
        assert spark.catalog.tableExists(full)
        df = spark.table(full)
        assert "text" not in df.columns
        detail = spark.sql(f"DESCRIBE DETAIL {full}").first()
        assert detail["format"] == "delta"
        expected_loc = gold_location(name, root=str(lakehouse))
        assert detail["location"].endswith(expected_loc)
