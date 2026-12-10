"""Tests unitaires (hors Spark) des schemas et conventions des tables Gold."""
from __future__ import annotations

import re

import pytest

from bluebuzz.gold.tables import GOLD_DB, GOLD_TABLES, gold_location, gold_table


def test_gold_tables_locations_under_lakehouse():
    for name in GOLD_TABLES:
        assert gold_table(name) == f"{GOLD_DB}.{name}"
        assert gold_location(name) == f"/lakehouse/gold/{name}"
        assert gold_location(name, root="/tmp/lh/") == f"/tmp/lh/gold/{name}"


def test_gold_ddl_has_no_raw_text_column():
    for name, spec in GOLD_TABLES.items():
        ddl = spec["ddl"]
        # Minimisation RGPD : aucune colonne 'text' (texte brut du post) dans Gold.
        # On autorise 'text_length', mais pas une colonne nommee 'text'.
        assert not re.search(r"(?:^|,)\s*text\s+STRING\b", ddl, flags=re.IGNORECASE), (
            f"La table gold.{name} ne doit pas contenir de colonne text brute (RGPD)"
        )


def test_unknown_gold_table_raises():
    with pytest.raises(ValueError):
        gold_table("inconnue")
    with pytest.raises(ValueError):
        gold_location("inconnue")
