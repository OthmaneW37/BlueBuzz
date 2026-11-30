"""Chargement de la logique Silver versionnée (conf/silver_logic/<version>.yaml)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field

import yaml

from bluebuzz.config import LAKEHOUSE

CONF_DIR = os.environ.get("SILVER_LOGIC_DIR", "/app/conf/silver_logic")


@dataclass(frozen=True)
class Logic:
    version: str
    target_db: str
    quarantine_db: str
    quality_db: str
    storage_prefix: str
    dedup_watermark: str
    rules: dict = field(default_factory=dict)
    filters: dict = field(default_factory=dict)

    def location(self, layer: str, name: str) -> str:
        return f"{LAKEHOUSE.rstrip('/')}/{self.storage_prefix}{layer}/{name}"

    def table(self, layer: str, name: str) -> str:
        db = {"silver": self.target_db, "quarantine": self.quarantine_db,
              "quality": self.quality_db}[layer]
        return f"{db}.{name}"


def load_logic(version: str = None, conf_dir: str = None) -> Logic:
    version = version or os.environ.get("LOGIC_VERSION", "v1")
    p = os.path.join(conf_dir or CONF_DIR, f"{version}.yaml")
    with open(p, encoding="utf-8") as f:
        d = yaml.safe_load(f)
    return Logic(version=d["version"], target_db=d["target_db"], quarantine_db=d["quarantine_db"],
                 quality_db=d["quality_db"], storage_prefix=d.get("storage_prefix") or "",
                 dedup_watermark=d.get("dedup_watermark", "15 minutes"),
                 rules=d.get("rules") or {}, filters=d.get("filters") or {})
