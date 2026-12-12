"""Point d'entrée unique des jobs Spark du volet 1 (appelé par bin/job).

    bin/job pipeline            [--version v1]                                Bronze + Silver, une seule appli (recommandé)
    bin/job bronze              [--trigger "30 seconds"] [--available-now]   Kafka -> bronze.events
    bin/job bronze-check                                                      Bronze vs Kafka : ni perte ni doublon
    bin/job silver              [--version v1] [--available-now]              Bronze -> silver.* (+ GX, quarantaine)
    bin/job propagate-deletes   [--version v1]                                silver.deletes -> retrait Silver
    bin/job validate-silver     [--version v1] [--date YYYY-MM-DD]            validation GX batch + Data Docs
    bin/job optimize            [--version v1] [--tables …]                   OPTIMIZE / Z-ORDER
    bin/job replay              --version v2 --from <earliest|ISO>            rejeu Kafka (Kappa)
    bin/job compare             --a v1 --b v2                                 comparaison de deux logiques
    bin/job reconcile           [--version v1] [--json]                       Kafka ≈ Bronze ≈ Silver + quarantaine + doublons
    bin/job backfill            --bronze-from ISO --bronze-until ISO [--dry-run]  retraite les événements Bronze absents de Silver
    bin/job dataset-export      --name N [--from ISO --until ISO] [--sample-pct 10] [--include 'gold.*']  jeu transmissible
    bin/job dataset-import      data/datasets/N.tar.gz [--replace-empty]     import du jeu dans un lakehouse neuf
    bin/job verify-dataset      data/datasets/N.tar.gz [--output JSON]       controle en lecture seule du jeu importe
    bin/job gold-engagement     [--window-start ISO --window-end ISO]        table gold.post_engagement + label H+1
    bin/job gold-features       [--output JSON]                              table gold.ml_features (<= T+10, sans texte)
    bin/job gold-cube           [--min-hashtag-count 2] [--output JSON]      gold.fact_activity + cube CUBE/ROLLUP
    bin/job ml-train            [--output JSON]                              entrainement MLlib temporel + registre MLflow
    bin/job gold-predict        [--available-now] [--clock dataset|wall]     scoring Structured Streaming -> gold.predictions
    bin/job volumetry         [--from ISO] [--to ISO]                       volumétrie par heure d'événement (Bronze)
    bin/job sql "<requête>" […]                                             requêtes Spark SQL (SPARK_MODE=local conseillé)
    bin/job smoke | smoke-read                                                tests de fumée de l'installation
"""
from __future__ import annotations

import argparse
import importlib
import sys

sys.path.insert(0, "/app")

COMMANDS = {
    "bronze": ("bluebuzz.bronze", "main"),
    "bronze-check": ("bluebuzz.bronze", "check"),
    "pipeline": ("bluebuzz.pipeline", "main"),
    "silver": ("bluebuzz.silver.job", "main"),
    "propagate-deletes": ("bluebuzz.deletes", "main"),
    "validate-silver": ("bluebuzz.quality.validate_silver", "main"),
    "optimize": ("bluebuzz.maintenance", "main"),
    "replay": ("bluebuzz.replay", "main"),
    "compare": ("bluebuzz.compare", "main"),
    "reconcile": ("bluebuzz.reconcile", "main"),
    "backfill": ("bluebuzz.backfill", "main"),
    "dataset-export": ("bluebuzz.dataset", "main_export"),
    "dataset-import": ("bluebuzz.dataset", "main_import"),
    "verify-dataset": ("bluebuzz.verify_dataset", "main"),
    "gold-engagement": ("bluebuzz.gold.engagement", "main"),
    "gold-features": ("bluebuzz.gold.features", "main"),
    "gold-cube": ("bluebuzz.gold.cube", "main"),
    "ml-train": ("bluebuzz.gold.ml_train", "main"),
    "gold-predict": ("bluebuzz.gold.predict", "main"),
    "volumetry": ("bluebuzz.volumetry", "main"),
    "sql": ("bluebuzz.sql", "main"),
    "smoke": ("bluebuzz.smoke", "main_write"),
    "smoke-read": ("bluebuzz.smoke", "main_read"),
}


def main() -> None:
    ap = argparse.ArgumentParser(prog="bin/job", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=sorted(COMMANDS))
    ap.add_argument("args", nargs=argparse.REMAINDER)
    ns = ap.parse_args()
    module, func = COMMANDS[ns.command]
    getattr(importlib.import_module(module), func)(ns.args)


if __name__ == "__main__":
    main()
