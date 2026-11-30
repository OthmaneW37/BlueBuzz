"""Exécution des expectations Great Expectations 1.x sur un DataFrame Spark.

API utilisée (docs GX 1.25, « Connect to dataframe data ») :
    context.data_sources.add_spark(name)
    data_source.add_dataframe_asset(name)
    data_asset.add_batch_definition_whole_dataframe(name)
    gx.ExpectationSuite / context.suites.add
    gx.ValidationDefinition / context.validation_definitions.add
    validation_definition.run(batch_parameters={"dataframe": df}, result_format=…)

En streaming (foreachBatch), un contexte « ephemeral » est construit UNE fois au
démarrage du job puis réutilisé à chaque micro-batch. En batch (CLI de
validation des tables Silver), un contexte « file » persiste suites, résultats
et Data Docs sous /lakehouse/quality/gx.
"""
from __future__ import annotations

from dataclasses import dataclass

from bluebuzz.quality.rules import gx_unique_expectation, rules_for


@dataclass
class GxEntityValidator:
    entity: str
    validation_definition: object
    rule_names: list            # même ordre que les expectations de la suite

    def run(self, df) -> list[dict]:
        res = self.validation_definition.run(batch_parameters={"dataframe": df},
                                             result_format="BASIC")
        out = []
        for r in res.results:
            meta = r.expectation_config.meta or {}
            result = r.result or {}
            out.append({
                "rule": meta.get("rule", r.expectation_config.type),
                "expectation": r.expectation_config.type,
                "success": bool(r.success),
                "element_count": result.get("element_count"),
                "unexpected_count": result.get("unexpected_count"),
                "exception": (r.exception_info or {}).get("exception_message")
                if isinstance(r.exception_info, dict) and r.exception_info.get("raised_exception") else None,
            })
        return out


def build_validators(context, entities, cfg, prefix: str = "silver_input", unique_key: bool = True):
    """Construit data source, assets, suites et validation definitions (une par entité)."""
    import great_expectations as gx

    try:
        ds = context.data_sources.get(prefix)
    except Exception:  # noqa: BLE001 - n'existe pas encore
        ds = context.data_sources.add_spark(name=prefix)
    validators = {}
    for entity in entities:
        asset_name = f"{prefix}_{entity}"
        try:
            asset = ds.get_asset(asset_name)
        except Exception:  # noqa: BLE001
            asset = ds.add_dataframe_asset(name=asset_name)
        try:
            bd = asset.get_batch_definition("whole")
        except Exception:  # noqa: BLE001
            bd = asset.add_batch_definition_whole_dataframe("whole")

        suite_name = f"{prefix}_{entity}_suite"
        try:
            context.suites.delete(suite_name)
        except Exception:  # noqa: BLE001
            pass
        suite = context.suites.add(gx.ExpectationSuite(name=suite_name))
        names = []
        for rule in rules_for(entity, cfg):
            exp = rule.gx(cfg)
            exp.meta = {"rule": rule.name, "description": rule.description}
            suite.add_expectation(exp)
            names.append(rule.name)
        if unique_key:   # unicité de la clé (lot déjà dédoublonné : doit réussir)
            uniq = gx_unique_expectation(entity)
            uniq.meta = {"rule": "key_unique", "description": "clé métier unique"}
            suite.add_expectation(uniq)
            names.append("key_unique")

        vd_name = f"{prefix}_{entity}_vd"
        try:
            context.validation_definitions.delete(vd_name)
        except Exception:  # noqa: BLE001
            pass
        vd = context.validation_definitions.add(gx.ValidationDefinition(name=vd_name, data=bd, suite=suite))
        validators[entity] = GxEntityValidator(entity, vd, names)
    return validators


def ephemeral_validators(entities, cfg):
    import great_expectations as gx
    context = gx.get_context(mode="ephemeral")
    return build_validators(context, entities, cfg, prefix="silver_input")
