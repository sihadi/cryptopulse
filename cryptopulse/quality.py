"""Qualité à l'entrée de Silver : Great Expectations 1.25 + quarantaine + `ops.dq_results` (CAHIER_DES_CHARGES.md 6.5 ;
EX-06).

Une suite par table Silver, versionnée dans `quality/expectations/<table>.json` (`version` → `_dq_suite_version`).
Chaque expectation porte un nom de règle (`rule`). `validate` exécute la suite sur le lot avec GX (moteur Spark),
récupère les `event_id` en échec de chaque règle (`unexpected_index_list`) et partage le lot en lignes bonnes
(→ MERGE Silver) et mauvaises (→ `silver.quarantine`, avec la liste des règles violées). Une règle de niveau table
(ex. jeu de colonnes de `clients`) qui échoue envoie tout le lot en quarantaine.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cache, lru_cache
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SUITES_DIR = Path(__file__).resolve().parents[1] / "quality" / "expectations"
NULL_ID = "\x00null"  # event_id absent : toutes ces lignes partagent la même entrée
# Au-delà de ce nombre de lignes, GX valide avec le moteur Spark (une passe Spark par métrique) ; en dessous
# (micro-lots streaming), le lot est rapatrié en pandas : mêmes suites, quelques centièmes de seconde (Q-37).
PANDAS_MAX_ROWS = int(os.environ.get("GX_PANDAS_MAX_ROWS", "200000"))

QUARANTINE_SCHEMA = StructType([
    StructField("table_name", StringType()),
    StructField("event_id", StringType()),
    StructField("raw", StringType()),
    StructField("failed_rules", ArrayType(StringType())),
    StructField("_dq_suite_version", StringType()),
    StructField("_source", StringType()),
    StructField("_kafka_topic", StringType()),
    StructField("_kafka_partition", StringType()),
    StructField("_kafka_offset", LongType()),
    StructField("_pipeline_run_id", StringType()),
    StructField("_quarantine_ts", TimestampType()),
])
DQ_RESULTS_SCHEMA = StructType([
    StructField("validated_at", TimestampType()),
    StructField("table_name", StringType()),
    StructField("suite_version", StringType()),
    StructField("rule", StringType()),
    StructField("expectation_type", StringType()),
    StructField("success", BooleanType()),
    StructField("element_count", LongType()),
    StructField("unexpected_count", LongType()),
    StructField("_pipeline_run_id", StringType()),
])


@dataclass
class Validation:
    good: DataFrame
    bad: DataFrame          # schéma QUARANTINE_SCHEMA
    dq_rows: list[tuple]    # lignes DQ_RESULTS_SCHEMA
    suite_version: str
    bad_count: int


@cache
def load_suite(table: str) -> dict:
    return json.loads((SUITES_DIR / f"{table}.json").read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def _context():
    import great_expectations as gx

    ctx = gx.get_context(mode="ephemeral")
    return ctx, {"spark": ctx.data_sources.add_spark("cryptopulse_silver"),
                 "pandas": ctx.data_sources.add_pandas("cryptopulse_silver_pandas")}


def _pandas_kwargs(kwargs: dict) -> dict:
    """Traduit une `row_condition` écrite pour Spark (`is_deleted = false`) en syntaxe pandas `query`."""
    if kwargs.get("condition_parser") != "spark":
        return kwargs
    cond = re.sub(r"(?<![=!<>])=(?!=)", "==", kwargs["row_condition"])
    cond = re.sub(r"\bfalse\b", "False", re.sub(r"\btrue\b", "True", cond))
    return {**kwargs, "row_condition": cond, "condition_parser": "pandas"}


@cache
def _gx_objects(table: str, engine: str = "spark"):
    import great_expectations as gx
    from great_expectations.expectations.expectation_configuration import ExpectationConfiguration

    spec = load_suite(table)
    _, sources = _context()
    asset = sources[engine].add_dataframe_asset(name=f"{table}_{engine}")
    batch_definition = asset.add_batch_definition_whole_dataframe("lot")
    suite = gx.ExpectationSuite(name=f"silver_{table}_{engine}")
    for e in spec["expectations"]:
        kwargs = _pandas_kwargs(e["kwargs"]) if engine == "pandas" else e["kwargs"]
        suite.add_expectation_configuration(
            ExpectationConfiguration(type=e["type"], kwargs=kwargs, meta={"rule": e["rule"]})
        )
    return batch_definition, suite


def _to_pandas(df: DataFrame):
    """Lot Spark -> pandas pour GX ; les décimaux passent en double (comparaisons numériques des règles)."""
    cols = [F.col(f.name).cast(DoubleType()) if isinstance(f.dataType, DecimalType) else F.col(f.name)
            for f in df.schema.fields]
    return df.select(*cols).toPandas()


def run_suite(df: DataFrame, table: str, engine: str = "spark"):
    """Résultat GX brut de la suite de `table` sur `df` (mettre `df` en cache avant : une passe par règle)."""
    batch_definition, suite = _gx_objects(table, engine)
    data = _to_pandas(df) if engine == "pandas" else df
    batch = batch_definition.get_batch(batch_parameters={"dataframe": data})
    return batch.validate(suite, result_format={
        "result_format": "COMPLETE",
        "unexpected_index_column_names": ["event_id"],
        "partial_unexpected_count": 0,
        "return_unexpected_index_query": False,
    })


def failures(result) -> tuple[dict[str, list[str]], list[str], list[tuple]]:
    """(event_id → règles en échec, règles de niveau table en échec, détail par règle)."""
    by_id: dict[str, list[str]] = {}
    table_level: list[str] = []
    detail = []
    for r in result.results:
        cfg = r.expectation_config
        rule = (cfg.meta or {}).get("rule", cfg.type)
        res = r.result or {}
        detail.append((rule, cfg.type, bool(r.success), res.get("element_count"), res.get("unexpected_count")))
        if r.success:
            continue
        index = res.get("unexpected_index_list")
        if index is None:
            table_level.append(rule)
            continue
        for item in index:
            eid = item.get("event_id") if isinstance(item, dict) else item
            by_id.setdefault(NULL_ID if eid is None else eid, []).append(rule)
    return by_id, table_level, detail


def validate(df: DataFrame, table: str, pipeline_run_id: str) -> Validation:
    """Partage `df` (sortie d'une fonction `transforms.silver`, avec `event_id` et `raw`) en bons / quarantaine."""
    spark = df.sparkSession
    version = load_suite(table)["version"]
    engine = "pandas" if df.count() <= PANDAS_MAX_ROWS else "spark"
    by_id, table_level, detail = failures(run_suite(df, table, engine))
    now = datetime.now(UTC)
    dq_rows = [(now, table, version, rule, etype, ok, n, bad, pipeline_run_id)
               for rule, etype, ok, n, bad in detail]

    key = F.coalesce(F.col("event_id"), F.lit(NULL_ID))
    if table_level:
        flagged = df.withColumn("failed_rules", F.array(*[F.lit(r) for r in table_level]))
        good = df.limit(0)
    else:
        bad_ids = spark.createDataFrame(list(by_id.items()), "_eid string, failed_rules array<string>")
        flagged = df.join(F.broadcast(bad_ids), key == F.col("_eid")).drop("_eid")
        good = df.join(F.broadcast(bad_ids), key == F.col("_eid"), "left_anti")
    bad = flagged.select(
        F.lit(table).alias("table_name"), "event_id", "raw", "failed_rules",
        F.lit(version).alias("_dq_suite_version"), "_source", "_kafka_topic",
        F.col("_kafka_partition").cast("string").alias("_kafka_partition"), "_kafka_offset",
        F.lit(pipeline_run_id).alias("_pipeline_run_id"), F.current_timestamp().alias("_quarantine_ts"),
    )
    bad_count = df.count() if table_level else (bad.count() if by_id else 0)
    return Validation(good.withColumn("_dq_suite_version", F.lit(version)), bad, dq_rows, version, bad_count)
