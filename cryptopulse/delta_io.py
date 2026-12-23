"""Écritures Delta communes aux jobs streaming et batch (EX-03, EX-04, EX-08).

- `ensure_table` : base + table externe sur S3 (emplacement par couche, `config.table_location`) ;
- `append_once` : ajout idempotent (`txnAppId` / `txnVersion`) — un micro-lot ou un jour rejoué n'écrit pas deux fois ;
- `merge_insert_only` : Silver marché, une ligne par `event_id` (élagage jours + watermark) ;
- `upsert` : Gold, une ligne par clé ; `protect_batch=True` (speed layer) ne remplace jamais une ligne batch (6.9).
"""

from __future__ import annotations

import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cryptopulse.config import layer_location, table_location

WATERMARK_MINUTES = int(os.environ.get("SILVER_WATERMARK_MINUTES", "10"))


def ensure_table(spark, name: str, df: DataFrame, partitions: tuple[str, ...] = ()) -> None:
    layer, table = name.split(".")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{layer_location(layer)}'")
    builder = (DeltaTable.createIfNotExists(spark).tableName(name).addColumns(df.schema)
               .location(table_location(layer, table)))
    if partitions:
        builder = builder.partitionedBy(*partitions)
    builder.execute()


def append_once(df: DataFrame, table: str, app_id: str, version: int) -> None:
    (df.write.format("delta").mode("append").option("txnAppId", app_id).option("txnVersion", version)
     .saveAsTable(table))


def merge_insert_only(spark, table: str, good: DataFrame) -> None:
    """MERGE insert-only sur event_id, restreint aux jours du lot (partitions `event_date`) et à la fenêtre
    [plus ancien event_ts du lot − watermark, …] (saut de fichiers Delta sur les statistiques de event_ts)."""
    good = good.drop("raw").withColumn("event_date", F.to_date("event_ts"))
    name = f"silver.{table}"
    ensure_table(spark, name, good)
    stats = good.agg(F.collect_set("event_date").alias("days"), F.min("event_ts").alias("oldest")).first()
    cond = "t.event_id = s.event_id"
    if stats.days:
        cond += " AND t.event_date IN (" + ", ".join(f"DATE'{d}'" for d in sorted(stats.days)) + ")"
    if stats.oldest is not None:
        cond += (f" AND t.event_ts >= TIMESTAMP'{stats.oldest:%Y-%m-%d %H:%M:%S}' - INTERVAL {WATERMARK_MINUTES}"
                 " MINUTES")
    DeltaTable.forName(spark, name).alias("t").merge(good.alias("s"), cond).whenNotMatchedInsertAll().execute()


def upsert(spark, table: str, df: DataFrame, keys: list[str], protect_batch: bool = False,
           prune: str | None = None) -> None:
    """MERGE par clé dans une table Gold. `prune` : prédicat supplémentaire sur la cible (ex. jour) pour ne relire
    que les fichiers utiles ; `protect_batch` : une ligne `layer_source='batch'` existante n'est pas remplacée."""
    ensure_table(spark, table, df)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys) + (f" AND {prune}" if prune else "")
    merge = DeltaTable.forName(spark, table).alias("t").merge(df.alias("s"), cond)
    merge = (merge.whenMatchedUpdateAll("t.layer_source <> 'batch'") if protect_batch
             else merge.whenMatchedUpdateAll())
    merge.whenNotMatchedInsertAll().execute()
