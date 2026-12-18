"""Bronze : message Kafka brut, sans perte, horodaté et sourcé (CAHIER_DES_CHARGES.md 5.2, 5.3 ; EX-05, EX-19).

Aucune règle de qualité ici : un message illisible est conservé tel quel (`raw`), ses colonnes extraites sont
simplement NULL. Le tri bons / quarantaine se fait à l'entrée de Silver. Les extractions passent par
`get_json_object` et `try_cast` : jamais d'erreur ANSI (Spark 4) sur un message corrompu.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MARKET_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("symbol", StringType()),
    StructField("asset_class", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("raw", StringType()),
    StructField("_source", StringType()),
    StructField("_source_type", StringType()),
    StructField("_kafka_key", StringType()),
    StructField("_kafka_topic", StringType()),
    StructField("_kafka_partition", IntegerType()),
    StructField("_kafka_offset", LongType()),
    StructField("_kafka_ts", TimestampType()),
    StructField("_ingest_ts", TimestampType()),
    StructField("_bronze_ts", TimestampType()),
    StructField("_pipeline_run_id", StringType()),
    StructField("ingest_date", DateType()),
])
PARTITION_COLUMNS = ("ingest_date", "_source")


def _json(field: str):
    return F.get_json_object(F.col("raw"), f"$.{field}")


def _millis_to_ts(field: str):
    return F.timestamp_millis(F.expr(f"try_cast(get_json_object(raw, '$.{field}') AS BIGINT)"))


def kafka_to_bronze(kafka_df: DataFrame, pipeline_run_id: str) -> DataFrame:
    """DataFrame du connecteur Kafka (key, value, topic, partition, offset, timestamp) → bronze.market_events."""
    df = kafka_df.select(
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("value").cast("string").alias("raw"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    )
    df = (
        df.withColumn("event_id", _json("event_id"))
        .withColumn("symbol", _json("symbol"))
        .withColumn("asset_class", _json("asset_class"))
        .withColumn("event_type", _json("event_type"))
        .withColumn("event_ts", _millis_to_ts("event_ts"))
        .withColumn("_source", F.coalesce(_json("source"), F.lit("unknown")))
        .withColumn("_source_type", _json("source_type"))
        .withColumn("_ingest_ts", F.coalesce(_millis_to_ts("ingest_ts"), F.col("_kafka_ts")))
        .withColumn("_bronze_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )
    # Partition sur l'horodatage Kafka (pas sur un champ du producteur, qui peut être faux) : stable au rejeu.
    df = df.withColumn("ingest_date", F.to_date("_kafka_ts"))
    return df.select(*[f.name for f in MARKET_EVENTS_SCHEMA.fields])
