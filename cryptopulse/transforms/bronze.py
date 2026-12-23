"""Bronze : message Kafka brut, sans perte, horodaté et sourcé (CAHIER_DES_CHARGES.md 5.2, 5.3 ; EX-05, EX-19).

Aucune règle de qualité ici : un message illisible est conservé tel quel (`raw`), ses colonnes extraites sont
simplement NULL. Le tri bons / quarantaine se fait à l'entrée de Silver. Les extractions passent par
`get_json_object` et `try_cast` : jamais d'erreur ANSI (Spark 4) sur un message corrompu.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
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


# --------------------------------------------------------------------------- batch layer : archives → bronze.batch_*
# Une ligne de fichier = une ligne Bronze (`raw` intact) ; Dukascopy (binaire) = un tick décodé par ligne.
# Colonnes techniques 5.2 côté batch : `_source_file`, `_file_checksum` (SHA-256 vérifié contre le manifeste).

_BATCH_TECH = [
    StructField("_dataset", StringType()),
    StructField("_source", StringType()),
    StructField("_source_type", StringType()),
    StructField("_source_file", StringType()),
    StructField("_file_checksum", StringType()),
    StructField("_line_number", LongType()),
    StructField("_ingest_ts", TimestampType()),
    StructField("_bronze_ts", TimestampType()),
    StructField("_pipeline_run_id", StringType()),
    StructField("ingest_date", DateType()),
]
_LINE_COLS = [
    StructField("event_id", StringType()),
    StructField("symbol", StringType()),
    StructField("raw", StringType()),
]
_TICK_COLS = [
    StructField("event_id", StringType()),
    StructField("symbol", StringType()),
    StructField("tick_ts", TimestampType()),
    StructField("ask", DoubleType()),
    StructField("bid", DoubleType()),
    StructField("ask_volume", DoubleType()),
    StructField("bid_volume", DoubleType()),
]
BATCH_LINES_SCHEMA = StructType(_LINE_COLS + _BATCH_TECH)
BATCH_TICKS_SCHEMA = StructType(_TICK_COLS + _BATCH_TECH)
# Colonnes produites dans l'exécuteur (le reste est ajouté ensuite par Spark).
_UDF_TECH = [f for f in _BATCH_TECH if f.name in ("_dataset", "_source", "_source_file", "_file_checksum",
                                                    "_line_number", "_ingest_ts")]
_LINES_UDF_SCHEMA = StructType(_LINE_COLS + _UDF_TECH)
_TICKS_UDF_SCHEMA = StructType(_TICK_COLS + _UDF_TECH)
FILE_COLUMNS = ("_source_file", "content", "symbol", "_dataset", "_source", "_file_checksum", "_ingest_ts")
CHUNK_ROWS = 200_000


def _file_records(batches):
    for pdf in batches:
        yield from pdf.to_dict("records")


def _explode_lines(batches):
    import pandas as pd

    from cryptopulse.archives import archive_lines, line_event_id

    cols = [f.name for f in _LINES_UDF_SCHEMA.fields]
    for f in _file_records(batches):
        rows = []
        for n, line in archive_lines(f["_source_file"], f["content"]):
            rows.append((line_event_id(f["_source"], f["symbol"], line), f["symbol"], line, f["_dataset"],
                         f["_source"], f["_source_file"], f["_file_checksum"], n, f["_ingest_ts"]))
            if len(rows) >= CHUNK_ROWS:
                yield pd.DataFrame(rows, columns=cols)
                rows = []
        if rows:
            yield pd.DataFrame(rows, columns=cols)


def _explode_ticks(batches):
    import pandas as pd

    from cryptopulse.archives import dukascopy_ticks, tick_event_id

    cols = [f.name for f in _TICKS_UDF_SCHEMA.fields]
    for f in _file_records(batches):
        symbol, _, ticks = dukascopy_ticks(f["_source_file"], f["content"])
        rows = [(tick_event_id(symbol, t, i), symbol, t.ts, t.ask, t.bid, t.ask_volume, t.bid_volume, f["_dataset"],
                 f["_source"], f["_source_file"], f["_file_checksum"], i + 1, f["_ingest_ts"])
                for i, t in enumerate(ticks)]
        if rows:  # fichier vide = heure de marché fermé : aucune ligne
            yield pd.DataFrame(rows, columns=cols)


def files_to_bronze(files_df: DataFrame, pipeline_run_id: str, ticks: bool = False) -> DataFrame:
    """Fichiers vérifiés (`FILE_COLUMNS`) → lignes `bronze.batch_*` (ou ticks `bronze.batch_dukascopy_ticks`)."""
    explode, udf_schema, schema = (
        (_explode_ticks, _TICKS_UDF_SCHEMA, BATCH_TICKS_SCHEMA) if ticks
        else (_explode_lines, _LINES_UDF_SCHEMA, BATCH_LINES_SCHEMA)
    )
    df = (
        files_df.select(*FILE_COLUMNS)
        .mapInPandas(explode, udf_schema)
        .withColumn("_source_type", F.lit("file"))
        .withColumn("_bronze_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .withColumn("ingest_date", F.to_date("_ingest_ts"))  # date du téléchargement : stable au rechargement
    )
    return df.select(*[f.name for f in schema.fields])


# --------------------------------------------------------------------------- CDC : cdc.public.* → bronze.cdc_events
# Format Debezium natif (Q-25). Les PII de `clients` (before/after) sont chiffrées AES-GCM AVANT l'écriture
# (CAHIER_DES_CHARGES.md 6.4) ; les tombstones (valeur NULL après un DELETE) sont gardées pour compter les offsets.

CDC_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("table_name", StringType()),
    StructField("op", StringType()),
    StructField("client_id", LongType()),
    StructField("event_ts", TimestampType()),
    StructField("raw", StringType()),
    StructField("_pii_encrypted", BooleanType()),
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
CDC_PARTITION_COLUMNS = ("ingest_date", "table_name")
KEYS_SCHEMA = "client_id bigint, key binary"
_DEBEZIUM_SCHEMA = (
    "before map<string,string>, after map<string,string>, source map<string,string>, op string, "
    "ts_ms bigint, ts_us bigint, ts_ns bigint, transaction map<string,string>"
)


def cdc_columns(kafka_df: DataFrame) -> DataFrame:
    """Colonnes Kafka + extraction (table, op, client_id, event_ts) ; `raw` encore en clair : ne pas écrire tel quel."""
    df = kafka_df.select(
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("value").cast("string").alias("raw"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    )
    client_id = F.coalesce(
        F.get_json_object("raw", "$.after.client_id"), F.get_json_object("raw", "$.before.client_id")
    )
    return (
        df.withColumn("table_name", F.regexp_extract("_kafka_topic", r"^cdc\.public\.(\w+)$", 1))
        .withColumn("op", F.get_json_object("raw", "$.op"))
        .withColumn("client_id", client_id.try_cast("bigint"))
        .withColumn("event_ts", F.timestamp_millis(F.get_json_object("raw", "$.ts_ms").try_cast("bigint")))
        # Identifiant natif = position Kafka : unique, et stable au rejeu (5.1 : sha1(source|symbol|native_id)).
        .withColumn("event_id", F.sha1(F.concat_ws("|", F.lit("postgres"), "table_name",
                                                   F.concat_ws(":", "_kafka_partition", "_kafka_offset"))))
    )


def _encrypt_map(m: Column, key: Column, client_id: Column) -> Column:
    from cryptopulse.privacy import PII_COLUMNS, encrypt_col

    return F.transform_values(
        m, lambda k, v: F.when(k.isin(*PII_COLUMNS), encrypt_col(v, key, client_id)).otherwise(v)
    )


def encrypt_cdc_pii(cdc_df: DataFrame, keys_df: DataFrame, pipeline_run_id: str) -> DataFrame:
    """`cdc_columns(...)` + clés `(client_id, key)` → bronze.cdc_events, PII de `clients` chiffrées.

    Seul `raw` des événements `clients` est réécrit (JSON re-sérialisé, valeurs en chaînes) ; les autres tables
    gardent leur message intact. Clé absente ou détruite → PII à NULL (jamais en clair).
    """
    is_client = (F.col("table_name") == "clients") & F.col("raw").isNotNull()
    df = cdc_df.join(F.broadcast(keys_df), "client_id", "left")
    msg = F.from_json("raw", _DEBEZIUM_SCHEMA)
    rewritten = F.to_json(F.struct(
        _encrypt_map(msg["before"], F.col("key"), F.col("client_id")).alias("before"),
        _encrypt_map(msg["after"], F.col("key"), F.col("client_id")).alias("after"),
        msg["source"].alias("source"), msg["op"].alias("op"), msg["ts_ms"].alias("ts_ms"),
        msg["ts_us"].alias("ts_us"), msg["ts_ns"].alias("ts_ns"), msg["transaction"].alias("transaction"),
    ))
    df = (
        df.withColumn("raw", F.when(is_client, rewritten).otherwise(F.col("raw")))
        .withColumn("_pii_encrypted", is_client & F.col("key").isNotNull())
        .withColumn("_source", F.lit("postgres"))
        .withColumn("_source_type", F.lit("cdc"))
        .withColumn("_ingest_ts", F.col("_kafka_ts"))
        .withColumn("_bronze_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .withColumn("ingest_date", F.to_date("_kafka_ts"))
    )
    return df.select(*[f.name for f in CDC_EVENTS_SCHEMA.fields])
