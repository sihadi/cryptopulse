"""Speed layer — Kafka `raw.*` → `bronze.market_events` (Delta sur SeaweedFS), CAHIER_DES_CHARGES.md 6.4 ; EX-03, EX-05.

- `subscribePattern=raw\\..*`, `startingOffsets=earliest` à la première exécution (ensuite : le checkpoint) ;
- append Delta exactement-une-fois (checkpoint `s3a://checkpoints/bronze_market_events`), trigger 5 s ;
- `failOnDataLoss=true` : si Kafka a purgé des offsets non lus, le job s'arrête au lieu de perdre en silence.
- `BRONZE_MARKET_EPOCH` (vide par défaut) : nouvelle époque = nouveau checkpoint qui part des DERNIERS messages Kafka,
  pour une démonstration après un long arrêt (Q-57). Les messages sautés restent dans Kafka (7 jours) et l'ancien
  checkpoint est conservé : relancer sans époque les rattrape. Jamais utilisé par `make up`.

Seconde requête du même job : `cdc\\..*` → `bronze.cdc_events` en `foreachBatch`. Pour chaque micro-batch, le
driver lit (ou crée) dans `vault.client_keys` la clé des clients présents, puis les PII de `clients` sont chiffrées
AES-GCM avant l'écriture (CAHIER_DES_CHARGES.md 6.4). Écriture Delta idempotente (`txnAppId` + `txnVersion` = id du
batch) :
un batch rejoué après une panne n'est pas écrit deux fois.

Lancement : spark-submit /opt/cryptopulse/spark/jobs/bronze_stream.py (service `bronze-stream`).
"""

from __future__ import annotations

import os
import uuid

from delta.tables import DeltaTable

from cryptopulse import vault
from cryptopulse.config import Settings, checkpoint_location, get_spark, layer_location, table_location
from cryptopulse.supervision import start_watchdog
from cryptopulse.transforms.bronze import (
    CDC_EVENTS_SCHEMA,
    CDC_PARTITION_COLUMNS,
    KEYS_SCHEMA,
    MARKET_EVENTS_SCHEMA,
    PARTITION_COLUMNS,
    cdc_columns,
    encrypt_cdc_pii,
    kafka_to_bronze,
)

TABLE = "bronze.market_events"
# Époque de démonstration (Q-57) : nouveau checkpoint, départ des derniers messages ; vide = comportement normal.
_EPOCH = os.environ.get("BRONZE_MARKET_EPOCH", "")
QUERY = f"bronze_market_events{_EPOCH}"
TOPIC_PATTERN = os.environ.get("BRONZE_TOPIC_PATTERN", r"raw\..*")
TRIGGER = os.environ.get("BRONZE_TRIGGER", "5 seconds")
CDC_TABLE = "bronze.cdc_events"
CDC_QUERY = "bronze_cdc_events"
CDC_PATTERN = os.environ.get("BRONZE_CDC_PATTERN", r"cdc\..*")


def ensure_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS bronze LOCATION '{layer_location('bronze')}'")
    (
        DeltaTable.createIfNotExists(spark)
        .tableName(TABLE)
        .addColumns(MARKET_EVENTS_SCHEMA)
        .partitionedBy(*PARTITION_COLUMNS)
        .location(table_location("bronze", "market_events"))
        .comment("Événements de marché bruts (enveloppe Kafka intacte), append-only")
        .execute()
    )
    (
        DeltaTable.createIfNotExists(spark)
        .tableName(CDC_TABLE)
        .addColumns(CDC_EVENTS_SCHEMA)
        .partitionedBy(*CDC_PARTITION_COLUMNS)
        .location(table_location("bronze", "cdc_events"))
        .comment("Événements CDC Debezium (clients, orders, positions), PII chiffrées AES-GCM, append-only")
        .execute()
    )


def start(spark, pipeline_run_id: str):
    kafka = _kafka_stream(spark, TOPIC_PATTERN, "latest" if _EPOCH else "earliest")
    return (
        kafka_to_bronze(kafka, pipeline_run_id)
        .writeStream.format("delta")
        .queryName(QUERY)
        .outputMode("append")
        .option("checkpointLocation", checkpoint_location(QUERY))
        .trigger(processingTime=TRIGGER)
        .toTable(TABLE)
    )


def _kafka_stream(spark, pattern: str, starting: str = "earliest"):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", Settings().kafka_bootstrap)
        .option("subscribePattern", pattern)
        .option("startingOffsets", starting)
        .option("maxOffsetsPerTrigger", os.environ.get("BRONZE_MAX_OFFSETS", "50000"))
        .option("failOnDataLoss", "true")
        .load()
    )


def cdc_batch_writer(pipeline_run_id: str):
    conn = vault.connect()
    vault.ensure_schema(conn)

    def write(batch_df, batch_id: int) -> None:
        spark = batch_df.sparkSession
        cdc = cdc_columns(batch_df).persist()
        try:
            ids = [r.client_id for r in cdc.where("table_name = 'clients' AND client_id IS NOT NULL")
                   .select("client_id").distinct().collect()]
            keys = spark.createDataFrame(list(vault.ensure_keys(conn, ids).items()), KEYS_SCHEMA)
            (
                encrypt_cdc_pii(cdc, keys, pipeline_run_id)
                .write.format("delta").mode("append")
                .option("txnAppId", CDC_QUERY).option("txnVersion", batch_id)
                .saveAsTable(CDC_TABLE)
            )
        finally:
            cdc.unpersist()

    return write


def start_cdc(spark, pipeline_run_id: str):
    return (
        _kafka_stream(spark, CDC_PATTERN)
        .writeStream.queryName(CDC_QUERY)
        .foreachBatch(cdc_batch_writer(pipeline_run_id))
        .option("checkpointLocation", checkpoint_location(CDC_QUERY))
        .trigger(processingTime=TRIGGER)
        .start()
    )


def main() -> None:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"bronze_stream-{uuid.uuid4().hex[:12]}"
    # Un streaming ne doit pas prendre tous les cœurs du worker (Silver tourne à côté).
    spark = get_spark("cryptopulse-bronze-stream", extra_conf={
        "spark.driver.memory": os.environ.get("STREAM_DRIVER_MEMORY", "1g"),
        "spark.cores.max": os.environ.get("STREAM_CORES_MAX", "1"),
        "spark.executor.memory": os.environ.get("STREAM_EXECUTOR_MEMORY", "1g"),
    })
    ensure_table(spark)
    start(spark, run_id)
    print(f"[bronze_stream] démarré run_id={run_id} pattern={TOPIC_PATTERN} -> {TABLE}", flush=True)
    if os.environ.get("BRONZE_CDC", "true").lower() == "true":
        start_cdc(spark, run_id)
        print(f"[bronze_stream] démarré pattern={CDC_PATTERN} -> {CDC_TABLE} (PII chiffrées)", flush=True)
    start_watchdog(spark, "bronze-stream")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
