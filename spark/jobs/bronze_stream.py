"""Speed layer — Kafka `raw.*` → `bronze.market_events` (Delta sur SeaweedFS), CAHIER_DES_CHARGES.md 6.4 ; EX-03, EX-05.

- `subscribePattern=raw\\..*`, `startingOffsets=earliest` à la première exécution (ensuite : le checkpoint) ;
- append Delta exactement-une-fois (checkpoint `s3a://checkpoints/bronze_market_events`), trigger 5 s ;
- `failOnDataLoss=true` : si Kafka a purgé des offsets non lus, le job s'arrête au lieu de perdre en silence.
Les topics `cdc.*` iront dans `bronze.cdc_events` (PII chiffrées avant écriture, P1/P3) : pas ici.

Lancement : spark-submit /opt/cryptopulse/spark/jobs/bronze_stream.py (service `bronze-stream`).
"""

from __future__ import annotations

import os
import uuid

from delta.tables import DeltaTable

from cryptopulse.config import Settings, checkpoint_location, get_spark, layer_location, table_location
from cryptopulse.transforms.bronze import MARKET_EVENTS_SCHEMA, PARTITION_COLUMNS, kafka_to_bronze

TABLE = "bronze.market_events"
QUERY = "bronze_market_events"
TOPIC_PATTERN = os.environ.get("BRONZE_TOPIC_PATTERN", r"raw\..*")
TRIGGER = os.environ.get("BRONZE_TRIGGER", "5 seconds")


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


def start(spark, pipeline_run_id: str):
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", Settings().kafka_bootstrap)
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", os.environ.get("BRONZE_MAX_OFFSETS", "50000"))
        .option("failOnDataLoss", "true")
        .load()
    )
    return (
        kafka_to_bronze(kafka, pipeline_run_id)
        .writeStream.format("delta")
        .queryName(QUERY)
        .outputMode("append")
        .option("checkpointLocation", checkpoint_location(QUERY))
        .trigger(processingTime=TRIGGER)
        .toTable(TABLE)
    )


def main() -> None:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"bronze_stream-{uuid.uuid4().hex[:12]}"
    # Un streaming ne doit pas prendre tous les cœurs du worker (Silver tourne à côté).
    spark = get_spark("cryptopulse-bronze-stream", extra_conf={
        "spark.cores.max": os.environ.get("STREAM_CORES_MAX", "1"),
        "spark.executor.memory": os.environ.get("STREAM_EXECUTOR_MEMORY", "1g"),
    })
    ensure_table(spark)
    query = start(spark, run_id)
    print(f"[bronze_stream] démarré run_id={run_id} pattern={TOPIC_PATTERN} -> {TABLE}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
