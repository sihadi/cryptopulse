"""P2 — Bronze sans perte : lignes de `bronze.market_events` = offsets Kafka consommés (CAHIER_DES_CHARGES.md section 9 ; EX-05).

`make itest -k bronze`, socle + ws-gateway + bronze-stream démarrés depuis au moins une minute.
Pour chaque (topic, partition) présent en Bronze : pas de doublon d'offset, pas de trou, et le premier offset lu
est le plus ancien encore présent dans Kafka (startingOffsets=earliest).
"""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from cryptopulse.config import Settings, get_spark

pytestmark = pytest.mark.bronze

TABLE = "bronze.market_events"


@pytest.fixture(scope="module")
def spark():
    session = get_spark("cryptopulse-itest-bronze", extra_conf={"spark.cores.max": "1"})
    yield session
    session.stop()


def _low_watermark(topic: str, partition: int) -> int:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": Settings().kafka_bootstrap, "group.id": "itest-bronze"})
    try:
        return c.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[0]
    finally:
        c.close()


def test_bronze_table_has_technical_columns(spark):
    cols = set(spark.table(TABLE).columns)
    assert {"event_id", "raw", "_source", "_source_type", "_kafka_topic", "_kafka_partition", "_kafka_offset",
            "_ingest_ts", "_bronze_ts", "_pipeline_run_id", "ingest_date"} <= cols


def test_bronze_rows_equal_consumed_offsets(spark):
    stats = (
        spark.table(TABLE)
        .groupBy("_kafka_topic", "_kafka_partition")
        .agg(F.count("*").alias("rows"), F.countDistinct("_kafka_offset").alias("distinct_offsets"),
             F.min("_kafka_offset").alias("first"), F.max("_kafka_offset").alias("last"))
        .collect()
    )
    assert stats, "bronze.market_events est vide : bronze-stream tourne-t-il ?"
    for s in stats:
        where = f"{s['_kafka_topic']}[{s['_kafka_partition']}]"
        assert s["rows"] == s["distinct_offsets"], f"{where} : offsets en double"
        assert s["rows"] == s["last"] - s["first"] + 1, f"{where} : offsets manquants"
        assert s["first"] == _low_watermark(s["_kafka_topic"], s["_kafka_partition"]), f"{where} : début non lu"
