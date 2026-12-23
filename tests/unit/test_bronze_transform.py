"""P2 — Kafka → Bronze : sans perte, horodaté, sourcé, colonnes techniques (EX-05, EX-19). Spark local, ANSI actif."""

import json
from datetime import UTC, datetime

from cryptopulse.envelope import make_envelope
from cryptopulse.transforms.bronze import MARKET_EVENTS_SCHEMA, kafka_to_bronze

KAFKA_TS = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)


def _kafka_rows():
    env = make_envelope(source="binance", source_type="ws", asset_class="crypto", symbol="BTCUSDT",
                        event_type="trade", event_ts=1764590000123, native_id=1, payload={"p": "1"},
                        ingest_ts=1764590000456)
    good = json.dumps(env)
    bad_json = '{"symbol": "BTC", "price": '            # JSON tronqué
    bad_ts = json.dumps({**env, "event_ts": "pas-une-date", "ingest_ts": "x"})
    values = [good, bad_json, bad_ts]
    return [(b"BTCUSDT", v.encode(), "raw.crypto.trades", 0, i, KAFKA_TS) for i, v in enumerate(values)]


def _bronze(spark):
    df = spark.createDataFrame(_kafka_rows(), "key binary, value binary, topic string, partition int, offset long, "
                                              "timestamp timestamp")
    return kafka_to_bronze(df, "run-test")


def test_schema_matches_contract(spark_local):
    """Mêmes colonnes, même ordre, mêmes types (la nullabilité dépend de la source Kafka, pas du contrat)."""
    got = [(f.name, f.dataType) for f in _bronze(spark_local).schema.fields]
    assert got == [(f.name, f.dataType) for f in MARKET_EVENTS_SCHEMA.fields]


def test_no_loss_even_for_corrupted_messages(spark_local):
    spark_local.conf.set("spark.sql.ansi.enabled", "true")
    rows = {r["_kafka_offset"]: r for r in _bronze(spark_local).collect()}
    assert len(rows) == 3  # rien n'est filtré en Bronze
    assert rows[1]["raw"].startswith('{"symbol"') and rows[1]["event_id"] is None and rows[1]["_source"] == "unknown"
    assert rows[2]["event_ts"] is None  # try_cast : pas d'erreur ANSI, NULL à la place


def test_technical_columns(spark_local):
    r = _bronze(spark_local).where("_kafka_offset = 0").first()
    assert r["_kafka_topic"] == "raw.crypto.trades" and r["_kafka_partition"] == 0
    assert r["_source"] == "binance" and r["_source_type"] == "ws" and r["_pipeline_run_id"] == "run-test"
    assert r["event_ts"] == datetime.fromtimestamp(1764590000.123, UTC).replace(tzinfo=None)
    assert r["_bronze_ts"] is not None and r["ingest_date"] == KAFKA_TS.date()
