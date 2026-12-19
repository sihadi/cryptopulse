"""P3 — Great Expectations à l'entrée de Silver (EX-06) : lignes invalides en quarantaine avec leurs règles."""

import json
from datetime import UTC, datetime

import pytest

pytest.importorskip("great_expectations")

from pyspark.sql import functions as F  # noqa: E402

from cryptopulse.envelope import make_envelope  # noqa: E402
from cryptopulse.quality import QUARANTINE_SCHEMA, load_suite, validate  # noqa: E402
from cryptopulse.transforms import silver as S  # noqa: E402
from cryptopulse.transforms.bronze import kafka_to_bronze  # noqa: E402

TS = 1797674400000
KAFKA_SCHEMA = "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"


def _trades(spark, prices):
    envs = [make_envelope(source="binance", source_type="ws", asset_class="crypto", symbol="BTCUSDT",
                          event_type="trade", event_ts=TS + i * 5000, native_id=i,
                          payload={"t": i, "p": p, "q": "0.1", "m": False}) for i, p in enumerate(prices)]
    rows = [(b"BTCUSDT", json.dumps(e).encode(), "raw.crypto.trades", 0, i, datetime(2026, 12, 19, tzinfo=UTC))
            for i, e in enumerate(envs)]
    return S.trades(kafka_to_bronze(spark.createDataFrame(rows, KAFKA_SCHEMA), "b"), "s"), envs


def test_suites_are_versioned_and_named():
    for table in ("trades", "gold_spot", "liquidations", "clients"):
        suite = load_suite(table)
        assert suite["version"] and all(e["rule"] for e in suite["expectations"])


def test_spark_row_conditions_are_translated_for_pandas():
    from cryptopulse.quality import _pandas_kwargs

    assert _pandas_kwargs({"row_condition": "is_deleted = false", "condition_parser": "spark"}) == {
        "row_condition": "is_deleted == False", "condition_parser": "pandas"}
    assert _pandas_kwargs({"row_condition": 'symbol = "XAU"', "condition_parser": "spark"})["row_condition"] == (
        'symbol == "XAU"')
    assert _pandas_kwargs({"column": "price"}) == {"column": "price"}


@pytest.mark.parametrize("pandas_max_rows", [200_000, 0], ids=["pandas", "spark"])
def test_bad_trade_goes_to_quarantine_with_rule(spark_local, monkeypatch, pandas_max_rows):
    import cryptopulse.quality as Q

    monkeypatch.setattr(Q, "PANDAS_MAX_ROWS", pandas_max_rows)  # micro-lot (pandas) puis gros lot (moteur Spark)
    df, envs = _trades(spark_local, ["77000", "-1", "abc", "77001"])
    v = validate(df.persist(), "trades", "run-q")
    good_ids = {r.event_id for r in v.good.collect()}
    assert good_ids == {envs[0]["event_id"], envs[3]["event_id"]}
    bad = {r.event_id: r for r in v.bad.collect()}
    assert set(bad) == {envs[1]["event_id"], envs[2]["event_id"]} and v.bad_count == 2
    assert "price_positive" in bad[envs[1]["event_id"]].failed_rules
    assert "price_not_null" in bad[envs[2]["event_id"]].failed_rules  # try_cast("abc") -> null -> quarantaine
    assert bad[envs[2]["event_id"]].raw and bad[envs[1]["event_id"]]._dq_suite_version == "1.1.0"
    assert [f.name for f in v.bad.schema] == [f.name for f in QUARANTINE_SCHEMA]
    assert {r[3] for r in v.dq_rows} >= {"price_positive", "event_id_unique_in_batch"}
    assert set(v.good.columns) >= {"_dq_suite_version"}


def test_pii_column_sends_whole_clients_batch_to_quarantine(spark_local):
    cols = ["client_pseudo_id", "country", "age_band", "risk_profile", "created_at", "updated_at", "is_deleted",
            "event_ts", *S.TECH_COLUMNS, "raw"]
    row = ["a" * 64, "FR", "30-39", "balanced", None, None, False, None, "e1", "postgres", "cdc", "t", 0, 1, None,
           None, None, "r", None]
    df = spark_local.createDataFrame([row], ", ".join(f"{c} string" for c in cols))
    df = df.withColumn("is_deleted", F.lit(False)).withColumn("_kafka_offset", F.lit(1).cast("long"))
    assert validate(df, "clients", "r").bad_count == 0
    leaky = df.withColumn("email", F.lit("jeanne@example.org"))
    v = validate(leaky, "clients", "r")
    assert v.bad_count == 1 and v.good.count() == 0
    assert "no_pii_columns" in v.bad.collect()[0].failed_rules
